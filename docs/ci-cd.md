# CI/CD

Three moments matter:

1. **Pull request** — review what a merge would change on the cluster (`render`, `plan`).
2. **Deploy** — apply schema migrations and connector changes in a safe order (`stop` → migrate →
   `sync` → `resume`).
3. **Always** — detect and repair broken CDC before data goes missing (`doctor` on a schedule).

## Pull requests: detect drift

`plan` compares the configuration with the live cluster and exits `1` when anything would be
created, updated or removed. Run it from a job that can reach Kafka Connect and the secret store of
the target environment:

```yaml
# .github/workflows/connectors-plan.yml
on:
  pull_request:
    paths: ['connectors/**', 'package-lock.json']
jobs:
  plan:
    runs-on: [self-hosted] # reaches Kafka Connect of the staging environment
    steps:
      - uses: actions/checkout@v4
      - uses: actions/setup-node@v4
        with: { node-version: 22, cache: npm }
      - run: npm ci
      - name: Plan
        id: plan
        run: npx kafka-connect-toolkit plan -c connectors/config.yaml
        continue-on-error: true # exit 1 = the PR changes connectors; that is information, not failure
        env:
          NODE_ENV: staging
          SECRET_PROVIDER: aws
          KAFKA_CONNECT_SECRET: myapp/staging/kafka-connect
          DB_CONFIG_SECRET_PREFIX: myapp/staging/db
          KCT_LOG_FORMAT: json
      - if: steps.plan.outcome == 'failure'
        run: echo "::notice::This pull request changes Kafka Connect connectors — see the Plan step."
```

`plan` also exits `1` on an error (for example an unreachable Connect), so read the log rather than
the exit code alone. To make an unexpected drift block merges instead, drop `continue-on-error` and
run `plan` on the default branch after each deploy: a non-zero exit there means someone changed the
cluster by hand.

When CI cannot reach the cluster, `render` still catches broken configuration and lets reviewers
diff the generated connectors:

```bash
NODE_ENV=local PROJECT_NAME=myapp npx kafka-connect-toolkit render -c connectors/config.yaml -o connectors.json
git diff --no-index base-connectors.json connectors.json
```

`render` needs no Kafka Connect, and in env mode no database either; the credentials are only
template values.

## Deploys: stop → migrate → sync → resume

A migration that alters a captured table while its connector streams can produce events with a
schema the sinks cannot write, and a migration that adds a replica table must run **before** the sink
that writes into it. Pause the connectors around migrations:

```bash
set -euo pipefail
CFG=connectors/config.yaml

npx kafka-connect-toolkit stop -c "$CFG"        # pause every connector; slots are kept
trap 'npx kafka-connect-toolkit resume -c "$CFG"' EXIT   # never leave CDC paused on failure

npm run migrate                                  # your migrations: new replica tables, columns, …
npx kafka-connect-toolkit sync -c "$CFG"         # connectors shipped with this release
# trap → resume: resumes every connector and waits up to 30 s for RUNNING
```

- `sync` updates paused connectors without waiting for RUNNING; `resume` checks them all at once.
- A sink added by this release is created by `sync` and gets its snapshot signal then; its replica
  table must exist — created by the migration that ran just before.
- `stop` and `resume` act on **every** connector of the cluster. When several projects share one
  Connect cluster, coordinate the window or pause your connectors through the REST API yourself.
- WAL accumulates while connectors are paused. Keep the window short — minutes, not hours (see
  [doctor.md](doctor.md#the-failure-it-exists-for)).
- `sync` reports per-connector failures in its summary without a non-zero exit code. Follow it with
  `status` or `doctor` (exit `2` on an unhealthy result) to fail the pipeline on a connector that did
  not come back.

GitHub Actions example:

```yaml
jobs:
  deploy:
    runs-on: [self-hosted]
    environment: production
    concurrency: { group: production-deploy, cancel-in-progress: false }
    env:
      NODE_ENV: production
      SECRET_PROVIDER: aws
      KAFKA_CONNECT_SECRET: myapp/production/kafka-connect
      DB_CONFIG_SECRET_PREFIX: myapp/production/db
      KCT_LOG_FORMAT: json
    steps:
      - uses: actions/checkout@v4
      - uses: actions/setup-node@v4
        with: { node-version: 22, cache: npm }
      - run: npm ci
      - run: npx kafka-connect-toolkit stop -c connectors/config.yaml
      - run: npm run migrate
      - run: npx kafka-connect-toolkit sync -c connectors/config.yaml
      - run: npx kafka-connect-toolkit resume -c connectors/config.yaml
        if: always() # resume even when a migration failed
      - run: npx kafka-connect-toolkit doctor -c connectors/config.yaml
```

## Schedule: doctor

Run `doctor` every 15–30 minutes and alert on a non-zero exit; run `doctor --repair` on demand or
automatically. Share the deploy's concurrency group so the two never overlap. A complete workflow is
in [doctor.md](doctor.md#running-it-on-a-schedule).

## Kubernetes

The CLI needs no state of its own, so a `Job` (deploy hook) or `CronJob` (doctor) works:

```yaml
apiVersion: batch/v1
kind: CronJob
metadata: { name: cdc-doctor }
spec:
  schedule: '*/30 * * * *'
  concurrencyPolicy: Forbid
  jobTemplate:
    spec:
      template:
        spec:
          restartPolicy: Never
          containers:
            - name: doctor
              image: node:22-alpine
              workingDir: /app
              command:
                ['npx', '--yes', '@finverity/kafka-connect-toolkit', 'doctor', '-c', '/app/connectors/config.yaml']
              env:
                - { name: NODE_ENV, value: production }
                - { name: SECRET_PROVIDER, value: kubernetes }
                - { name: K8S_SECRETS_PATH, value: /etc/kct }
                - { name: KAFKA_CONNECT_SECRET, value: kafka-connect }
                - { name: DB_CONFIG_SECRET_PREFIX, value: db }
                - { name: KCT_LOG_FORMAT, value: json }
              volumeMounts:
                - { name: config, mountPath: /app/connectors }
                - { name: secrets, mountPath: /etc/kct, readOnly: true }
          volumes:
            - { name: config, configMap: { name: kct-config } }
            - { name: secrets, secret: { secretName: kct-secrets } }
```

A ConfigMap volume is flat; place the service files in a sub-directory with `items` (`key: orders.yaml`,
`path: services/orders.yaml`) so `services: !include_dir services` keeps working. Never point
`!include_dir` at the directory of the root file itself: it would include the root file. Building an
image with the configuration and a pinned toolkit version is an alternative to `npx --yes`. Map nested secret names to flat files with
`K8S_SECRET_ALIASES` ([secret-providers.md](secret-providers.md#kubernetes-mounted-files)).
