# Examples

| Path                                       | What it is                                                                              |
| ------------------------------------------ | --------------------------------------------------------------------------------------- |
| [`docker-compose.yml`](docker-compose.yml) | A local CDC stack: PostgreSQL, Kafka and Kafka Connect with Debezium and the JDBC sink. |
| [`postgres-init/`](postgres-init)          | SQL run on first start: the `orders`, `billing` and `analytics` databases.              |
| [`quickstart/`](quickstart)                | A two-service configuration: `orders` is captured, `billing` receives a replica.        |

The same stack and configuration back the end-to-end test suite (`npm run test:e2e`).

## The stack

```bash
npm run e2e:up     # docker compose -f examples/docker-compose.yml up -d --wait
npm run e2e:down   # stop and remove the volumes
```

| Service         | Image                                                                                     | Inside the network   | From the host     |
| --------------- | ----------------------------------------------------------------------------------------- | -------------------- | ----------------- |
| `postgres`      | `postgres:15-alpine`, `wal_level=logical`                                                 | `postgres:5432`      | `localhost:25432` |
| `kafka`         | `confluentinc/cp-kafka:7.8.0` (KRaft)                                                     | `kafka:29092`        | `localhost:29192` |
| `kafka-connect` | `confluentinc/cp-kafka-connect:8.0.0` + Debezium PostgreSQL 3.1.2 + Confluent JDBC 10.8.4 | `kafka-connect:8083` | `localhost:28083` |

Host ports are unusual on purpose, so the stack can run next to other local stacks; override them
with `KCT_POSTGRES_PORT`, `KCT_KAFKA_PORT` and `KCT_CONNECT_PORT`. They bind to `127.0.0.1` only.
PostgreSQL's user and password are `postgres` / `postgres`. The worker's internal topics are Kafka's
stock `connect-configs`, `connect-offsets` and `connect-status`.

The databases:

| Database    | Tables                                                                                            | Role                                                              |
| ----------- | ------------------------------------------------------------------------------------------------- | ----------------------------------------------------------------- |
| `orders`    | `customers (id, name, email, status, created_at)`, `orders (id, customer_id, amount, created_at)` | captured by Debezium                                              |
| `billing`   | `customers (id, name, status)`                                                                    | replica target of `orders.customers`                              |
| `analytics` | `customers (id, name, status)`                                                                    | a second target, used by the end-to-end suite to add a sink later |

## The quickstart configuration

```text
quickstart/
├── .env.example        # environment for this stack
├── config.yaml         # root: base + every file in services/
├── base.yaml           # Kafka Connect URL, fallback DB connection, defaults
└── services/
    ├── billing.yaml    # billing_service: sink target only
    └── orders.yaml     # orders_service: source + data_sharing → billing_service
```

- `config.yaml` uses `base: !include base.yaml` and `services: !include_dir services`.
- `base.yaml` takes every endpoint and credential from [templates](../docs/configuration.md#templates)
  (`<%= kafka_connect_url %>`, `<%= base_db_host %>`, …) and sets `topic_prefix` and
  `snapshot_mode` for every service.
- `orders.yaml` captures `customers` and `orders`, never captures `customers.email`, and replicates
  `id`, `name` and `status` of `customers` into `billing_service`.
- `.env.example` points the connectors at the Docker names (`DB_HOST=postgres`,
  `KAFKA_URL=kafka:29092`) and the CLI at the host ports (`CLI_DB_HOST=localhost`,
  `CLI_DB_PORT=25432`, `CLI_KAFKA_URL=localhost:29192`). `CPU_OPTIMIZED=true` selects the laptop
  profile.

## Walkthrough

From the repository root, after `npm ci && npm run build && npm run e2e:up`:

```bash
alias qs='npx kafka-connect-toolkit --env-file examples/quickstart/.env.example -c examples/quickstart/config.yaml'

qs render | jq '.[].name'     # the two connectors, nothing contacted
qs prepare                    # heartbeat + signal table in "orders"
qs plan                       # "Would create" × 2, exit 1
qs sync                       # create them; the source snapshots orders.customers and orders.orders
qs status                     # both RUNNING
qs doctor                     # healthy, exit 0
qs plan                       # converged, exit 0
```

`alias` works in an interactive shell; in a script, repeat the options.

See the replication:

```bash
psql postgresql://postgres:postgres@localhost:25432/billing -c 'SELECT * FROM customers ORDER BY id'

psql postgresql://postgres:postgres@localhost:25432/orders \
  -c "INSERT INTO customers (id, name, email) VALUES (3, 'Linus', 'linus@example.com')"
psql postgresql://postgres:postgres@localhost:25432/billing -c 'SELECT * FROM customers ORDER BY id'
```

No local `psql`? Use `docker compose -f examples/docker-compose.yml exec postgres psql -U postgres -d billing -c '…'`.

Try a change:

1. Add `created_at` to the replica: `ALTER TABLE customers ADD COLUMN created_at TIMESTAMPTZ` in
   `billing`, then add `created_at` to `columns` in `services/orders.yaml`.
2. `qs plan` shows the property diff of the sink; `qs sync` updates it and sends an incremental
   snapshot signal, so existing rows get the new column.
3. Remove the `data_sharing` entry and run `qs sync`: the sink is pruned (it carries the
   `quickstart-` prefix).

## Using it as a template

Copy `quickstart/` next to your project, rename the services, and keep endpoints and credentials in
the environment. In production, switch from `.env` to a [secret provider](../docs/secret-providers.md)
and drop the `CLI_*` variables if the CLI reaches the database and brokers the same way Connect does.
