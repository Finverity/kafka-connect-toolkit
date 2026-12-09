# Secret providers

Outside env mode (see [credential mode](environment.md#credential-mode)), the toolkit reads two kinds
of secret through a provider:

- the **application secret**, named by `KAFKA_CONNECT_SECRET`;
- one **database secret** per `db_name`, at `<DB_CONFIG_SECRET_PREFIX>/<db_name>`, plus any
  `master_path` secrets named in `DB_CONFIG_<NAME>`.

Their JSON layouts are described in [environment.md](environment.md#secret-store-mode). Select the
provider with `SECRET_PROVIDER`; outside `NODE_ENV=local` it defaults to `aws`.

| Provider     | `SECRET_PROVIDER` | Reads                                                       |
| ------------ | ----------------- | ----------------------------------------------------------- |
| AWS          | `aws`             | AWS Secrets Manager                                         |
| Vault        | `vault`           | HashiCorp Vault KV v1 / v2                                  |
| Kubernetes   | `kubernetes`      | Files of a mounted directory (Kubernetes or Docker secrets) |
| Conjur       | `conjur`          | CyberArk Conjur variables                                   |
| CyberArk CCP | `cyberark`        | CyberArk Central Credential Provider                        |
| Custom       | your name         | Anything — register it from code                            |

`SECRET_PROVIDER=env` is not a provider in this sense: it switches to flat environment variables
([env mode](environment.md#env-mode)).

## AWS Secrets Manager

```bash
npm i @aws-sdk/client-secrets-manager   # optional peer dependency, needed only here
```

| Variable     | Meaning                                                                   |
| ------------ | ------------------------------------------------------------------------- |
| `AWS_REGION` | Region. Unset → the SDK's own resolution (profile, instance metadata, …). |

Credentials are the SDK's default chain (environment, profile, web identity, instance or task
role). Each secret is a JSON string.

```bash
NODE_ENV=production
KAFKA_CONNECT_SECRET=myapp/kafka-connect
DB_CONFIG_SECRET_PREFIX=myapp/db           # reads myapp/db/orders, myapp/db/billing
```

The identity needs `secretsmanager:GetSecretValue` on those secrets.

## HashiCorp Vault

| Variable                           | Meaning                                                                                           |
| ---------------------------------- | ------------------------------------------------------------------------------------------------- |
| `VAULT_ADDR`                       | **Required.** e.g. `https://vault.internal:8200`.                                                 |
| `VAULT_TOKEN`                      | Token authentication.                                                                             |
| `VAULT_ROLE_ID`, `VAULT_SECRET_ID` | AppRole authentication (used when `VAULT_ROLE_ID` is set); the token is renewed every 45 minutes. |
| `VAULT_KV_VERSION`                 | `v2` (default) or `v1`.                                                                           |
| `VAULT_NAMESPACE`                  | Vault Enterprise namespace (`X-Vault-Namespace`).                                                 |

The KV engine must be mounted at `secret/`. A secret name is a path under it: with KV v2,
`myapp/db/orders` is read from `/v1/secret/data/myapp/db/orders`; with v1 from
`/v1/secret/myapp/db/orders`.

```bash
SECRET_PROVIDER=vault
VAULT_ADDR=https://vault.internal:8200
VAULT_ROLE_ID=…
VAULT_SECRET_ID=…
KAFKA_CONNECT_SECRET=myapp/kafka-connect
DB_CONFIG_SECRET_PREFIX=myapp/db
```

## Kubernetes (mounted files)

| Variable             | Default        | Meaning                                                           |
| -------------------- | -------------- | ----------------------------------------------------------------- |
| `K8S_SECRETS_PATH`   | `/etc/secrets` | Directory the secrets are mounted in.                             |
| `K8S_SECRET_ALIASES` |                | JSON object mapping a requested secret name to another file name. |

`getSecret('myapp/db/orders')` reads the file `<K8S_SECRETS_PATH>/myapp/db/orders`. JSON content is
parsed; anything else is returned as a trimmed string. Names that resolve outside the directory are
refused.

Kubernetes secret keys cannot contain `/`, so map nested names to flat files with aliases:

```bash
SECRET_PROVIDER=kubernetes
K8S_SECRETS_PATH=/etc/kct
KAFKA_CONNECT_SECRET=kafka-connect
DB_CONFIG_SECRET_PREFIX=db
K8S_SECRET_ALIASES='{"db/orders":"db-orders.json","db/billing":"db-billing.json"}'
```

```yaml
volumes:
  - name: kct-secrets
    secret:
      secretName: kct-secrets # keys: kafka-connect, db-orders.json, db-billing.json
containers:
  - volumeMounts:
      - { name: kct-secrets, mountPath: /etc/kct, readOnly: true }
```

## CyberArk Conjur

| Variable            | Meaning                                            |
| ------------------- | -------------------------------------------------- |
| `CONJUR_URL`        | **Required.** Conjur base URL.                     |
| `CONJUR_ACCOUNT`    | **Required.** Account.                             |
| `CONJUR_LOGIN`      | **Required.** Host or user login, e.g. `host/kct`. |
| `CONJUR_API_KEY`    | **Required.** API key of that login.               |
| `CONJUR_SSL_VERIFY` | `false` disables TLS certificate verification.     |

The provider authenticates with `POST /authn/<account>/<login>/authenticate` and reads a secret
name as the variable id: `GET /secrets/<account>/variable/<id>`. Store each secret as a JSON string.

## CyberArk Central Credential Provider

| Variable                                  | Meaning                                             |
| ----------------------------------------- | --------------------------------------------------- |
| `CYBERARK_BASE_URL`                       | **Required.** CCP base URL.                         |
| `CYBERARK_APP_ID`                         | **Required.** Application id.                       |
| `CYBERARK_SAFE`                           | **Required.** Safe.                                 |
| `CYBERARK_CERT_PATH`, `CYBERARK_KEY_PATH` | Client certificate and key, used when both are set. |

A secret name is the CCP object:
`GET /AIMWebService/api/Accounts?AppID=<app>&Safe=<safe>&Object=<name>`. When the account's
`Content` is JSON it is parsed and returned, so store the [secret layouts](environment.md#secret-store-mode)
as JSON in `Content`. Otherwise the raw CCP response is returned, whose keys (`UserName`, `Address`,
…) the toolkit does not map.

## Custom providers

A provider implements one method:

```ts
interface SecretProvider {
  getSecret(name: string): Promise<Record<string, unknown> | string>;
}
```

Register it before running the CLI from your own entry point, then select it with
`SECRET_PROVIDER`:

```ts
import { SecretManagerServiceClient } from '@google-cloud/secret-manager';
import { SecretProviderFactory, runCli } from '@finverity/kafka-connect-toolkit';

const client = new SecretManagerServiceClient();

SecretProviderFactory.register('gcp', () => ({
  async getSecret(name) {
    // GCP secret ids cannot contain "/": "myapp/db/orders" → "myapp-db-orders"
    const id = name.replaceAll('/', '-');
    const [version] = await client.accessSecretVersion({ name: `projects/my-project/secrets/${id}/versions/latest` });
    return JSON.parse(version.payload?.data?.toString() ?? '{}');
  },
}));

process.env.SECRET_PROVIDER ??= 'gcp';
process.exitCode = await runCli(process.argv.slice(2));
```

A registered provider replaces a built-in one of the same name. `SecretProviderFactory.unregister`
removes it again and `SecretProviderFactory.availableProviders()` lists the names `create` accepts.
The stock `kafka-connect-toolkit` binary only knows the built-in providers.
