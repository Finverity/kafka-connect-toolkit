# Library API

`@finverity/kafka-connect-toolkit` is an ES module with TypeScript declarations. Everything the CLI
does is available from code — to wrap it in a platform's own command, to render connectors in tests,
or to plug in a secret store.

```ts
import { runCli, Application, buildExpectedConnectors } from '@finverity/kafka-connect-toolkit';
```

## Wrapping the CLI

`runCli(argv, options)` loads `.env` and the `--env-file`s, runs one command and returns its exit
code. It never calls `process.exit`.

```ts
// bin/connectors.mjs — the platform's own entry point
import { fileURLToPath } from 'node:url';
import { runCli } from '@finverity/kafka-connect-toolkit';

process.exitCode = await runCli(process.argv.slice(2), {
  // fallbacks when the environment does not set them
  defaults: { projectName: 'myplatform', serviceKeySuffix: '_service' },
  // a relative -c is resolved against the configuration directory, not the caller's cwd
  baseDir: fileURLToPath(new URL('../connectors/', import.meta.url)),
  // argument values applied when the command line does not set them
  defaultArgs: { prune: 'all', configFile: 'config.yaml' },
});
```

```json
{ "scripts": { "connectors:sync": "node bin/connectors.mjs sync", "connectors:plan": "node bin/connectors.mjs plan" } }
```

### `RunCliOptions`

| Option             | Type                          | Meaning                                                                                      |
| ------------------ | ----------------------------- | -------------------------------------------------------------------------------------------- |
| `envFiles`         | `string[]`                    | Files loaded before the `--env-file`s. Default `['.env']`. Pass `[]` to skip `.env`.         |
| `defaults`         | `Partial<CredentialDefaults>` | Fallback values, see below.                                                                  |
| `baseDir`          | `string`                      | Directory a relative configuration path is resolved against. Default: the working directory. |
| `defaultArgs`      | `{ prune?, configFile? }`     | `prune` applies to `sync` / `plan` when `--prune` is absent.                                 |
| `operationManager` | `OperationManager`            | Replace or add operations (`new OperationManager({ sync: mySync })`).                        |

### `CredentialDefaults`

Exported as `DEFAULT_CREDENTIAL_DEFAULTS`:

| Key                | Default                 | Fallback for                                                       |
| ------------------ | ----------------------- | ------------------------------------------------------------------ |
| `projectName`      | `app`                   | `PROJECT_NAME`                                                     |
| `dbHost`           | `localhost`             | `DB_HOST` (env mode, or `NODE_ENV=local`)                          |
| `dbUser`           | `postgres`              | `DEBEZIUM_DB_USERNAME` / `DB_USERNAME`                             |
| `dbPassword`       | `postgres`              | `DEBEZIUM_DB_PASSWORD` / `DB_PASSWORD`                             |
| `kafkaConnectUrl`  | `http://localhost:8083` | `KAFKA_CONNECT_URL`                                                |
| `kafkaUrl`         | `localhost:9092`        | `KAFKA_URL`                                                        |
| `serviceKeySuffix` | `_service`              | Suffix of the logical key of `DB_CONFIG_<NAME>` (`<name><suffix>`) |

In secret-store mode outside `NODE_ENV=local`, the host, user, password and URL defaults are not
applied (see [environment.md](environment.md#secret-store-mode)).

## Running one command

```ts
import { Application } from '@finverity/kafka-connect-toolkit';

const app = new Application({ defaults: { projectName: 'myplatform' } });
const exitCode = await app.run(['plan', '-c', 'connectors/config.yaml']);
```

`Application.run` does not load `.env` files; set the environment first (or use `runCli`).

## Rendering connectors without a cluster

`buildExpectedConnectors` is pure: it returns every connector exactly as it would be sent to Kafka
Connect, sources first. Use it in unit tests of your configuration.

```ts
import { Application, buildExpectedConnectors } from '@finverity/kafka-connect-toolkit';

process.env.PROJECT_NAME = 'test';
const app = new Application();
const { config, credentials } = await app.loadConfigurationAndCredentials({
  operation: 'render',
  configFile: 'connectors/config.yaml',
  debug: false,
});
const connectors = buildExpectedConnectors(config, 'test', credentials);

expect(connectors.map((c) => c.name)).toContain('test-sink-customers-from-orders_service-to-billing_service');
expect(connectors.find((c) => c.type === 'source')?.config['column.exclude.list']).toBe('public.customers.email');
```

Each item is `{ type: 'source' | 'sink', name, config, fullConfig }`.

Lower-level pieces are exported too:

| Export                                                    | Purpose                                                                                                                                                                                                                                 |
| --------------------------------------------------------- | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `loadConfig(file, variables)`, `loadYamlFile`             | Load YAML with EJS and `!include` / `!include_dir`.                                                                                                                                                                                     |
| `validateConfig(config)`                                  | Throw on the first configuration problem.                                                                                                                                                                                               |
| `fillMissingDbConfig(config, databases)`                  | Apply the [connection precedence](configuration.md#database-connection-precedence).                                                                                                                                                     |
| `ConfigurationManager`                                    | `load` + `validate` + `extend` as the CLI does.                                                                                                                                                                                         |
| `resolveServiceSchema(service, credentials)`              | The schema a service's connectors use.                                                                                                                                                                                                  |
| `SourceConfigBuilder`, `SinkConfigBuilder`                | Build one connector.                                                                                                                                                                                                                    |
| `resolveJdbcSinkConnectorClass()`                         | The sink class (`JDBC_SINK_CONNECTOR_CLASS`).                                                                                                                                                                                           |
| `CredentialManager`, `mapDbSecret`, `readDbConfigEntries` | Credential loading.                                                                                                                                                                                                                     |
| `KafkaAuthStrategyFactory`                                | Kafka security properties for a prefix.                                                                                                                                                                                                 |
| `KafkaConnectService`                                     | Thin Kafka Connect REST client (`{ kafkaConnectUrl, httpClient? }`).                                                                                                                                                                    |
| `DatabaseSnapshotSignaler`                                | Insert `execute-snapshot` signals.                                                                                                                                                                                                      |
| `buildPrepareStatements(schema, service)`                 | The SQL `prepare` runs.                                                                                                                                                                                                                 |
| `EnvironmentDetector`                                     | `NODE_ENV` → local or deployed.                                                                                                                                                                                                         |
| Operations                                                | `SyncOperation`, `InitOperation`, `StatusOperation`, `StopAllOperation`, `ResumeAllOperation`, `RemoveAllOperation`, `PrepareOperation`, `RenderOperation`, `DoctorOperation`, base `Operation`, `OperationManager`, `OPERATION_NAMES`. |
| Constants                                                 | `CONNECTOR_STATE`, `HEARTBEAT_TABLE`, `SIGNAL_TABLE_PREFIX`, `DEFAULT_DATABASE_SCHEMA`, `PRUNE_MODES`, `DEFAULT_PRUNE_MODE`, `DEFAULT_CONFIG_FILE`, `isCpuOptimized`, `resolveCliDatabaseEndpoint`.                                     |
| `logger`                                                  | The [pino](https://getpino.io/) logger; set `logger.level`.                                                                                                                                                                             |
| Types                                                     | `ToolkitConfig`, `ServiceConfig`, `DataShareConfig`, `Credentials`, `ConnectorDefinition`, …                                                                                                                                            |

## Custom secret providers

```ts
import { SecretProviderFactory, runCli } from '@finverity/kafka-connect-toolkit';

SecretProviderFactory.register('my-store', () => ({
  async getSecret(name) {
    return JSON.parse(await myStore.read(name));
  },
}));

process.env.SECRET_PROVIDER ??= 'my-store';
process.exitCode = await runCli(process.argv.slice(2));
```

See [secret-providers.md](secret-providers.md#custom-providers).

## Custom operations

```ts
import { Operation, OperationManager, runCli, type OperationContext } from '@finverity/kafka-connect-toolkit';

class ListOperation extends Operation {
  async execute({ connectorService, environment }: OperationContext) {
    const names = await connectorService.getExistingConnectors();
    console.log(names.join('\n'));
    return { operation: 'status' as const, total_connectors: names.length, environment: environment.name };
  }
}

process.exitCode = await runCli(process.argv.slice(2), {
  operationManager: new OperationManager({ status: new ListOperation() }),
});
```

Operation names are fixed (`OPERATION_NAMES`); an override replaces the implementation behind one of
them.
