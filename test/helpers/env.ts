import { dirname, resolve } from 'node:path';
import { fileURLToPath } from 'node:url';

/** Directory of the shared YAML fixtures. */
export const FIXTURES_DIR = resolve(dirname(fileURLToPath(import.meta.url)), '../fixtures');

export const SHOP_CONFIG = resolve(FIXTURES_DIR, 'shop/config.yaml');
export const SHOP_CONFIG_DIR = resolve(FIXTURES_DIR, 'shop/config-dir.yaml');

/** Template variables that render the shop fixture. */
export const SHOP_TEMPLATE_VARIABLES = {
  project_name: 'shop',
  kafka_connect_url: 'http://connect:8083',
  base_db_host: 'pg',
  base_db_port: '5432',
  base_db_username: 'debezium',
  base_db_password: 'secret',
};

/** Variables the toolkit reads; cleared before each test so the developer's shell never leaks in. */
const TOOLKIT_ENV_PATTERN =
  /^(DB_|DEBEZIUM_|KAFKA_|AWS_MSK_|ENABLE_KAFKA_SASL|PROJECT_NAME|NODE_ENV|SECRET_PROVIDER|CPU_OPTIMIZED|JDBC_SINK_CONNECTOR_CLASS|BASE_DB_)/;

/**
 * Snapshots `process.env`, removes every toolkit variable, and returns a function that restores
 * the snapshot exactly (added keys deleted, changed keys reset).
 */
export const isolateEnv = (): (() => void) => {
  const snapshot = { ...process.env };
  for (const key of Object.keys(process.env)) {
    if (TOOLKIT_ENV_PATTERN.test(key)) delete process.env[key];
  }
  return () => {
    for (const key of Object.keys(process.env)) {
      if (!(key in snapshot)) delete process.env[key];
    }
    Object.assign(process.env, snapshot);
  };
};
