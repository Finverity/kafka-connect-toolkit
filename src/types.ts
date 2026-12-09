/**
 * Shared types of the toolkit. Property names mirror the YAML keys (snake_case) on purpose:
 * a configuration file is read as-is, so the types describe exactly what a user writes.
 */

/** A scalar a YAML value or an environment variable can carry. */
export type Scalar = string | number | boolean;

/** Kafka Connect connector properties: every value is sent to the REST API as a string. */
export type ConnectorProperties = Record<string, string>;

/** A connector as `POST /connectors` expects it. */
export interface ConnectorDefinition {
  name: string;
  config: ConnectorProperties;
}

/** A sink whose configuration could not be built: reported and never sent to Connect. */
export interface SkippedConnectorDefinition {
  name: string;
  skip: true;
  reason: string;
}

export type BuiltSinkConnector = ConnectorDefinition | SkippedConnectorDefinition;

/** One `data_sharing` entry: replicate `source_table` of a service into `target_database`. */
export interface DataShareConfig {
  source_table: string;
  target_database: string;
  /** Name of the table in the target database. Defaults to `source_table`. */
  target_table?: string;
  /** Columns to replicate. Every column when omitted. */
  columns?: string[];
  /** Key column of the upsert. Derived from `columns` when omitted. */
  primary_key_field?: string;
  /** JDBC dialect of the target. Only `postgresql` is built in. */
  target_dialect?: string;
}

/**
 * One service (one logical database). A service with `connector_name` captures its `tables`
 * with a Debezium source connector; a service without it is a sink target only.
 */
export interface ServiceConfig {
  /** Logical database name. Credentials may map it to a different physical database. */
  db_name: string;
  connector_name?: string;
  tables?: string[];
  schema?: string;

  db_host?: string;
  db_port?: string | number;
  db_user?: string;
  db_password?: string;

  snapshot_mode?: string;
  heartbeat_interval_ms?: Scalar;
  max_batch_size?: Scalar;
  poll_interval_ms?: Scalar;

  topic_prefix?: string;
  slot_name?: string;
  publication_name?: string;
  database_server_name?: string;

  /** Enum columns whose source type must be propagated, per table. */
  enum_columns?: Record<string, string[]>;
  /** Comma-separated `table.column` entries never captured. */
  column_exclude_list?: string;
  /** Extra source connector properties, sent verbatim (stringified). */
  custom_connector_properties?: Record<string, Scalar>;
  /** Primary key column per table, used by sinks of that table. */
  table_primary_keys?: Record<string, string>;
  /** Sink connectors fed by this service's tables, by name. */
  data_sharing?: Record<string, DataShareConfig>;

  [key: string]: unknown;
}

/** The `kafka_connect` section: where Connect lives and the fallback database connection. */
export interface KafkaConnectSection {
  kafka_connect_url: string;
  db_host?: string;
  db_port?: string | number;
  db_user?: string;
  db_password?: string;
  [key: string]: unknown;
}

/** Configuration after loading: every service file merged under `connectors`. */
export interface ToolkitConfig {
  kafka_connect: KafkaConnectSection;
  default_connector_settings?: Record<string, unknown>;
  naming?: Record<string, string>;
  connectors: Record<string, ServiceConfig>;
  [key: string]: unknown;
}

/** Credentials of one database, keyed in {@link Credentials.databases} by logical name. */
export interface DatabaseCredential {
  db_host?: string;
  db_port?: string;
  db_user?: string;
  db_pass?: string;
  db_schema?: string;
  /** Physical database name, when it differs from the logical `db_name` of the YAML. */
  db_name?: string;
}

/**
 * Application-level settings: Kafka, Kafka Connect and the base database connection.
 * They are also the EJS variables of the configuration files (`<%= kafka_connect_url %>`).
 */
export interface ApplicationCredentials {
  project_name?: string;
  kafka_connect_url?: string;
  base_db_host?: string;
  base_db_port?: string;
  base_db_username?: string;
  base_db_password?: string;
  kafka_url?: string;
  /** SASL user name. Historically named after AWS MSK; any SASL broker works. */
  aws_msk_username?: string;
  aws_msk_password?: string;
  enable_kafka_sasl?: string | boolean;
  kafka_sasl_mechanism?: string;
  kafka_security_protocol?: string;
  kafka_ssl_truststore_location?: string;
  kafka_ssl_truststore_password?: string;
  kafka_ssl_keystore_location?: string;
  kafka_ssl_keystore_password?: string;
  kafka_ssl_key_password?: string;
  kafka_ssl_endpoint_identification_algorithm?: string;
  db_ssl?: string;
  db_ssl_reject_unauthorized?: string;
  node_tls_reject_unauthorized?: string;
  db_connection_with_no_ssl?: string;
}

export interface Credentials {
  application: ApplicationCredentials;
  databases: Record<string, DatabaseCredential>;
}

/** What the connector builders read: application settings plus the per-database credentials. */
export type BuilderCredentials = ApplicationCredentials & {
  databases?: Record<string, DatabaseCredential>;
};

/** Configuration with credentials applied, as operations receive it. */
export interface ExtendedConfig extends ToolkitConfig {
  applicationCredentials: ApplicationCredentials;
  project_name?: string;
  debug?: boolean;
}

/** Status body of `GET /connectors/{name}/status`. */
export interface ConnectorTaskStatus {
  id: number;
  state: string;
  worker_id?: string;
  trace?: string;
}

export interface ConnectorStatus {
  name?: string;
  connector?: { state: string; worker_id?: string; trace?: string };
  tasks?: ConnectorTaskStatus[];
  type?: string;
}

export interface ConnectorDetails {
  name: string;
  status: ConnectorStatus | null;
  config: ConnectorProperties | null;
}
