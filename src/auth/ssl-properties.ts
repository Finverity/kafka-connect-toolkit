import type { ApplicationCredentials, ConnectorProperties } from '../types.js';

/** Trust store and key store properties, set only for the values that are present. */
export const buildStoreProperties = (credentials: ApplicationCredentials, prefix: string): ConnectorProperties => {
  const sslConfig: ConnectorProperties = {};
  if (credentials.kafka_ssl_truststore_location) {
    sslConfig[`${prefix}.ssl.truststore.location`] = credentials.kafka_ssl_truststore_location;
    if (credentials.kafka_ssl_truststore_password) {
      sslConfig[`${prefix}.ssl.truststore.password`] = credentials.kafka_ssl_truststore_password;
    }
  }
  if (credentials.kafka_ssl_keystore_location) {
    sslConfig[`${prefix}.ssl.keystore.location`] = credentials.kafka_ssl_keystore_location;
    sslConfig[`${prefix}.ssl.keystore.password`] = credentials.kafka_ssl_keystore_password as string;
    sslConfig[`${prefix}.ssl.key.password`] = credentials.kafka_ssl_key_password as string;
  }
  return sslConfig;
};

/** The JAAS line of a SASL login module. */
export const buildJaasConfig = (loginModule: string, credentials: ApplicationCredentials): string =>
  `${loginModule} required ` +
  `username="${credentials.aws_msk_username}" ` +
  `password="${credentials.aws_msk_password}";`;
