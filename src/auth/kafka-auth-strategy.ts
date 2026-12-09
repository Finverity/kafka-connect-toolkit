import type { ApplicationCredentials, ConnectorProperties } from '../types.js';

/**
 * Builds the Kafka client security properties of a connector under a property prefix
 * (`producer.override`, `consumer.override`, `confluent.topic`).
 */
export interface KafkaAuthStrategy {
  buildConfig(credentials: ApplicationCredentials, prefix: string): ConnectorProperties;
}

/** `true` when SASL is switched on, whether the flag came from YAML (boolean) or an env var (string). */
export const isSaslEnabled = (credentials: ApplicationCredentials): boolean =>
  credentials.enable_kafka_sasl === 'true' || credentials.enable_kafka_sasl === true;
