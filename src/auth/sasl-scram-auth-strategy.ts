import type { KafkaAuthStrategy } from './kafka-auth-strategy.js';
import { buildJaasConfig, buildStoreProperties } from './ssl-properties.js';
import type { ApplicationCredentials, ConnectorProperties } from '../types.js';

const SCRAM_LOGIN_MODULE = 'org.apache.kafka.common.security.scram.ScramLoginModule';

export type ScramMechanism = 'SCRAM-SHA-256' | 'SCRAM-SHA-512';

/** SASL/SCRAM (AWS MSK, Strimzi, ...). Always verifies the broker host name. */
export class SaslScramAuthStrategy implements KafkaAuthStrategy {
  constructor(private readonly mechanism: ScramMechanism = 'SCRAM-SHA-512') {}

  buildConfig(credentials: ApplicationCredentials, prefix: string): ConnectorProperties {
    return {
      [`${prefix}.security.protocol`]: credentials.kafka_security_protocol || 'SASL_SSL',
      [`${prefix}.sasl.mechanism`]: this.mechanism,
      [`${prefix}.sasl.jaas.config`]: buildJaasConfig(SCRAM_LOGIN_MODULE, credentials),
      ...buildStoreProperties(credentials, prefix),
      [`${prefix}.ssl.endpoint.identification.algorithm`]: 'https',
    };
  }
}
