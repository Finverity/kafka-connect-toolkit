import type { KafkaAuthStrategy } from './kafka-auth-strategy.js';
import { buildJaasConfig, buildStoreProperties } from './ssl-properties.js';
import type { ApplicationCredentials, ConnectorProperties } from '../types.js';

const PLAIN_LOGIN_MODULE = 'org.apache.kafka.common.security.plain.PlainLoginModule';
const SASL_SSL = 'SASL_SSL';

/** SASL/PLAIN (Confluent Cloud, Azure Event Hubs, ...). */
export class SaslPlainAuthStrategy implements KafkaAuthStrategy {
  buildConfig(credentials: ApplicationCredentials, prefix: string): ConnectorProperties {
    const protocol = credentials.kafka_security_protocol || SASL_SSL;
    const config: ConnectorProperties = {
      [`${prefix}.security.protocol`]: protocol,
      [`${prefix}.sasl.mechanism`]: 'PLAIN',
      [`${prefix}.sasl.jaas.config`]: buildJaasConfig(PLAIN_LOGIN_MODULE, credentials),
    };
    if (protocol === SASL_SSL) {
      Object.assign(config, buildStoreProperties(credentials, prefix));
      if (credentials.kafka_ssl_endpoint_identification_algorithm) {
        config[`${prefix}.ssl.endpoint.identification.algorithm`] =
          credentials.kafka_ssl_endpoint_identification_algorithm;
      }
    }
    return config;
  }
}
