import type { KafkaAuthStrategy } from './kafka-auth-strategy.js';
import type { ApplicationCredentials, ConnectorProperties } from '../types.js';

/** No authentication: a local or private-network broker. */
export class PlaintextAuthStrategy implements KafkaAuthStrategy {
  buildConfig(_credentials: ApplicationCredentials, prefix: string): ConnectorProperties {
    return { [`${prefix}.security.protocol`]: 'PLAINTEXT' };
  }
}
