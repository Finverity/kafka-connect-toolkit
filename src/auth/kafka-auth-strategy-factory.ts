import { isSaslEnabled, type KafkaAuthStrategy } from './kafka-auth-strategy.js';
import { PlaintextAuthStrategy } from './plaintext-auth-strategy.js';
import { SaslPlainAuthStrategy } from './sasl-plain-auth-strategy.js';
import { SaslScramAuthStrategy } from './sasl-scram-auth-strategy.js';
import type { ApplicationCredentials } from '../types.js';

const DEFAULT_SASL_MECHANISM = 'SCRAM-SHA-512';

/** Picks the authentication strategy from `enable_kafka_sasl` and `kafka_sasl_mechanism`. */
export class KafkaAuthStrategyFactory {
  static create(credentials: ApplicationCredentials): KafkaAuthStrategy {
    if (!isSaslEnabled(credentials)) {
      return new PlaintextAuthStrategy();
    }
    const mechanism = credentials.kafka_sasl_mechanism || DEFAULT_SASL_MECHANISM;
    switch (mechanism) {
      case 'PLAIN':
        return new SaslPlainAuthStrategy();
      case 'SCRAM-SHA-256':
      case 'SCRAM-SHA-512':
        return new SaslScramAuthStrategy(mechanism);
      default:
        throw new Error(`Unsupported SASL mechanism: ${mechanism}`);
    }
  }
}
