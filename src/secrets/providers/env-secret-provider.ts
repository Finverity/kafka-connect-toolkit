import { logger } from '../../logger/logger.js';
import type { SecretProvider, SecretValue } from '../secret-provider.js';

/**
 * Reads secrets from environment variables: `getSecret('KAFKA_SECRET')` returns the parsed JSON
 * of `process.env.KAFKA_SECRET`, the raw string when it is not JSON, and `{}` when it is unset.
 */
export class EnvSecretProvider implements SecretProvider {
  async getSecret(secretName: string): Promise<SecretValue> {
    const value = process.env[secretName];
    if (!value) {
      logger.warn(`Environment variable "${secretName}" not found, returning empty object`);
      return {};
    }
    try {
      return JSON.parse(value) as SecretValue;
    } catch {
      return value;
    }
  }
}
