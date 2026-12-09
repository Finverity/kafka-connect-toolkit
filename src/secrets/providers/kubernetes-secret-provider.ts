import { existsSync, readFileSync } from 'node:fs';
import { isAbsolute, join, relative, resolve } from 'node:path';
import { logger } from '../../logger/logger.js';
import { errorMessageOf, type SecretProvider, type SecretValue } from '../secret-provider.js';

export const DEFAULT_SECRETS_PATH = '/etc/secrets';

const parseAliases = (): Record<string, string> => {
  const aliasesEnv = process.env.K8S_SECRET_ALIASES;
  if (!aliasesEnv) return {};
  try {
    const parsed: unknown = JSON.parse(aliasesEnv);
    if (typeof parsed !== 'object' || parsed === null || Array.isArray(parsed)) {
      return {};
    }
    return parsed as Record<string, string>;
  } catch (error) {
    logger.error('K8S_SECRET_ALIASES is not valid JSON, all aliases ignored: %s', errorMessageOf(error));
    return {};
  }
};

/**
 * Volume-mounted secret files (Kubernetes Secrets, Docker secrets, any mounted directory).
 * `getSecret('myapp/db/orders')` reads `<K8S_SECRETS_PATH>/myapp/db/orders` (default `/etc/secrets`).
 * `K8S_SECRET_ALIASES` (JSON object) maps a requested name to another file name.
 * JSON content is parsed; anything else is returned as the trimmed string.
 */
export class KubernetesSecretProvider implements SecretProvider {
  readonly basePath: string;
  readonly aliases: Record<string, string>;

  constructor() {
    this.basePath = resolve(process.env.K8S_SECRETS_PATH || DEFAULT_SECRETS_PATH);
    this.aliases = parseAliases();
  }

  async getSecret(secretName: string): Promise<SecretValue> {
    const resolvedName = this.aliases[secretName] || secretName;
    const filePath = this.safePath(resolvedName, secretName);
    if (!existsSync(filePath)) {
      throw new Error(`Secret file not found: "${filePath}" (requested: "${secretName}")`);
    }
    try {
      const content = readFileSync(filePath, 'utf-8').trim();
      try {
        return JSON.parse(content) as SecretValue;
      } catch {
        logger.debug('Secret "%s" content is not JSON, returning as plain string', secretName);
        return content;
      }
    } catch (error) {
      logger.error(`Failed to read secret file "${filePath}": %s`, errorMessageOf(error));
      throw error;
    }
  }

  /** Refuses any name that resolves outside the base directory (`../`, absolute paths). */
  private safePath(name: string, originalName: string): string {
    const target = resolve(join(this.basePath, name));
    const rel = relative(this.basePath, target);
    if (rel === '' || rel.startsWith('..') || isAbsolute(rel)) {
      throw new Error(`Invalid secret name: "${originalName || name}"`);
    }
    return target;
  }
}
