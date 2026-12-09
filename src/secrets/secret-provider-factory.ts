import { logger } from '../logger/logger.js';
import type { SecretProvider, SecretProviderCreator } from './secret-provider.js';

const BUILT_IN_PROVIDERS: Record<string, SecretProviderCreator> = {
  aws: async () => new (await import('./providers/aws-secret-provider.js')).AwsSecretProvider(),
  conjur: async () => new (await import('./providers/conjur-secret-provider.js')).ConjurSecretProvider(),
  cyberark: async () => new (await import('./providers/cyberark-secret-provider.js')).CyberarkSecretProvider(),
  vault: async () => new (await import('./providers/vault-secret-provider.js')).VaultSecretProvider(),
  kubernetes: async () => new (await import('./providers/kubernetes-secret-provider.js')).KubernetesSecretProvider(),
  env: async () => new (await import('./providers/env-secret-provider.js')).EnvSecretProvider(),
};

const customProviders = new Map<string, SecretProviderCreator>();

/** `SECRET_PROVIDER`, else `env` when `NODE_ENV` is `local` (the default), else `aws`. */
export const resolveSecretProviderName = (): string => {
  const isLocal = (process.env.NODE_ENV || 'local') === 'local';
  return process.env.SECRET_PROVIDER || (isLocal ? 'env' : 'aws');
};

/**
 * Creates secret providers by name: `aws`, `conjur`, `cyberark`, `vault`, `kubernetes`, `env`,
 * plus any registered with {@link SecretProviderFactory.register}.
 */
export class SecretProviderFactory {
  /**
   * Registers a custom provider, selectable with `SECRET_PROVIDER=<name>`. A custom provider
   * replaces a built-in one of the same name.
   *
   * @example
   * SecretProviderFactory.register('gcp', () => new MyGcpSecretProvider());
   */
  static register(name: string, creator: SecretProviderCreator): void {
    customProviders.set(name, creator);
  }

  /** Removes a custom provider (the built-in one of that name, if any, applies again). */
  static unregister(name: string): void {
    customProviders.delete(name);
  }

  /** Names that `create` accepts. */
  static availableProviders(): string[] {
    return [...new Set([...Object.keys(BUILT_IN_PROVIDERS), ...customProviders.keys()])];
  }

  /** @param providerName - Defaults to {@link resolveSecretProviderName}. */
  static async create(providerName: string = resolveSecretProviderName()): Promise<SecretProvider> {
    logger.info('Creating secret provider: %s', providerName);
    const creator = customProviders.get(providerName) ?? BUILT_IN_PROVIDERS[providerName];
    if (!creator) {
      throw new Error(
        `Unsupported secret provider: "${providerName}". Supported: ${SecretProviderFactory.availableProviders().join(', ')}`,
      );
    }
    return creator();
  }
}
