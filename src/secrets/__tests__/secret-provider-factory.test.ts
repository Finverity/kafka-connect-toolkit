import { afterEach, describe, expect, it } from 'vitest';
import { SecretProviderFactory, resolveSecretProviderName } from '../secret-provider-factory.js';
import { AwsSecretProvider } from '../providers/aws-secret-provider.js';
import { ConjurSecretProvider } from '../providers/conjur-secret-provider.js';
import { CyberarkSecretProvider } from '../providers/cyberark-secret-provider.js';
import { EnvSecretProvider } from '../providers/env-secret-provider.js';
import { KubernetesSecretProvider } from '../providers/kubernetes-secret-provider.js';
import { VaultSecretProvider } from '../providers/vault-secret-provider.js';
import type { SecretProvider } from '../secret-provider.js';
import { logger } from '../../logger/logger.js';
import { withEnv } from './helpers.js';

logger.level = 'silent';

describe('SecretProviderFactory', () => {
  let restore: () => void = () => undefined;
  afterEach(() => {
    restore();
    SecretProviderFactory.unregister('custom');
    SecretProviderFactory.unregister('env');
  });

  it.each([
    [{ NODE_ENV: undefined, SECRET_PROVIDER: undefined }, 'env'],
    [{ NODE_ENV: 'local', SECRET_PROVIDER: undefined }, 'env'],
    [{ NODE_ENV: 'production', SECRET_PROVIDER: undefined }, 'aws'],
    [{ NODE_ENV: 'production', SECRET_PROVIDER: 'vault' }, 'vault'],
  ])('resolves %o to %s', (env, expected) => {
    restore = withEnv(env);

    expect(resolveSecretProviderName()).toBe(expected);
  });

  it('creates every built-in provider', async () => {
    restore = withEnv({
      CONJUR_URL: 'https://c',
      CONJUR_ACCOUNT: 'a',
      CONJUR_LOGIN: 'l',
      CONJUR_API_KEY: 'k',
      CYBERARK_BASE_URL: 'https://ccp',
      CYBERARK_APP_ID: 'app',
      CYBERARK_SAFE: 'safe',
      CYBERARK_CERT_PATH: undefined,
      CYBERARK_KEY_PATH: undefined,
      VAULT_ADDR: 'https://v',
    });

    expect(await SecretProviderFactory.create('aws')).toBeInstanceOf(AwsSecretProvider);
    expect(await SecretProviderFactory.create('conjur')).toBeInstanceOf(ConjurSecretProvider);
    expect(await SecretProviderFactory.create('cyberark')).toBeInstanceOf(CyberarkSecretProvider);
    expect(await SecretProviderFactory.create('vault')).toBeInstanceOf(VaultSecretProvider);
    expect(await SecretProviderFactory.create('kubernetes')).toBeInstanceOf(KubernetesSecretProvider);
    expect(await SecretProviderFactory.create('env')).toBeInstanceOf(EnvSecretProvider);
  });

  it('uses the resolved name by default', async () => {
    restore = withEnv({ NODE_ENV: 'local', SECRET_PROVIDER: undefined });

    expect(await SecretProviderFactory.create()).toBeInstanceOf(EnvSecretProvider);
  });

  it('refuses an unknown provider and lists the supported ones', async () => {
    await expect(SecretProviderFactory.create('gcp')).rejects.toThrow(
      'Unsupported secret provider: "gcp". Supported: aws, conjur, cyberark, vault, kubernetes, env',
    );
  });

  it('creates a registered custom provider', async () => {
    const custom: SecretProvider = { getSecret: async () => ({ ok: true }) };
    SecretProviderFactory.register('custom', () => custom);

    expect(await SecretProviderFactory.create('custom')).toBe(custom);
    expect(SecretProviderFactory.availableProviders()).toContain('custom');
  });

  it('lets a custom provider replace a built-in one', async () => {
    const custom: SecretProvider = { getSecret: async () => 'x' };
    SecretProviderFactory.register('env', () => custom);

    expect(await SecretProviderFactory.create('env')).toBe(custom);
  });
});
