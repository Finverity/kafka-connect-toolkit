import { afterEach, describe, expect, it } from 'vitest';
import { VaultSecretProvider } from '../providers/vault-secret-provider.js';
import { logger } from '../../logger/logger.js';
import { createFakeHttpClient, withEnv } from './helpers.js';

logger.level = 'silent';

const VAULT_ENV = {
  VAULT_ADDR: 'https://vault.example.com',
  VAULT_NAMESPACE: undefined,
  VAULT_KV_VERSION: undefined,
  VAULT_TOKEN: 'static-token',
  VAULT_ROLE_ID: undefined,
  VAULT_SECRET_ID: undefined,
};

describe('VaultSecretProvider', () => {
  let restore: () => void = () => undefined;
  afterEach(() => restore());

  it('requires VAULT_ADDR', () => {
    restore = withEnv({ ...VAULT_ENV, VAULT_ADDR: undefined });

    expect(() => new VaultSecretProvider()).toThrow('Vault configuration incomplete. Required: VAULT_ADDR');
  });

  it('builds its own client with the namespace header', () => {
    restore = withEnv({ ...VAULT_ENV, VAULT_NAMESPACE: 'team-a' });

    expect(new VaultSecretProvider().config.namespace).toBe('team-a');
  });

  it('reads KV v2 with the static token', async () => {
    restore = withEnv(VAULT_ENV);
    const http = createFakeHttpClient();
    http.get.mockResolvedValue({ data: { data: { data: { HOST: 'db' }, metadata: {} } } });

    const actual = await new VaultSecretProvider(http.client).getSecret('myapp/db/orders');

    expect(actual).toEqual({ HOST: 'db' });
    expect(http.get).toHaveBeenCalledWith('/v1/secret/data/myapp/db/orders', {
      headers: { 'X-Vault-Token': 'static-token' },
    });
    expect(http.post).not.toHaveBeenCalled();
  });

  it('reads KV v1 when VAULT_KV_VERSION=v1', async () => {
    restore = withEnv({ ...VAULT_ENV, VAULT_KV_VERSION: 'v1' });
    const http = createFakeHttpClient();
    http.get.mockResolvedValue({ data: { data: { HOST: 'db' } } });

    const actual = await new VaultSecretProvider(http.client).getSecret('myapp/db/orders');

    expect(actual).toEqual({ HOST: 'db' });
    expect(http.get.mock.calls[0][0]).toBe('/v1/secret/myapp/db/orders');
  });

  it('logs in with AppRole once and reuses the token', async () => {
    restore = withEnv({ ...VAULT_ENV, VAULT_TOKEN: undefined, VAULT_ROLE_ID: 'role', VAULT_SECRET_ID: 'secret' });
    const http = createFakeHttpClient();
    http.post.mockResolvedValue({ data: { auth: { client_token: 'approle-token' } } });
    http.get.mockResolvedValue({ data: { data: { data: {} } } });
    const provider = new VaultSecretProvider(http.client);

    await provider.getSecret('a');
    await provider.getSecret('b');

    expect(http.post).toHaveBeenCalledTimes(1);
    expect(http.post).toHaveBeenCalledWith('/v1/auth/approle/login', { role_id: 'role', secret_id: 'secret' });
    expect(http.get.mock.calls[1][1]).toEqual({ headers: { 'X-Vault-Token': 'approle-token' } });
  });

  it('wraps an AppRole failure', async () => {
    restore = withEnv({ ...VAULT_ENV, VAULT_TOKEN: undefined, VAULT_ROLE_ID: 'role' });
    const http = createFakeHttpClient();
    http.post.mockRejectedValue(new Error('permission denied'));

    await expect(new VaultSecretProvider(http.client).getSecret('a')).rejects.toThrow(
      'Vault AppRole authentication failed: permission denied',
    );
  });

  it('rethrows a read failure', async () => {
    restore = withEnv(VAULT_ENV);
    const http = createFakeHttpClient();
    http.get.mockRejectedValue(new Error('403'));

    await expect(new VaultSecretProvider(http.client).getSecret('a')).rejects.toThrow('403');
  });
});
