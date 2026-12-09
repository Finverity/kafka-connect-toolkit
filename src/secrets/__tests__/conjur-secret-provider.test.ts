import { afterEach, beforeEach, describe, expect, it } from 'vitest';
import { ConjurSecretProvider } from '../providers/conjur-secret-provider.js';
import { logger } from '../../logger/logger.js';
import { createFakeHttpClient, withEnv } from './helpers.js';

logger.level = 'silent';

const CONJUR_ENV = {
  CONJUR_URL: 'https://conjur.example.com',
  CONJUR_ACCOUNT: 'acme',
  CONJUR_LOGIN: 'host/myapp',
  CONJUR_API_KEY: 'api-key',
  CONJUR_SSL_VERIFY: undefined,
};

describe('ConjurSecretProvider', () => {
  let restore: () => void = () => undefined;
  beforeEach(() => {
    restore = withEnv(CONJUR_ENV);
  });
  afterEach(() => restore());

  it('refuses an incomplete configuration', () => {
    restore();
    restore = withEnv({ ...CONJUR_ENV, CONJUR_API_KEY: undefined });

    expect(() => new ConjurSecretProvider()).toThrow('Conjur configuration incomplete');
  });

  it('verifies TLS unless CONJUR_SSL_VERIFY=false', () => {
    expect(new ConjurSecretProvider().config.sslVerify).toBe(true);
    restore();
    restore = withEnv({ ...CONJUR_ENV, CONJUR_SSL_VERIFY: 'false' });
    expect(new ConjurSecretProvider().config.sslVerify).toBe(false);
  });

  it('authenticates, then reads and parses a JSON variable with the base64 token', async () => {
    const http = createFakeHttpClient();
    http.post.mockResolvedValue({ data: 'raw-token' });
    http.get.mockResolvedValue({ data: '{"HOST":"db"}' });

    const actual = await new ConjurSecretProvider(http.client).getSecret('myapp/db/orders');

    expect(actual).toEqual({ HOST: 'db' });
    expect(http.post).toHaveBeenCalledWith('/authn/acme/host%2Fmyapp/authenticate', 'api-key', {
      headers: { 'Content-Type': 'text/plain' },
    });
    const expectedToken = Buffer.from('raw-token').toString('base64');
    expect(http.get).toHaveBeenCalledWith('/secrets/acme/variable/myapp%2Fdb%2Forders', {
      headers: { Authorization: `Token token="${expectedToken}"` },
    });
  });

  it('reuses the token for a second read', async () => {
    const http = createFakeHttpClient();
    http.post.mockResolvedValue({ data: { protected: 'x' } });
    http.get.mockResolvedValue({ data: 'plain' });
    const provider = new ConjurSecretProvider(http.client);

    await provider.getSecret('a');
    const actual = await provider.getSecret('b');

    expect(actual).toBe('plain');
    expect(http.post).toHaveBeenCalledTimes(1);
  });

  it('wraps an authentication failure', async () => {
    const http = createFakeHttpClient();
    http.post.mockRejectedValue(new Error('401'));

    await expect(new ConjurSecretProvider(http.client).getSecret('a')).rejects.toThrow(
      'Conjur authentication failed: 401',
    );
  });

  it('rethrows a read failure', async () => {
    const http = createFakeHttpClient();
    http.post.mockResolvedValue({ data: 'token' });
    http.get.mockRejectedValue(new Error('404'));

    await expect(new ConjurSecretProvider(http.client).getSecret('a')).rejects.toThrow('404');
  });
});
