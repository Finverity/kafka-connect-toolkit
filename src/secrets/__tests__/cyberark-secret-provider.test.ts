import { mkdtempSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { afterEach, beforeEach, describe, expect, it } from 'vitest';
import { CyberarkSecretProvider } from '../providers/cyberark-secret-provider.js';
import { logger } from '../../logger/logger.js';
import { createFakeHttpClient, withEnv } from './helpers.js';

logger.level = 'silent';

const CYBERARK_ENV = {
  CYBERARK_BASE_URL: 'https://ccp.example.com',
  CYBERARK_APP_ID: 'myapp',
  CYBERARK_SAFE: 'db-safe',
  CYBERARK_CERT_PATH: undefined,
  CYBERARK_KEY_PATH: undefined,
};

describe('CyberarkSecretProvider', () => {
  let restore: () => void = () => undefined;
  beforeEach(() => {
    restore = withEnv(CYBERARK_ENV);
  });
  afterEach(() => restore());

  it('refuses an incomplete configuration', () => {
    restore();
    restore = withEnv({ ...CYBERARK_ENV, CYBERARK_SAFE: undefined });

    expect(() => new CyberarkSecretProvider()).toThrow('CyberArk CCP configuration incomplete');
  });

  it('builds its own client, with a client certificate when both paths are set', () => {
    const dir = mkdtempSync(join(tmpdir(), 'kct-ccp-'));
    writeFileSync(join(dir, 'cert.pem'), 'cert');
    writeFileSync(join(dir, 'key.pem'), 'key');
    restore();
    restore = withEnv({
      ...CYBERARK_ENV,
      CYBERARK_CERT_PATH: join(dir, 'cert.pem'),
      CYBERARK_KEY_PATH: join(dir, 'key.pem'),
    });

    const provider = new CyberarkSecretProvider();

    expect(provider.config.certPath).toBe(join(dir, 'cert.pem'));
  });

  it('queries the Accounts API and parses JSON Content', async () => {
    const http = createFakeHttpClient();
    http.get.mockResolvedValue({ data: { Content: '{"PASSWORD":"s3cret"}', UserName: 'u' } });

    const actual = await new CyberarkSecretProvider(http.client).getSecret('orders-db');

    expect(actual).toEqual({ PASSWORD: 's3cret' });
    expect(http.get).toHaveBeenCalledWith('/AIMWebService/api/Accounts', {
      params: { AppID: 'myapp', Safe: 'db-safe', Object: 'orders-db' },
    });
  });

  it('returns the whole response when Content is a plain string', async () => {
    const http = createFakeHttpClient();
    const response = { Content: 'plain-password', UserName: 'replicator' };
    http.get.mockResolvedValue({ data: response });

    expect(await new CyberarkSecretProvider(http.client).getSecret('x')).toEqual(response);
  });

  it('returns the whole response when there is no Content', async () => {
    const http = createFakeHttpClient();
    http.get.mockResolvedValue({ data: { UserName: 'replicator' } });

    expect(await new CyberarkSecretProvider(http.client).getSecret('x')).toEqual({ UserName: 'replicator' });
  });

  it('rethrows a request failure', async () => {
    const http = createFakeHttpClient();
    http.get.mockRejectedValue(new Error('403'));

    await expect(new CyberarkSecretProvider(http.client).getSecret('x')).rejects.toThrow('403');
  });
});
