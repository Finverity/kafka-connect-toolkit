import { mkdirSync, mkdtempSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join, resolve } from 'node:path';
import { afterEach, beforeEach, describe, expect, it } from 'vitest';
import { DEFAULT_SECRETS_PATH, KubernetesSecretProvider } from '../providers/kubernetes-secret-provider.js';
import { logger } from '../../logger/logger.js';
import { withEnv } from './helpers.js';

logger.level = 'silent';

describe('KubernetesSecretProvider', () => {
  let secretsDir: string;
  let restore: () => void = () => undefined;

  beforeEach(() => {
    secretsDir = mkdtempSync(join(tmpdir(), 'kct-k8s-'));
    mkdirSync(join(secretsDir, 'myapp', 'db'), { recursive: true });
    writeFileSync(join(secretsDir, 'myapp', 'db', 'orders'), '{"HOST":"db"}\n');
    writeFileSync(join(secretsDir, 'plain'), '  token-value \n');
    restore = withEnv({ K8S_SECRETS_PATH: secretsDir, K8S_SECRET_ALIASES: undefined });
  });
  afterEach(() => restore());

  it('defaults to /etc/secrets', () => {
    restore();
    restore = withEnv({ K8S_SECRETS_PATH: undefined, K8S_SECRET_ALIASES: undefined });

    expect(new KubernetesSecretProvider().basePath).toBe(resolve(DEFAULT_SECRETS_PATH));
  });

  it('parses a JSON file under the secrets path', async () => {
    expect(await new KubernetesSecretProvider().getSecret('myapp/db/orders')).toEqual({ HOST: 'db' });
  });

  it('returns non-JSON content trimmed', async () => {
    expect(await new KubernetesSecretProvider().getSecret('plain')).toBe('token-value');
  });

  it('follows K8S_SECRET_ALIASES', async () => {
    restore();
    restore = withEnv({ K8S_SECRETS_PATH: secretsDir, K8S_SECRET_ALIASES: '{"db/orders":"myapp/db/orders"}' });

    expect(await new KubernetesSecretProvider().getSecret('db/orders')).toEqual({ HOST: 'db' });
  });

  it.each(['not json', '["array"]'])('ignores invalid aliases %s', (aliases) => {
    restore();
    restore = withEnv({ K8S_SECRETS_PATH: secretsDir, K8S_SECRET_ALIASES: aliases });

    expect(new KubernetesSecretProvider().aliases).toEqual({});
  });

  it('reports a missing file', async () => {
    await expect(new KubernetesSecretProvider().getSecret('missing')).rejects.toThrow('Secret file not found');
  });

  it.each(['../outside', '../../etc/passwd', '.'])('refuses %s, which leaves the secrets directory', async (name) => {
    await expect(new KubernetesSecretProvider().getSecret(name)).rejects.toThrow('Invalid secret name');
  });

  it('rethrows a read failure (a directory instead of a file)', async () => {
    await expect(new KubernetesSecretProvider().getSecret('myapp')).rejects.toThrow();
  });
});
