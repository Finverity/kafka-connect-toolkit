import { afterEach, describe, expect, it } from 'vitest';
import { EnvSecretProvider } from '../providers/env-secret-provider.js';
import { logger } from '../../logger/logger.js';
import { withEnv } from './helpers.js';

logger.level = 'silent';

describe('EnvSecretProvider', () => {
  let restore: () => void = () => undefined;
  afterEach(() => restore());

  it('parses a JSON variable', async () => {
    restore = withEnv({ MY_SECRET: '{"HOST":"db","PORT":"5432"}' });

    const actual = await new EnvSecretProvider().getSecret('MY_SECRET');

    expect(actual).toEqual({ HOST: 'db', PORT: '5432' });
  });

  it('returns a non-JSON variable as the raw string', async () => {
    restore = withEnv({ MY_SECRET: 'plain-password' });

    expect(await new EnvSecretProvider().getSecret('MY_SECRET')).toBe('plain-password');
  });

  it('returns an empty object for an unset variable', async () => {
    restore = withEnv({ MY_SECRET: undefined });

    expect(await new EnvSecretProvider().getSecret('MY_SECRET')).toEqual({});
  });
});
