import { afterEach, describe, expect, it, vi } from 'vitest';
import { AwsSecretProvider, type AwsSecretsClientFactory } from '../providers/aws-secret-provider.js';
import { logger } from '../../logger/logger.js';
import { withEnv } from './helpers.js';

logger.level = 'silent';

const fakeFactory = (
  secretString: string | undefined,
): { factory: AwsSecretsClientFactory; getSecretString: ReturnType<typeof vi.fn> } => {
  const getSecretString = vi.fn().mockResolvedValue(secretString);
  return { factory: vi.fn().mockResolvedValue({ getSecretString }), getSecretString };
};

describe('AwsSecretProvider', () => {
  let restore: () => void = () => undefined;
  afterEach(() => restore());

  it('parses the SecretString of the requested secret', async () => {
    const { factory, getSecretString } = fakeFactory('{"USER_NAME":"replicator"}');

    const actual = await new AwsSecretProvider(factory).getSecret('myapp/db/orders');

    expect(actual).toEqual({ USER_NAME: 'replicator' });
    expect(getSecretString).toHaveBeenCalledWith('myapp/db/orders');
  });

  it('passes AWS_REGION to the client when set', async () => {
    restore = withEnv({ AWS_REGION: 'us-east-2' });
    const { factory } = fakeFactory('{}');

    await new AwsSecretProvider(factory).getSecret('a');

    expect(factory).toHaveBeenCalledWith('us-east-2');
  });

  it('leaves the region to the SDK when AWS_REGION is unset', async () => {
    restore = withEnv({ AWS_REGION: undefined });
    const { factory } = fakeFactory('{}');

    await new AwsSecretProvider(factory).getSecret('a');

    expect(factory).toHaveBeenCalledWith(undefined);
  });

  it('creates the client once for several secrets', async () => {
    const { factory } = fakeFactory('{}');
    const provider = new AwsSecretProvider(factory);

    await provider.getSecret('a');
    await provider.getSecret('b');

    expect(factory).toHaveBeenCalledTimes(1);
  });

  it('rejects a secret without SecretString', async () => {
    const { factory } = fakeFactory(undefined);

    await expect(new AwsSecretProvider(factory).getSecret('binary')).rejects.toThrow(
      'No SecretString in response for "binary"',
    );
  });

  it('loads the real SDK by default (installed as a dev dependency)', async () => {
    restore = withEnv({ AWS_REGION: 'eu-west-1' });
    const sdk = await import('@aws-sdk/client-secrets-manager');
    const send = vi.spyOn(sdk.SecretsManagerClient.prototype, 'send').mockImplementation(async () => ({
      SecretString: '{"ok":true}',
    }));

    const actual = await new AwsSecretProvider().getSecret('myapp/kafka');

    expect(actual).toEqual({ ok: true });
    expect(send).toHaveBeenCalledTimes(1);
  });
});
