import { logger } from '../../logger/logger.js';
import { errorMessageOf, type SecretProvider, type SecretValue } from '../secret-provider.js';

const AWS_SDK_PACKAGE = '@aws-sdk/client-secrets-manager';
export const AWS_SDK_MISSING_MESSAGE = `Install ${AWS_SDK_PACKAGE} to use SECRET_PROVIDER=aws (it is an optional peer dependency)`;

/** The part of the AWS Secrets Manager client this provider uses. */
export interface AwsSecretsClient {
  getSecretString(secretId: string): Promise<string | undefined>;
}

export type AwsSecretsClientFactory = (region: string | undefined) => Promise<AwsSecretsClient>;

/** Loads `@aws-sdk/client-secrets-manager` on first use, so it is only needed when this provider is. */
const defaultClientFactory: AwsSecretsClientFactory = async (region) => {
  let sdk: typeof import('@aws-sdk/client-secrets-manager');
  try {
    sdk = await import(AWS_SDK_PACKAGE);
  } catch {
    throw new Error(AWS_SDK_MISSING_MESSAGE);
  }
  const client = new sdk.SecretsManagerClient(region ? { region } : {});
  return {
    getSecretString: async (secretId) => {
      const response = await client.send(new sdk.GetSecretValueCommand({ SecretId: secretId }));
      return response.SecretString;
    },
  };
};

/**
 * AWS Secrets Manager. Each secret is a JSON string. The region is `AWS_REGION` when set,
 * otherwise the SDK's own resolution (`AWS_DEFAULT_REGION`, shared config, instance metadata).
 */
export class AwsSecretProvider implements SecretProvider {
  private clientPromise?: Promise<AwsSecretsClient>;

  constructor(private readonly clientFactory: AwsSecretsClientFactory = defaultClientFactory) {}

  async getSecret(secretName: string): Promise<SecretValue> {
    try {
      this.clientPromise ??= this.clientFactory(process.env.AWS_REGION || undefined);
      const client = await this.clientPromise;
      const secretString = await client.getSecretString(secretName);
      if (!secretString) {
        throw new Error(`No SecretString in response for "${secretName}"`);
      }
      return JSON.parse(secretString) as SecretValue;
    } catch (error) {
      logger.error(`Failed to retrieve secret "${secretName}" from AWS: %s`, errorMessageOf(error));
      throw error;
    }
  }
}
