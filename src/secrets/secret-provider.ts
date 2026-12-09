/**
 * A secret as returned by a provider: the parsed JSON object when the stored value is JSON,
 * otherwise the raw string (the env and Kubernetes providers return non-JSON values as-is,
 * Conjur returns a non-JSON variable as-is, CyberArk returns the full CCP response).
 */
export type SecretValue = Record<string, unknown> | string;

/** Source of secrets (database and Kafka credentials). */
export interface SecretProvider {
  /**
   * @param name - Provider-specific secret name, e.g. `myapp/db/orders`.
   */
  getSecret(name: string): Promise<SecretValue>;
}

/** Creates a provider. May be async (providers that load an optional SDK). */
export type SecretProviderCreator = () => SecretProvider | Promise<SecretProvider>;

export const errorMessageOf = (error: unknown): string => (error instanceof Error ? error.message : String(error));
