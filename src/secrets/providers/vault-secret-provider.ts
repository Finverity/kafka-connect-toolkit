import axios, { type AxiosInstance } from 'axios';
import { logger } from '../../logger/logger.js';
import { errorMessageOf, type SecretProvider, type SecretValue } from '../secret-provider.js';

const REQUEST_TIMEOUT_MS = 10_000;
/** AppRole tokens are re-requested every 45 minutes (Vault tokens usually live an hour). */
const APPROLE_TOKEN_TTL_MS = 45 * 60 * 1000;

export type VaultKvVersion = 'v1' | 'v2';

export interface VaultConfig {
  address: string;
  namespace?: string;
  kvVersion: VaultKvVersion;
  authMethod: 'approle' | 'token';
  token?: string;
  roleId?: string;
  secretId?: string;
}

/**
 * Reads `VAULT_ADDR`, `VAULT_NAMESPACE`, `VAULT_KV_VERSION` (`v1` | `v2`, default `v2`),
 * `VAULT_TOKEN`, `VAULT_ROLE_ID` and `VAULT_SECRET_ID`. AppRole is used when `VAULT_ROLE_ID` is set.
 */
export const loadVaultConfig = (): VaultConfig => {
  const address = process.env.VAULT_ADDR;
  if (!address) {
    throw new Error('Vault configuration incomplete. Required: VAULT_ADDR');
  }
  return {
    address,
    namespace: process.env.VAULT_NAMESPACE,
    kvVersion: process.env.VAULT_KV_VERSION === 'v1' ? 'v1' : 'v2',
    authMethod: process.env.VAULT_ROLE_ID ? 'approle' : 'token',
    token: process.env.VAULT_TOKEN,
    roleId: process.env.VAULT_ROLE_ID,
    secretId: process.env.VAULT_SECRET_ID,
  };
};

interface VaultReadResponse {
  data: Record<string, unknown> & { data?: Record<string, unknown> };
}

interface VaultLoginResponse {
  auth: { client_token: string };
}

/** HashiCorp Vault, KV v1 or v2 mounted at `secret/`, token or AppRole authentication. */
export class VaultSecretProvider implements SecretProvider {
  readonly config: VaultConfig;
  private readonly httpClient: AxiosInstance;
  private token: string | null = null;
  private tokenExpiresAt = 0;

  constructor(httpClient?: AxiosInstance) {
    this.config = loadVaultConfig();
    const headers: Record<string, string> = {};
    if (this.config.namespace) {
      headers['X-Vault-Namespace'] = this.config.namespace;
    }
    this.httpClient =
      httpClient ?? axios.create({ baseURL: this.config.address, timeout: REQUEST_TIMEOUT_MS, headers });
    if (this.config.authMethod === 'token' && this.config.token) {
      this.token = this.config.token;
      this.tokenExpiresAt = Number.MAX_SAFE_INTEGER;
    }
  }

  /** @param secretName - Path under the KV mount, e.g. `myapp/db/orders`. */
  async getSecret(secretName: string): Promise<SecretValue> {
    await this.ensureAuthenticated();
    const isV2 = this.config.kvVersion === 'v2';
    const path = isV2 ? `/v1/secret/data/${secretName}` : `/v1/secret/${secretName}`;
    try {
      const response = await this.httpClient.get<VaultReadResponse>(path, {
        headers: { 'X-Vault-Token': this.token },
      });
      // KV v2 wraps the secret in data.data; v1 returns it in data.
      return (isV2 ? response.data.data.data : response.data.data) as SecretValue;
    } catch (error) {
      logger.error(`Failed to retrieve secret "${secretName}" from Vault: %s`, errorMessageOf(error));
      throw error;
    }
  }

  async ensureAuthenticated(): Promise<void> {
    if (this.token && Date.now() < this.tokenExpiresAt) {
      return;
    }
    await this.authenticateAppRole();
  }

  async authenticateAppRole(): Promise<void> {
    try {
      const response = await this.httpClient.post<VaultLoginResponse>('/v1/auth/approle/login', {
        role_id: this.config.roleId,
        secret_id: this.config.secretId,
      });
      this.token = response.data.auth.client_token;
      this.tokenExpiresAt = Date.now() + APPROLE_TOKEN_TTL_MS;
      logger.info('Successfully authenticated with Vault via AppRole');
    } catch (error) {
      logger.error('Vault AppRole authentication failed: %s', errorMessageOf(error));
      throw new Error(`Vault AppRole authentication failed: ${errorMessageOf(error)}`);
    }
  }
}
