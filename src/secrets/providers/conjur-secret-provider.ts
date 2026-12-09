import https from 'node:https';
import axios, { type AxiosInstance } from 'axios';
import { logger } from '../../logger/logger.js';
import { errorMessageOf, type SecretProvider, type SecretValue } from '../secret-provider.js';

const REQUEST_TIMEOUT_MS = 10_000;
/** Conjur access tokens live 8 minutes; refresh after 7. */
const TOKEN_TTL_MS = 7 * 60 * 1000;

export interface ConjurConfig {
  url: string;
  account: string;
  login: string;
  apiKey: string;
  sslVerify: boolean;
}

/** Reads `CONJUR_URL`, `CONJUR_ACCOUNT`, `CONJUR_LOGIN`, `CONJUR_API_KEY` and `CONJUR_SSL_VERIFY`. */
export const loadConjurConfig = (): ConjurConfig => {
  const url = process.env.CONJUR_URL;
  const account = process.env.CONJUR_ACCOUNT;
  const login = process.env.CONJUR_LOGIN;
  const apiKey = process.env.CONJUR_API_KEY;
  if (!url || !account || !login || !apiKey) {
    throw new Error(
      'Conjur configuration incomplete. Required: CONJUR_URL, CONJUR_ACCOUNT, CONJUR_LOGIN, CONJUR_API_KEY',
    );
  }
  return { url, account, login, apiKey, sslVerify: process.env.CONJUR_SSL_VERIFY !== 'false' };
};

/**
 * CyberArk Conjur (API-key authentication). A variable holding JSON is parsed; any other
 * value is returned as the raw string.
 */
export class ConjurSecretProvider implements SecretProvider {
  readonly config: ConjurConfig;
  private readonly httpClient: AxiosInstance;
  private token: string | null = null;
  private tokenExpiresAt = 0;

  constructor(httpClient?: AxiosInstance) {
    this.config = loadConjurConfig();
    const httpsAgent = this.config.sslVerify ? undefined : new https.Agent({ rejectUnauthorized: false });
    this.httpClient =
      httpClient ??
      axios.create({ baseURL: this.config.url, timeout: REQUEST_TIMEOUT_MS, ...(httpsAgent ? { httpsAgent } : {}) });
  }

  /** @param secretName - The Conjur variable id, e.g. `myapp/db/orders`. */
  async getSecret(secretName: string): Promise<SecretValue> {
    await this.ensureAuthenticated();
    const url = `/secrets/${this.config.account}/variable/${encodeURIComponent(secretName)}`;
    try {
      const response = await this.httpClient.get<unknown>(url, {
        headers: { Authorization: `Token token="${this.token}"` },
      });
      const value = response.data;
      if (typeof value === 'string') {
        try {
          return JSON.parse(value) as SecretValue;
        } catch {
          return value;
        }
      }
      return value as SecretValue;
    } catch (error) {
      logger.error(`Failed to retrieve secret "${secretName}" from Conjur: %s`, errorMessageOf(error));
      throw error;
    }
  }

  async ensureAuthenticated(): Promise<void> {
    if (this.token && Date.now() < this.tokenExpiresAt) {
      return;
    }
    await this.authenticate();
  }

  async authenticate(): Promise<void> {
    const url = `/authn/${this.config.account}/${encodeURIComponent(this.config.login)}/authenticate`;
    try {
      const response = await this.httpClient.post<unknown>(url, this.config.apiKey, {
        headers: { 'Content-Type': 'text/plain' },
      });
      const rawToken = typeof response.data === 'string' ? response.data : JSON.stringify(response.data);
      this.token = Buffer.from(rawToken).toString('base64');
      this.tokenExpiresAt = Date.now() + TOKEN_TTL_MS;
      logger.info('Successfully authenticated with Conjur');
    } catch (error) {
      logger.error('Conjur authentication failed: %s', errorMessageOf(error));
      throw new Error(`Conjur authentication failed: ${errorMessageOf(error)}`);
    }
  }
}
