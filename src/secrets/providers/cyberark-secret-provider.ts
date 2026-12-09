import fs from 'node:fs';
import https from 'node:https';
import axios, { type AxiosInstance } from 'axios';
import { logger } from '../../logger/logger.js';
import { errorMessageOf, type SecretProvider, type SecretValue } from '../secret-provider.js';

const REQUEST_TIMEOUT_MS = 10_000;
const ACCOUNTS_PATH = '/AIMWebService/api/Accounts';

export interface CyberarkConfig {
  url: string;
  appId: string;
  safe: string;
  certPath?: string;
  keyPath?: string;
}

/** Reads `CYBERARK_BASE_URL`, `CYBERARK_APP_ID`, `CYBERARK_SAFE`, `CYBERARK_CERT_PATH` and `CYBERARK_KEY_PATH`. */
export const loadCyberarkConfig = (): CyberarkConfig => {
  const url = process.env.CYBERARK_BASE_URL;
  const appId = process.env.CYBERARK_APP_ID;
  const safe = process.env.CYBERARK_SAFE;
  if (!url || !appId || !safe) {
    throw new Error(
      'CyberArk CCP configuration incomplete. Required: CYBERARK_BASE_URL, CYBERARK_APP_ID, CYBERARK_SAFE',
    );
  }
  return { url, appId, safe, certPath: process.env.CYBERARK_CERT_PATH, keyPath: process.env.CYBERARK_KEY_PATH };
};

/** Client certificate authentication when both paths are set; IP allow-listing otherwise. */
const createHttpsAgent = (config: CyberarkConfig): https.Agent => {
  if (!config.certPath || !config.keyPath) {
    return new https.Agent();
  }
  return new https.Agent({
    cert: fs.readFileSync(config.certPath),
    key: fs.readFileSync(config.keyPath),
    rejectUnauthorized: true,
  });
};

/**
 * CyberArk Central Credential Provider (AIM Web Service):
 * `GET /AIMWebService/api/Accounts?AppID=&Safe=&Object=<name>`.
 * When `Content` holds JSON it is parsed and returned; otherwise the whole CCP response
 * (`{ Content, UserName, Address, ... }`) is returned.
 */
export class CyberarkSecretProvider implements SecretProvider {
  readonly config: CyberarkConfig;
  private readonly httpClient: AxiosInstance;

  constructor(httpClient?: AxiosInstance) {
    this.config = loadCyberarkConfig();
    this.httpClient =
      httpClient ??
      axios.create({
        baseURL: this.config.url,
        timeout: REQUEST_TIMEOUT_MS,
        httpsAgent: createHttpsAgent(this.config),
      });
  }

  /** @param secretName - The object name in the safe. */
  async getSecret(secretName: string): Promise<SecretValue> {
    try {
      const response = await this.httpClient.get<Record<string, unknown>>(ACCOUNTS_PATH, {
        params: { AppID: this.config.appId, Safe: this.config.safe, Object: secretName },
      });
      const data = response.data;
      if (data.Content && typeof data.Content === 'string') {
        try {
          return JSON.parse(data.Content) as SecretValue;
        } catch {
          return data;
        }
      }
      return data;
    } catch (error) {
      logger.error(`Failed to retrieve secret "${secretName}" from CyberArk CCP: %s`, errorMessageOf(error));
      throw error;
    }
  }
}
