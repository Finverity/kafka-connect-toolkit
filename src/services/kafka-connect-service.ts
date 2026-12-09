import axios, { type AxiosInstance } from 'axios';
import { CONNECTOR_STATE } from '../config/constants.js';
import { logger } from '../logger/logger.js';
import type { ConnectorDefinition, ConnectorDetails, ConnectorProperties, ConnectorStatus } from '../types.js';

const HTTP_STATUS_OK = 200;
const HTTP_STATUS_NO_CONTENT = 204;
const HTTP_STATUS_NOT_FOUND = 404;
const REQUEST_TIMEOUT_MS = 30_000;
const STATUS_POLL_THROTTLE_MS = 300;

const sleep = (ms: number): Promise<void> => new Promise((resolve) => setTimeout(resolve, ms));

const httpStatusOf = (error: unknown): number | undefined =>
  axios.isAxiosError(error) ? error.response?.status : undefined;

const responseBodyOf = (error: unknown): unknown => (axios.isAxiosError(error) ? error.response?.data : undefined);

const messageOf = (error: unknown): string => (error instanceof Error ? error.message : String(error));

const encode = (connectorName: string): string => encodeURIComponent(connectorName);

export interface KafkaConnectServiceOptions {
  /** Kafka Connect REST API base URL, e.g. `http://localhost:8083`. */
  kafkaConnectUrl: string;
  /** Switch the shared logger to `debug`. */
  debug?: boolean;
  /** Use a pre-configured HTTP client (tests, custom TLS or auth headers). */
  httpClient?: AxiosInstance;
}

export interface WaitForConnectorsResult {
  reached: string[];
  notReached: Array<{ name: string; state: string }>;
}

/** Thin client of the Kafka Connect REST API. Generic: it manages any connector type. */
export class KafkaConnectService {
  readonly kafkaConnectUrl: string;
  readonly logger = logger;
  httpClient: AxiosInstance;

  constructor({ kafkaConnectUrl, debug = false, httpClient }: KafkaConnectServiceOptions) {
    this.kafkaConnectUrl = kafkaConnectUrl;
    if (debug) {
      this.logger.level = 'debug';
    }
    this.httpClient =
      httpClient ??
      axios.create({
        baseURL: this.kafkaConnectUrl,
        timeout: REQUEST_TIMEOUT_MS,
        headers: { 'Content-Type': 'application/json' },
      });
  }

  async getExistingConnectors(): Promise<string[]> {
    try {
      this.logger.debug('Getting list of existing connectors');
      const response = await this.httpClient.get<string[]>('/connectors');
      return response.data || [];
    } catch (error) {
      this.logger.error('Failed to get existing connectors: %s', messageOf(error));
      throw error;
    }
  }

  /** @returns The status, or `null` when the connector does not exist. */
  async getConnectorStatus(connectorName: string): Promise<ConnectorStatus | null> {
    try {
      this.logger.debug('Getting status for connector: %s', connectorName);
      const response = await this.httpClient.get<ConnectorStatus>(`/connectors/${encode(connectorName)}/status`);
      return response.data;
    } catch (error) {
      if (httpStatusOf(error) === HTTP_STATUS_NOT_FOUND) {
        this.logger.debug('Connector %s not found', connectorName);
        return null;
      }
      this.logger.error('Failed to get connector status for %s: %s', connectorName, messageOf(error));
      throw error;
    }
  }

  /** @returns The configuration, or `null` when the connector does not exist. */
  async getConnectorConfig(connectorName: string): Promise<ConnectorProperties | null> {
    try {
      this.logger.debug('Getting configuration for connector: %s', connectorName);
      const response = await this.httpClient.get<ConnectorProperties>(`/connectors/${encode(connectorName)}/config`);
      return response.data;
    } catch (error) {
      if (httpStatusOf(error) === HTTP_STATUS_NOT_FOUND) {
        this.logger.debug('Connector %s not found', connectorName);
        return null;
      }
      this.logger.error('Failed to get connector config for %s: %s', connectorName, messageOf(error));
      throw error;
    }
  }

  async getConnectorDetails(connectorName: string): Promise<ConnectorDetails> {
    try {
      const [status, config] = await Promise.all([
        this.getConnectorStatus(connectorName),
        this.getConnectorConfig(connectorName),
      ]);
      return { name: connectorName, status, config };
    } catch (error) {
      this.logger.error('Failed to get connector details for %s: %s', connectorName, messageOf(error));
      throw error;
    }
  }

  async createConnector(connectorConfig: ConnectorDefinition): Promise<unknown> {
    const connectorName = connectorConfig.name;
    try {
      this.logger.info('Creating connector: %s', connectorName);
      // Only the fields Kafka Connect expects.
      const payload = { name: connectorConfig.name, config: connectorConfig.config };
      const response = await this.httpClient.post('/connectors', payload);
      this.logger.info('Successfully created connector: %s', connectorName);
      return response.data;
    } catch (error) {
      this.logger.error('Failed to create connector %s: %s', connectorName, messageOf(error));
      const details = responseBodyOf(error);
      if (details) {
        this.logger.error({ details }, 'Kafka Connect rejected the connector');
      }
      throw error;
    }
  }

  /** `PUT /connectors/{name}/config` — creates the connector when it does not exist yet. */
  async updateConnector(
    connectorName: string,
    connectorConfig: ConnectorDefinition | ConnectorProperties,
  ): Promise<unknown> {
    try {
      this.logger.info('Updating connector: %s', connectorName);
      const configPayload =
        'config' in connectorConfig && typeof connectorConfig.config === 'object'
          ? connectorConfig.config
          : connectorConfig;
      const response = await this.httpClient.put(`/connectors/${encode(connectorName)}/config`, configPayload);
      this.logger.info('Successfully updated connector: %s', connectorName);
      return response.data;
    } catch (error) {
      this.logger.error('Failed to update connector %s: %s', connectorName, messageOf(error));
      const details = responseBodyOf(error);
      if (details) {
        this.logger.error({ details }, 'Kafka Connect rejected the configuration');
      }
      throw error;
    }
  }

  /** @returns `true` once the connector is gone, including when it never existed. */
  async deleteConnector(connectorName: string): Promise<boolean> {
    try {
      this.logger.info('Deleting connector: %s', connectorName);
      await this.httpClient.delete(`/connectors/${encode(connectorName)}`);
      this.logger.info('Successfully deleted connector: %s', connectorName);
      return true;
    } catch (error) {
      if (httpStatusOf(error) === HTTP_STATUS_NOT_FOUND) {
        this.logger.warn('Connector %s not found - might have been deleted already', connectorName);
        return true;
      }
      this.logger.error('Failed to delete connector %s: %s', connectorName, messageOf(error));
      throw error;
    }
  }

  async restartConnector(connectorName: string): Promise<boolean> {
    try {
      this.logger.info('Restarting connector: %s', connectorName);
      await this.httpClient.post(`/connectors/${encode(connectorName)}/restart`);
      this.logger.info('Successfully restarted connector: %s', connectorName);
      return true;
    } catch (error) {
      this.logger.error('Failed to restart connector %s: %s', connectorName, messageOf(error));
      throw error;
    }
  }

  /**
   * Restarts a connector together with all of its tasks (Connect >= 3.0). `onlyFailed=false`
   * so a RUNNING-but-wedged task is recycled as well; older workers get one restart per task.
   */
  async restartConnectorWithTasks(connectorName: string): Promise<boolean> {
    try {
      this.logger.info('Restarting connector and tasks: %s', connectorName);
      const response = await this.httpClient.post(`/connectors/${encode(connectorName)}/restart`, null, {
        params: { includeTasks: true, onlyFailed: false },
      });
      if (response.status === HTTP_STATUS_NO_CONTENT) {
        // Pre-3.0 worker: the query parameters were ignored and only the connector restarted.
        await this.restartAllTasks(connectorName);
      }
      this.logger.info('Successfully requested restart of connector and tasks: %s', connectorName);
      return true;
    } catch (error) {
      this.logger.error('Failed to restart connector and tasks %s: %s', connectorName, messageOf(error));
      throw error;
    }
  }

  async restartAllTasks(connectorName: string): Promise<void> {
    const status = await this.getConnectorStatus(connectorName);
    for (const task of status?.tasks || []) {
      this.logger.debug('Restarting task %s of connector %s', task.id, connectorName);
      await this.httpClient.post(`/connectors/${encode(connectorName)}/tasks/${task.id}/restart`);
    }
  }

  async pauseConnector(connectorName: string): Promise<boolean> {
    try {
      this.logger.info('Pausing connector: %s', connectorName);
      await this.httpClient.put(`/connectors/${encode(connectorName)}/pause`);
      this.logger.info('Successfully paused connector: %s', connectorName);
      return true;
    } catch (error) {
      this.logger.error('Failed to pause connector %s: %s', connectorName, messageOf(error));
      throw error;
    }
  }

  async resumeConnector(connectorName: string): Promise<boolean> {
    try {
      this.logger.info('Resuming connector: %s', connectorName);
      await this.httpClient.put(`/connectors/${encode(connectorName)}/resume`);
      this.logger.info('Successfully resumed connector: %s', connectorName);
      return true;
    } catch (error) {
      this.logger.error('Failed to resume connector %s: %s', connectorName, messageOf(error));
      throw error;
    }
  }

  /** Status of every connector; a connector whose status cannot be read maps to `{ error }`. */
  async getAllConnectorsStatus(): Promise<Record<string, ConnectorStatus | { error: string } | null>> {
    try {
      const connectors = await this.getExistingConnectors();
      const statusMap: Record<string, ConnectorStatus | { error: string } | null> = {};
      for (const connectorName of connectors) {
        try {
          statusMap[connectorName] = await this.getConnectorStatus(connectorName);
        } catch (error) {
          this.logger.error('Failed to get status for %s: %s', connectorName, messageOf(error));
          statusMap[connectorName] = { error: messageOf(error) };
        }
        await sleep(STATUS_POLL_THROTTLE_MS);
      }
      return statusMap;
    } catch (error) {
      this.logger.error('Failed to get all connectors status: %s', messageOf(error));
      throw error;
    }
  }

  async isKafkaConnectHealthy(): Promise<boolean> {
    try {
      this.logger.debug('Checking Kafka Connect health');
      const response = await this.httpClient.get('/');
      return response.status === HTTP_STATUS_OK;
    } catch (error) {
      this.logger.error('Kafka Connect health check failed: %s', messageOf(error));
      return false;
    }
  }

  /**
   * True when the connector AND every one of its tasks report `state`.
   * A connector whose task list is still empty (tasks not assigned yet) is in no state at all.
   */
  isConnectorInState(status: ConnectorStatus | null | undefined, state: string): boolean {
    if (status?.connector?.state !== state) {
      return false;
    }
    const tasks = status.tasks ?? [];
    return tasks.length > 0 && tasks.every((task) => task.state === state);
  }

  /** True when the connector or any of its tasks is FAILED — waiting cannot change that. */
  hasConnectorFailed(status: ConnectorStatus | null | undefined): boolean {
    if (status?.connector?.state === CONNECTOR_STATE.FAILED) {
      return true;
    }
    return (status?.tasks ?? []).some((task) => task.state === CONNECTOR_STATE.FAILED);
  }

  /** One-line rendering for logs, e.g. `connector=RUNNING tasks=[0:RUNNING, 1:FAILED]`. */
  describeConnectorState(status: ConnectorStatus | null | undefined): string {
    const connectorState = status?.connector?.state ?? 'UNKNOWN';
    const taskStates = (status?.tasks ?? []).map((task) => `${task.id}:${task.state}`);
    return `connector=${connectorState} tasks=[${taskStates.join(', ')}]`;
  }

  /** First line of the stack trace Connect attaches to a FAILED connector or task. */
  extractFailureTrace(status: ConnectorStatus | null | undefined): string {
    const failedTask = (status?.tasks ?? []).find((task) => task.state === CONNECTOR_STATE.FAILED);
    const trace = status?.connector?.trace ?? failedTask?.trace ?? '';
    return trace.split('\n')[0] || 'no trace';
  }

  /**
   * Waits for a connector AND its tasks to reach `desiredState`. Gives up as soon as the connector
   * or a task is FAILED instead of sitting out the timeout.
   * @returns `true` when reached; `false` on FAILED or timeout (logged, never thrown).
   */
  async waitForConnectorState(
    connectorName: string,
    desiredState: string,
    maxWaitTimeMs = 30_000,
    pollIntervalMs = 1_000,
  ): Promise<boolean> {
    const deadline = Date.now() + maxWaitTimeMs;
    let lastStatus: ConnectorStatus | null = null;

    while (Date.now() < deadline) {
      try {
        lastStatus = await this.getConnectorStatus(connectorName);
        if (this.isConnectorInState(lastStatus, desiredState)) {
          this.logger.info('Connector %s reached desired state: %s', connectorName, desiredState);
          return true;
        }
        if (this.hasConnectorFailed(lastStatus)) {
          this.logger.warn(
            'Connector %s FAILED while waiting for %s (%s): %s',
            connectorName,
            desiredState,
            this.describeConnectorState(lastStatus),
            this.extractFailureTrace(lastStatus),
          );
          return false;
        }
        this.logger.debug(
          'Connector %s current state: %s, waiting for: %s',
          connectorName,
          this.describeConnectorState(lastStatus),
          desiredState,
        );
      } catch (error) {
        this.logger.debug('Error checking connector state: %s', messageOf(error));
      }
      await sleep(pollIntervalMs);
    }

    this.logger.warn(
      'Timeout waiting for connector %s to reach state: %s (last seen %s)',
      connectorName,
      desiredState,
      this.describeConnectorState(lastStatus),
    );
    return false;
  }

  /**
   * Waits for a set of connectors round-robin under ONE shared time budget: ten stragglers cost one
   * budget, not ten timeouts. A FAILED connector stops being polled at once. Never throws.
   */
  async waitForConnectorsState(
    connectorNames: string[],
    desiredState: string,
    budgetMs = 30_000,
    pollIntervalMs = 1_000,
  ): Promise<WaitForConnectorsResult> {
    const deadline = Date.now() + budgetMs;
    const lastStatus = new Map<string, ConnectorStatus | null>(connectorNames.map((name) => [name, null]));
    const pending = new Set(connectorNames);
    const reached: string[] = [];

    while (pending.size > 0) {
      for (const name of pending) {
        const status = await this.getConnectorStatus(name).catch(() => null);
        lastStatus.set(name, status);
        if (this.isConnectorInState(status, desiredState)) {
          pending.delete(name);
          reached.push(name);
        } else if (this.hasConnectorFailed(status)) {
          pending.delete(name);
        }
      }
      if (pending.size === 0 || Date.now() >= deadline) {
        break;
      }
      await sleep(pollIntervalMs);
    }

    const notReached = connectorNames
      .filter((name) => !reached.includes(name))
      .map((name) => ({ name, state: this.describeConnectorState(lastStatus.get(name)) }));
    return { reached, notReached };
  }
}
