import { CONNECTOR_STATE } from '../config/constants.js';
import { resolveServiceSchema } from '../config/resolve-service-schema.js';
import { logger } from '../logger/logger.js';
import { buildExpectedConnectors, type ExpectedConnector } from '../processors/expected-connectors.js';
import { DatabaseSnapshotSignaler } from '../services/database-snapshot-signaler.js';
import type { KafkaConnectService } from '../services/kafka-connect-service.js';
import type { ConnectorDetails, ConnectorProperties, Credentials, ServiceConfig } from '../types.js';
import {
  Operation,
  messageOf,
  sleep,
  type ConnectorActionResult,
  type OperationContext,
  type OperationResult,
} from './operation.js';

/**
 * Delay after a connector WRITE (create / update / remove): each write goes through the Connect
 * herder and the config topic and can trigger a rebalance, so successive writes are spaced out.
 */
const WRITE_THROTTLE_MS = 300;

/** Delay between connector config READS — politeness towards a shared or proxied Connect endpoint. */
const READ_THROTTLE_MS = 50;

/**
 * Which registered connectors that are not in the configuration `sync` deletes:
 * - `project` (default): only those named `<project_name>-…`, i.e. managed by this configuration;
 * - `all`: every one, including connectors other tools or projects registered on the same cluster;
 * - `none`: never delete.
 */
export const PRUNE_MODES = ['project', 'all', 'none'] as const;
export type PruneMode = (typeof PRUNE_MODES)[number];
export const DEFAULT_PRUNE_MODE: PruneMode = 'project';

export interface SnapshotTriggered {
  connector: string;
  service: string;
  table: string;
  reason: string;
  signalId: string;
  method: 'database';
}

export interface SnapshotSkipped {
  connector: string;
  reason: string;
}

export interface SyncResults {
  connectorResults: Record<string, ConnectorActionResult>;
  snapshotResults: { triggered: SnapshotTriggered[]; skipped: SnapshotSkipped[] };
}

export interface SyncOptions {
  prune?: PruneMode;
  /** Report what would change without writing anything (the `plan` operation). */
  dryRun?: boolean;
}

/**
 * Converges Kafka Connect on the configuration: creates missing connectors, updates changed ones,
 * removes the ones no longer configured (see {@link PruneMode}). A new sink, or a sink that gains
 * columns, gets an ad-hoc snapshot of its source table through the source's signal table.
 */
export class SyncOperation extends Operation {
  private projectName = '';
  private connectors: Record<string, ServiceConfig> = {};
  private credentials: Credentials | null = null;
  private prune: PruneMode = DEFAULT_PRUNE_MODE;
  private dryRun = false;

  constructor(private readonly databaseSnapshotSignaler: DatabaseSnapshotSignaler = new DatabaseSnapshotSignaler()) {
    super();
  }

  async execute({
    connectorService,
    config,
    credentials,
    environment,
    args,
  }: OperationContext): Promise<OperationResult> {
    this.projectName = this.getProjectName(config);
    this.connectors = config.connectors;
    this.credentials = credentials;
    this.prune = args.prune ?? DEFAULT_PRUNE_MODE;
    this.dryRun = args.operation === 'plan' || Boolean(args.dryRun);

    logger.info(this.dryRun ? '🔎 Planning sync (dry run, nothing is written)...' : '🔄 Starting sync operation...');

    const existingConnectors = await this.getExistingConnectorDetails(connectorService);
    logger.info(`Found ${existingConnectors.length} existing connectors on server`);

    const expectedConnectors = buildExpectedConnectors(config, this.projectName, credentials);
    logger.info(`Found ${expectedConnectors.length} connectors in configuration`);

    const results = await this.performSync(connectorService, existingConnectors, expectedConnectors);

    const summary = this.createSummary(results);
    return {
      operation: this.dryRun ? 'plan' : 'sync',
      results,
      summary,
      snapshotSummary: results.snapshotResults,
      environment: environment.name,
      // A plan with pending changes exits 1, so CI can detect configuration drift.
      exitCode: this.dryRun && this.hasChanges(summary) ? 1 : 0,
    };
  }

  async getExistingConnectorDetails(connectorService: KafkaConnectService): Promise<ConnectorDetails[]> {
    const connectorNames = await connectorService.getExistingConnectors();
    const details: ConnectorDetails[] = [];
    for (const name of connectorNames) {
      try {
        details.push(await connectorService.getConnectorDetails(name));
      } catch (error) {
        logger.warn(`Failed to get details for connector ${name}: ${messageOf(error)}`);
      }
      await sleep(READ_THROTTLE_MS);
    }
    return details;
  }

  async performSync(
    connectorService: KafkaConnectService,
    existingConnectors: ConnectorDetails[],
    expectedConnectors: ExpectedConnector[],
  ): Promise<SyncResults> {
    const results: SyncResults = { connectorResults: {}, snapshotResults: { triggered: [], skipped: [] } };
    const existingMap = new Map(existingConnectors.map((connector) => [connector.name, connector]));
    const expectedNames = new Set(expectedConnectors.map((connector) => connector.name));

    for (const expected of expectedConnectors) {
      const existing = existingMap.get(expected.name);
      results.connectorResults[expected.name] = existing
        ? await this.reconcileExisting(connectorService, expected, existing, results, existingConnectors)
        : await this.reconcileMissing(connectorService, expected, results, existingConnectors);

      // Throttle only after a write: on a converged deployment every connector is unchanged.
      if (!this.dryRun && results.connectorResults[expected.name]?.action !== 'unchanged') {
        await sleep(WRITE_THROTTLE_MS);
      }
    }

    for (const existing of existingConnectors) {
      if (expectedNames.has(existing.name)) {
        continue;
      }
      if (!this.isPrunable(existing.name)) {
        logger.info(`↷ Keeping connector not managed by this configuration: ${existing.name} (prune=${this.prune})`);
        continue;
      }
      logger.info(`🗑️ ${this.dryRun ? 'Would remove' : 'Removing'} connector not in configuration: ${existing.name}`);
      results.connectorResults[existing.name] = this.dryRun
        ? { action: 'removed', connector_name: existing.name }
        : await this.removeConnector(connectorService, existing.name);
    }
    return results;
  }

  private async reconcileExisting(
    connectorService: KafkaConnectService,
    expected: ExpectedConnector,
    existing: ConnectorDetails,
    results: SyncResults,
    existingConnectors: ConnectorDetails[],
  ): Promise<ConnectorActionResult> {
    if (!this.configurationChanged(existing.config, expected.config)) {
      logger.info(`✓ Connector unchanged: ${expected.name}`);
      return { action: 'unchanged', connector_name: expected.name };
    }
    logger.info(`📝 ${this.dryRun ? 'Would update' : 'Updating'} connector: ${expected.name}`);
    if (this.dryRun) {
      this.logConfigDiff(existing.config, expected.config);
      return { action: 'updated', connector_name: expected.name };
    }
    if (expected.type === 'sink') {
      const snapshotCheck = this.databaseSnapshotSignaler.isSnapshotNeeded(existing.config, expected.config);
      if (snapshotCheck.needed && snapshotCheck.reason) {
        logger.info(`📸 Snapshot required for ${expected.name}: ${snapshotCheck.reason}`);
        await this.signalSnapshot(expected, snapshotCheck.reason, results, existingConnectors);
      }
    }
    return this.updateConnector(connectorService, expected, existing);
  }

  private async reconcileMissing(
    connectorService: KafkaConnectService,
    expected: ExpectedConnector,
    results: SyncResults,
    existingConnectors: ConnectorDetails[],
  ): Promise<ConnectorActionResult> {
    logger.info(`➕ ${this.dryRun ? 'Would create' : 'Creating new'} connector: ${expected.name}`);
    if (this.dryRun) {
      return { action: 'created', connector_name: expected.name };
    }
    if (expected.type === 'sink') {
      logger.info(`📸 New sink connector detected: ${expected.name} - triggering snapshot`);
      await this.signalSnapshot(expected, 'New sink connector created', results, existingConnectors);
    }
    return this.createConnector(connectorService, expected);
  }

  isPrunable(connectorName: string): boolean {
    if (this.prune === 'all') return true;
    if (this.prune === 'none') return false;
    return connectorName.startsWith(`${this.projectName}-`);
  }

  /** Compares two configurations, ignoring `name` and `connector.class` and key order. */
  configurationChanged(
    existingConfig: ConnectorProperties | null | undefined,
    expectedConfig: ConnectorProperties,
  ): boolean {
    try {
      return (
        JSON.stringify(this.normalizeConfig(existingConfig)) !== JSON.stringify(this.normalizeConfig(expectedConfig))
      );
    } catch (error) {
      logger.warn(`Error comparing configurations: ${messageOf(error)}`);
      return true;
    }
  }

  normalizeConfig(config: ConnectorProperties | null | undefined): ConnectorProperties {
    const normalized: ConnectorProperties = { ...config };
    delete normalized.name;
    delete normalized['connector.class'];
    const sorted: ConnectorProperties = {};
    for (const key of Object.keys(normalized).sort()) {
      sorted[key] = normalized[key];
    }
    return sorted;
  }

  /** Dry run only: the keys that differ, with secrets masked. */
  private logConfigDiff(existingConfig: ConnectorProperties | null, expectedConfig: ConnectorProperties): void {
    const before = this.normalizeConfig(existingConfig);
    const after = this.normalizeConfig(expectedConfig);
    for (const key of [...new Set([...Object.keys(before), ...Object.keys(after)])].sort()) {
      if (before[key] !== after[key]) {
        logger.info(`    ${key}: ${maskIfSecret(key, before[key])} → ${maskIfSecret(key, after[key])}`);
      }
    }
  }

  async createConnector(
    connectorService: KafkaConnectService,
    expected: ExpectedConnector,
  ): Promise<ConnectorActionResult> {
    try {
      await connectorService.createConnector({ name: expected.name, config: expected.config });
      await this.waitForConnectorState(connectorService, expected.name, CONNECTOR_STATE.RUNNING);
      return { action: 'created', connector_name: expected.name };
    } catch (error) {
      logger.error(`Failed to create connector ${expected.name}: ${messageOf(error)}`);
      return { action: 'failed', error: messageOf(error), connector_name: expected.name };
    }
  }

  /**
   * In the deploy flow (stopAll → migrations → sync → resumeAll) every connector is PAUSED here and
   * `PUT /config` leaves it PAUSED, so waiting for RUNNING would only burn the timeout: the RUNNING
   * check of paused connectors happens in resumeAll instead.
   */
  async updateConnector(
    connectorService: KafkaConnectService,
    expected: ExpectedConnector,
    existing: ConnectorDetails,
  ): Promise<ConnectorActionResult> {
    try {
      await connectorService.updateConnector(expected.name, expected.config);
      if (this.isPaused(existing)) {
        logger.info(`⏸️ Connector ${expected.name} is paused — RUNNING check deferred to resumeAll`);
      } else {
        await this.waitForConnectorState(connectorService, expected.name, CONNECTOR_STATE.RUNNING);
      }
      return { action: 'updated', connector_name: expected.name };
    } catch (error) {
      logger.error(`Failed to update connector ${expected.name}: ${messageOf(error)}`);
      return { action: 'failed', error: messageOf(error), connector_name: expected.name };
    }
  }

  isPaused(existing: ConnectorDetails | undefined): boolean {
    return existing?.status?.connector?.state === CONNECTOR_STATE.PAUSED;
  }

  async removeConnector(connectorService: KafkaConnectService, connectorName: string): Promise<ConnectorActionResult> {
    try {
      await connectorService.deleteConnector(connectorName);
      return { action: 'removed', connector_name: connectorName };
    } catch (error) {
      logger.error(`Failed to remove connector ${connectorName}: ${messageOf(error)}`);
      return { action: 'failed', error: messageOf(error), connector_name: connectorName };
    }
  }

  async waitForConnectorState(
    connectorService: KafkaConnectService,
    connectorName: string,
    desiredState: string,
    timeout = 30_000,
  ): Promise<void> {
    try {
      await connectorService.waitForConnectorState(connectorName, desiredState, timeout);
    } catch (error) {
      logger.warn(`Timeout waiting for ${connectorName} to reach ${desiredState}: ${messageOf(error)}`);
    }
  }

  /**
   * Inserts a snapshot signal for the sink's source table, through the database credentials of the
   * registered source connector. When the source connector does not exist yet, nothing is signalled:
   * its initial snapshot will cover the table.
   */
  async signalSnapshot(
    expected: ExpectedConnector,
    reason: string,
    results: SyncResults,
    existingConnectors: ConnectorDetails[],
  ): Promise<void> {
    const sourceService = expected.fullConfig.serviceName;
    const tableName = expected.fullConfig.type === 'sink' ? expected.fullConfig.dataShare.source_table : undefined;
    if (!sourceService || !tableName) {
      results.snapshotResults.skipped.push({
        connector: expected.name,
        reason: 'Could not determine source service or table name from configuration',
      });
      return;
    }

    const sourceConnectorName = this.getSourceConnectorName(sourceService);
    const sourceConnector = existingConnectors.find((connector) => connector.name === sourceConnectorName);
    if (!sourceConnector) {
      results.snapshotResults.skipped.push({
        connector: expected.name,
        reason: `Source connector ${sourceConnectorName} doesn't exist (will auto-snapshot)`,
      });
      return;
    }

    try {
      const signalId = await this.databaseSnapshotSignaler.sendSnapshotSignal(
        sourceService,
        [tableName],
        sourceConnector.config ? sourceConnector : null,
        this.getServiceSchema(sourceService),
      );
      results.snapshotResults.triggered.push({
        connector: expected.name,
        service: sourceService,
        table: tableName,
        reason,
        signalId,
        method: 'database',
      });
    } catch (error) {
      logger.error(`Database signaling failed for ${expected.name}: ${messageOf(error)}`);
      results.snapshotResults.skipped.push({
        connector: expected.name,
        reason: `Database signaling failed: ${messageOf(error)}`,
      });
    }
  }

  /** Source connectors are named `<project>-source-<service>-all-events`. */
  getSourceConnectorName(serviceName: string): string {
    return `${this.projectName}-source-${serviceName}-all-events`;
  }

  /** The schema the source connector of a service reads, so the signal lands in the table it watches. */
  getServiceSchema(serviceName: string): string {
    return resolveServiceSchema(this.connectors?.[serviceName], this.credentials);
  }

  createSummary(results: SyncResults): Record<string, unknown> {
    const summary: Record<string, unknown> = { total: 0, created: 0, updated: 0, removed: 0, unchanged: 0, failed: 0 };
    for (const result of Object.values(results.connectorResults)) {
      summary.total = (summary.total as number) + 1;
      summary[result.action] = ((summary[result.action] as number) || 0) + 1;
    }
    summary.snapshots = {
      triggered: results.snapshotResults.triggered.length,
      skipped: results.snapshotResults.skipped.length,
    };
    return summary;
  }

  private hasChanges(summary: Record<string, unknown>): boolean {
    return ['created', 'updated', 'removed'].some((action) => Number(summary[action]) > 0);
  }
}

const SECRET_KEY_PATTERN = /password|secret|jaas/i;

/** Masks values of password-like keys in human-readable output. */
export const maskIfSecret = (key: string, value: string | undefined): string => {
  if (value === undefined) return '∅';
  return SECRET_KEY_PATTERN.test(key) ? '****' : value;
};
