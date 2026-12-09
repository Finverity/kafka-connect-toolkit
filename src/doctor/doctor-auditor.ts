import { SourceConfigBuilder } from '../builders/source-config-builder.js';
import { resolveServiceSchema } from '../config/resolve-service-schema.js';
import { logger } from '../logger/logger.js';
import type { KafkaConnectService } from '../services/kafka-connect-service.js';
import type { BuilderCredentials, ConnectorStatus, Credentials, ExtendedConfig } from '../types.js';
import {
  classifySlot,
  diagnoseInternalTopics,
  diagnoseSinkConnector,
  diagnoseSourceService,
  summarizeDiagnoses,
} from './diagnosis.js';
import { DOCTOR_ISSUE } from './doctor.consts.js';
import type {
  DoctorAudit,
  SinkAuditItem,
  SlotInspectorPort,
  SourceAuditItem,
  SourceIdentity,
  SourceTarget,
  TopicCheckerPort,
  TopicsDiagnosis,
} from './doctor.types.js';

const DEFAULT_DB_PORT = 5432;

/** The Connect REST calls the auditor makes. */
export type AuditorConnectorService = Pick<KafkaConnectService, 'getConnectorStatus' | 'getExistingConnectors'>;

export interface DoctorAuditorOptions {
  connectorService: AuditorConnectorService;
  inspector: SlotInspectorPort;
  topicChecker: TopicCheckerPort | null;
  config: Pick<ExtendedConfig, 'connectors' | 'kafka_connect'>;
  credentials: Partial<Credentials>;
  projectName: string;
  heartbeatThresholdMinutes?: number;
  staleActiveRestartMinutes?: number | null;
}

const messageOf = (error: unknown): string | undefined =>
  error instanceof Error ? error.message : error === undefined || error === null ? undefined : String(error);

const buildUnreadable = <TIdentity extends object>(
  identity: TIdentity,
  connectorStatus: ConnectorStatus | null,
  error: unknown,
): TIdentity & {
  healthy: false;
  issues: (typeof DOCTOR_ISSUE.CONNECTOR_UNREADABLE)[];
  actions: [];
  error: string | undefined;
  connectorStatus: ConnectorStatus | null;
} => ({
  ...identity,
  healthy: false,
  issues: [DOCTOR_ISSUE.CONNECTOR_UNREADABLE],
  actions: [],
  error: messageOf(error),
  connectorStatus,
});

/**
 * Collects the facts (PostgreSQL slot + heartbeat, Connect status, internal topic
 * policy) for every connector and turns them into diagnoses. Read-only.
 */
export class DoctorAuditor {
  readonly connectorService: AuditorConnectorService;
  readonly inspector: SlotInspectorPort;
  readonly topicChecker: TopicCheckerPort | null;
  readonly config: Pick<ExtendedConfig, 'connectors' | 'kafka_connect'>;
  readonly credentials: Partial<Credentials>;
  readonly projectName: string;
  readonly heartbeatThresholdMinutes?: number;
  readonly staleActiveRestartMinutes?: number | null;
  readonly sourceTargets: SourceTarget[];

  constructor({
    connectorService,
    inspector,
    topicChecker,
    config,
    credentials,
    projectName,
    heartbeatThresholdMinutes,
    staleActiveRestartMinutes,
  }: DoctorAuditorOptions) {
    this.connectorService = connectorService;
    this.inspector = inspector;
    this.topicChecker = topicChecker;
    this.config = config;
    this.credentials = credentials;
    this.projectName = projectName;
    this.heartbeatThresholdMinutes = heartbeatThresholdMinutes;
    this.staleActiveRestartMinutes = staleActiveRestartMinutes;
    this.sourceTargets = this.buildSourceTargets();
  }

  /** @param options.topics A previous internal-topic diagnosis to reuse (verify polls). */
  async audit({ topics = null }: { topics?: TopicsDiagnosis | null } = {}): Promise<DoctorAudit> {
    const sources = await this.auditSources();
    const sinks = await this.auditSinks(sources);
    const topicsResult = topics ?? (await this.auditInternalTopics());
    const summary = summarizeDiagnoses({ sources, sinks, topics: topicsResult });
    return { sources, sinks, topics: topicsResult, summary };
  }

  buildSourceTargets(): SourceTarget[] {
    const builderCredentials: BuilderCredentials = {
      ...this.credentials.application,
      databases: this.credentials.databases,
    } as BuilderCredentials;
    return Object.entries(this.config.connectors)
      .filter(([, serviceConfig]) => Boolean(serviceConfig.connector_name))
      .map(([serviceName, serviceConfig]) => {
        const builder = new SourceConfigBuilder(
          this.projectName,
          serviceName,
          serviceConfig,
          this.config.kafka_connect,
          builderCredentials,
        );
        // Same schema and physical database name the source connector resolves.
        const schema = resolveServiceSchema(serviceConfig, builderCredentials);
        const database = builderCredentials.databases?.[serviceConfig.db_name]?.db_name || serviceConfig.db_name;
        return {
          serviceName,
          connectorName: builder.generateSourceName(),
          slotName: builder.getSlotName(),
          schema,
          dbConfig: {
            host: serviceConfig.db_host,
            port: Number.parseInt(String(serviceConfig.db_port), 10) || DEFAULT_DB_PORT,
            database,
            user: serviceConfig.db_user,
            password: serviceConfig.db_password,
          },
        };
      });
  }

  async auditSources(): Promise<SourceAuditItem[]> {
    const results: SourceAuditItem[] = [];
    for (const target of this.sourceTargets) {
      results.push(await this.auditSource(target));
    }
    return results;
  }

  async readConnectorStatus(
    connectorName: string,
  ): Promise<{ connectorStatus: ConnectorStatus | null; error: unknown }> {
    try {
      return { connectorStatus: await this.connectorService.getConnectorStatus(connectorName), error: null };
    } catch (error) {
      logger.error('Cannot read status of %s: %s', connectorName, messageOf(error));
      return { connectorStatus: null, error };
    }
  }

  async auditSource(target: SourceTarget): Promise<SourceAuditItem> {
    const identity: SourceIdentity = {
      serviceName: target.serviceName,
      connectorName: target.connectorName,
      slotName: target.slotName,
    };
    const { connectorStatus, error: statusError } = await this.readConnectorStatus(target.connectorName);
    if (statusError) {
      return { ...buildUnreadable(identity, connectorStatus, statusError), target };
    }

    let inspection;
    try {
      inspection = await this.inspector.inspect(target.dbConfig, { slotName: target.slotName, schema: target.schema });
    } catch (error) {
      logger.error('Cannot inspect %s (%s): %s', target.serviceName, target.dbConfig.database, messageOf(error));
      return {
        ...identity,
        healthy: false,
        issues: [DOCTOR_ISSUE.DB_UNREACHABLE],
        actions: [],
        error: messageOf(error),
        connectorStatus,
        target,
      };
    }

    const slotState = classifySlot(inspection.slot);
    const diagnosis = diagnoseSourceService({
      ...identity,
      slotState,
      slotActive: Boolean(inspection.slot?.active),
      heartbeat: inspection.heartbeat,
      connectorStatus,
      heartbeatThresholdMinutes: this.heartbeatThresholdMinutes,
      staleActiveRestartMinutes: this.staleActiveRestartMinutes,
    });

    return {
      ...diagnosis,
      slotState,
      slot: inspection.slot,
      heartbeat: inspection.heartbeat,
      maxSlotWalKeepSize: inspection.maxSlotWalKeepSize,
      connectorStatus,
      target,
    };
  }

  async auditSinks(sources: SourceAuditItem[]): Promise<SinkAuditItem[]> {
    const sourceNames = new Set(sources.map((item) => item.connectorName));
    const existing = await this.connectorService.getExistingConnectors();
    const results: SinkAuditItem[] = [];
    for (const connectorName of existing.filter((name) => !sourceNames.has(name))) {
      const { connectorStatus, error } = await this.readConnectorStatus(connectorName);
      results.push(
        error
          ? buildUnreadable({ connectorName }, connectorStatus, error)
          : { ...diagnoseSinkConnector({ connectorName, connectorStatus }), connectorStatus },
      );
    }
    return results;
  }

  async auditInternalTopics(): Promise<TopicsDiagnosis> {
    if (!this.topicChecker) {
      logger.warn('No Kafka broker URL in credentials — internal topic policy check skipped');
      return diagnoseInternalTopics(null);
    }
    try {
      return diagnoseInternalTopics(await this.topicChecker.describe());
    } catch (error) {
      logger.warn('Internal topic policy check skipped: %s', messageOf(error));
      return { ...diagnoseInternalTopics(null), error: messageOf(error) };
    }
  }
}
