import type { ConnectorStatus } from '../types.js';
import type { DoctorAction, DoctorIssue, DoctorMode, SlotState } from './doctor.consts.js';

/** A pg_replication_slots row as the inspector selects it. */
export interface SlotRow {
  slot_name?: string;
  active: boolean;
  wal_status?: string | null;
  database?: string | null;
  plugin?: string | null;
  restart_lsn?: string | null;
  confirmed_flush_lsn?: string | null;
  lag_bytes?: number | string | null;
}

export interface Heartbeat {
  exists: boolean;
  lastHeartbeat?: unknown;
  minutesSinceHeartbeat: number | null;
}

export interface SlotInspection {
  slot: SlotRow | null;
  heartbeat: Heartbeat;
  maxSlotWalKeepSize: string | null;
}

/** Connection settings of one source database. */
export interface DoctorDbConfig {
  host?: string;
  port: number;
  database: string;
  user?: string;
  password?: string;
}

export interface SourceTarget {
  serviceName: string;
  connectorName: string;
  slotName: string;
  schema: string;
  dbConfig: DoctorDbConfig;
}

/** Common shape of every diagnosed item. */
export interface DiagnosedItem {
  healthy: boolean;
  issues: DoctorIssue[];
  actions: DoctorAction[];
}

export interface SourceIdentity {
  serviceName: string;
  connectorName: string;
  slotName: string;
}

export type SourceDiagnosis = SourceIdentity & DiagnosedItem;

export type SinkDiagnosis = { connectorName: string } & DiagnosedItem;

export interface SourceAuditItem extends SourceDiagnosis {
  slotState?: SlotState;
  slot?: SlotRow | null;
  heartbeat?: Heartbeat;
  maxSlotWalKeepSize?: string | null;
  connectorStatus: ConnectorStatus | null;
  target: SourceTarget;
  error?: string;
}

export interface SinkAuditItem extends SinkDiagnosis {
  connectorStatus: ConnectorStatus | null;
  error?: string;
}

export interface TopicConfigEntry {
  name: string;
  value: string;
}

export interface TopicPolicy {
  topic: string;
  exists: boolean;
  cleanupPolicy: string | null;
  dynamicEntries?: TopicConfigEntry[];
}

export interface TopicAction {
  action: DoctorAction;
  topic: string;
  policy: string;
}

export interface TopicsDiagnosis {
  healthy: boolean;
  skipped: boolean;
  issues: DoctorIssue[];
  actions: TopicAction[];
  topics: TopicPolicy[];
  error?: string;
}

export interface DiagnosisSummary {
  healthy: boolean;
  totalSources: number;
  totalSinks: number;
  unhealthySources: number;
  unhealthySinks: number;
  topicsHealthy: boolean;
  plannedActions: number;
  nonTransientIssues: number;
  transientOnly: boolean;
}

export interface DoctorAudit {
  sources: SourceAuditItem[];
  sinks: SinkAuditItem[];
  topics: TopicsDiagnosis;
  summary: DiagnosisSummary;
}

export interface DropSlotResult {
  slotName: string;
  dropped: boolean;
  reason?: string;
}

export interface CompactTopicResult {
  topic: string;
  configEntries: TopicConfigEntry[] | undefined;
}

export interface RepairError {
  action: string;
  error: string | undefined;
  topic?: string;
  slotName?: string;
  connectorName?: string;
}

export interface RepairSkip {
  connectorName: string;
  action: DoctorAction;
  reason: string;
}

export interface RepairResults {
  topics: CompactTopicResult[];
  slots: DropSlotResult[];
  resumed: string[];
  restarted: string[];
  skipped: RepairSkip[];
  errors: RepairError[];
}

export interface Verification {
  recovered: boolean;
  pending: string[];
  blocking: string[];
  audit: DoctorAudit;
  timeoutMs: number;
}

/** Reads slot and heartbeat facts from PostgreSQL and drops invalidated slots. */
export interface SlotInspectorPort {
  inspect(dbConfig: DoctorDbConfig, target: { slotName: string; schema: string }): Promise<SlotInspection>;
  dropSlot(dbConfig: DoctorDbConfig, slotName: string): Promise<DropSlotResult>;
}

/** Reads (and fixes) the cleanup policy of the Connect internal topics. */
export interface TopicCheckerPort {
  describe(): Promise<TopicPolicy[]>;
  compact(topic: string, dynamicEntries?: TopicConfigEntry[]): Promise<CompactTopicResult>;
}

export interface DoctorClock {
  now(): number;
  sleep(ms: number): Promise<void>;
}

export type DoctorEnv = Record<string, string | undefined>;

export type { DoctorMode };
