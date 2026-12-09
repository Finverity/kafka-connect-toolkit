import type { EnvironmentInfo } from '../environment/environment-detector.js';
import type { KafkaConnectService } from '../services/kafka-connect-service.js';
import type { Credentials, ExtendedConfig } from '../types.js';

export const OPERATION_NAMES = [
  'init',
  'sync',
  'status',
  'stopAll',
  'resumeAll',
  'removeAll',
  'doctor',
  'prepare',
  'plan',
  'render',
] as const;
export type OperationName = (typeof OPERATION_NAMES)[number];

export interface OperationArgs {
  operation: OperationName;
  configFile: string;
  debug: boolean;
  /** doctor: apply the repair plan. */
  repair?: boolean;
  /** doctor: exit 2 on any unhealthy verdict, transient ones included. */
  strict?: boolean;
  /** doctor --repair: also resume PAUSED connectors. */
  resumePaused?: boolean;
  /** sync: which unmanaged connectors to delete (see PruneMode). */
  prune?: 'project' | 'all' | 'none';
  /** sync: report only, write nothing. */
  dryRun?: boolean;
  /** render: print passwords instead of masking them. */
  showSecrets?: boolean;
}

export interface OperationContext {
  connectorService: KafkaConnectService;
  config: ExtendedConfig;
  credentials: Credentials;
  environment: EnvironmentInfo;
  args: OperationArgs;
}

export interface ConnectorActionResult {
  action: string;
  connector_name?: string;
  error?: string;
  reason?: string;
}

export interface OperationResult {
  operation: OperationName;
  environment?: string;
  /** Process exit code the CLI should end with. 0 when absent. */
  exitCode?: number;
  summary?: unknown;
  snapshotSummary?: unknown;
  [key: string]: unknown;
}

/** One CLI operation (Command pattern). */
export abstract class Operation {
  abstract execute(context: OperationContext): Promise<OperationResult>;

  getProjectName(config: ExtendedConfig): string {
    return (config.applicationCredentials?.project_name || process.env.PROJECT_NAME) as string;
  }
}

export const messageOf = (error: unknown): string => (error instanceof Error ? error.message : String(error));

export const sleep = (ms: number): Promise<void> => new Promise((resolve) => setTimeout(resolve, ms));
