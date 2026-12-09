import { logger } from '../logger/logger.js';
import { Operation, type OperationContext, type OperationResult } from './operation.js';
import type { ConnectorStatus } from '../types.js';

type StatusEntry = ConnectorStatus | { error: string } | null;

/** Lists every connector registered on Kafka Connect with its connector and task states. */
export class StatusOperation extends Operation {
  async execute({ connectorService, environment }: OperationContext): Promise<OperationResult> {
    const statusMap = await connectorService.getAllConnectorsStatus();
    const connectorNames = Object.keys(statusMap);
    logger.info('Found %s connectors', connectorNames.length);
    this.logConnectorStatuses(statusMap);
    return {
      operation: 'status',
      total_connectors: connectorNames.length,
      statuses: statusMap,
      environment: environment.name,
    };
  }

  logConnectorStatuses(statusMap: Record<string, StatusEntry>): void {
    for (const [connectorName, status] of Object.entries(statusMap)) {
      if (status && 'error' in status) {
        logger.error('%s: ERROR - %s', connectorName, status.error);
        continue;
      }
      const connectorState = status?.connector?.state || 'UNKNOWN';
      const taskStates = status?.tasks?.map((task) => task.state) || [];
      logger.info('%s: %s (Tasks: %s)', connectorName, connectorState, taskStates.join(', '));
    }
  }
}
