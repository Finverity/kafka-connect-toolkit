import { logger } from '../logger/logger.js';
import { applyToAllConnectors, countAction } from './bulk-connector-operation.js';
import { Operation, type OperationContext, type OperationResult } from './operation.js';

/**
 * Pauses every connector, keeping offsets. Used around schema migrations: a paused source keeps its
 * replication slot, so nothing is lost; WAL accumulates until `resumeAll`.
 */
export class StopAllOperation extends Operation {
  async execute({ connectorService, environment }: OperationContext): Promise<OperationResult> {
    const existingConnectors = await connectorService.getExistingConnectors();
    if (existingConnectors.length === 0) {
      logger.info('No connectors found to stop');
      return { operation: 'stopAll', total_stopped: 0, details: [], environment: environment.name };
    }
    logger.info(`Found ${existingConnectors.length} connectors to stop`);
    const results = await applyToAllConnectors(existingConnectors, {
      verb: 'stop',
      doneAction: 'stopped',
      apply: async (name) => {
        await connectorService.pauseConnector(name);
        logger.info(`Successfully stopped connector: ${name}`);
      },
    });
    return {
      operation: 'stopAll',
      total_stopped: countAction(results, 'stopped'),
      failed: countAction(results, 'failed'),
      results,
      environment: environment.name,
    };
  }
}
