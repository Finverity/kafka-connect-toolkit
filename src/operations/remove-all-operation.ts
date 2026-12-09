import { logger } from '../logger/logger.js';
import { applyToAllConnectors, countAction } from './bulk-connector-operation.js';
import { Operation, type OperationContext, type OperationResult } from './operation.js';

/**
 * Deletes EVERY connector registered on the Kafka Connect cluster — including connectors this
 * configuration does not manage. Offsets stay in Connect's offset topic.
 */
export class RemoveAllOperation extends Operation {
  async execute({ connectorService, environment }: OperationContext): Promise<OperationResult> {
    const existingConnectors = await connectorService.getExistingConnectors();
    if (existingConnectors.length === 0) {
      logger.info('No connectors found to remove');
      return { operation: 'removeAll', total_removed: 0, details: [], environment: environment.name };
    }
    logger.info(`Found ${existingConnectors.length} connectors to remove`);
    const results = await applyToAllConnectors(existingConnectors, {
      verb: 'remove',
      doneAction: 'deleted',
      apply: (name) => connectorService.deleteConnector(name),
    });
    return {
      operation: 'removeAll',
      total_removed: countAction(results, 'deleted'),
      failed: countAction(results, 'failed'),
      results,
      environment: environment.name,
    };
  }
}
