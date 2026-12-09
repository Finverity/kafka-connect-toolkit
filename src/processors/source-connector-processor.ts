import { SourceConfigBuilder } from '../builders/source-config-builder.js';
import { logger } from '../logger/logger.js';
import { ConnectorProcessor, type SourceConnectorEntry } from './connector-processor.js';
import type { ServiceConfig } from '../types.js';

/** Debezium source connectors: one per service that has a `connector_name`. */
export class SourceConnectorProcessor extends ConnectorProcessor<SourceConnectorEntry> {
  *getConnectorConfigs(connectors: Record<string, ServiceConfig>): Generator<SourceConnectorEntry> {
    for (const [serviceName, serviceConfig] of Object.entries(connectors)) {
      if (!serviceConfig.connector_name) {
        logger.debug('Skipping source connector for target-only database: %s', serviceName);
        continue;
      }
      const builder = new SourceConfigBuilder(
        this.projectName,
        serviceName,
        serviceConfig,
        this.connectionConfig,
        this.credentials,
      );
      yield { type: 'source', serviceName, serviceConfig, connectorConfig: builder.build(), resultKey: serviceName };
    }
  }

  async processConnector({ serviceName, connectorConfig, resultKey }: SourceConnectorEntry): Promise<void> {
    logger.info('Processing SOURCE connector for service: %s', serviceName);
    const existingStatus = await this.getConnectorStatus(connectorConfig.name);
    if (existingStatus) {
      logger.info('Source connector %s already exists, skipping creation', connectorConfig.name);
      this.results[resultKey] = { action: 'unchanged', connector_name: connectorConfig.name };
      return;
    }
    await this.createConnector(connectorConfig, resultKey);
  }
}
