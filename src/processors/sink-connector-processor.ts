import { SinkConfigBuilder } from '../builders/sink-config-builder.js';
import { logger } from '../logger/logger.js';
import { ConnectorProcessor, type SinkConnectorEntry } from './connector-processor.js';
import type { ServiceConfig } from '../types.js';

/** JDBC sink connectors: one per `data_sharing` entry of every service. */
export class SinkConnectorProcessor extends ConnectorProcessor<SinkConnectorEntry> {
  *getConnectorConfigs(connectors: Record<string, ServiceConfig>): Generator<SinkConnectorEntry> {
    for (const [serviceName, serviceConfig] of Object.entries(connectors)) {
      if (!serviceConfig.data_sharing) {
        continue;
      }
      for (const [dataShareName, dataShare] of Object.entries(serviceConfig.data_sharing)) {
        const builder = new SinkConfigBuilder(this.projectName, serviceName, dataShare, connectors, this.credentials);
        const connectorConfig = builder.build();
        yield {
          type: 'sink',
          serviceName,
          dataShareName,
          dataShare,
          connectorConfig,
          resultKey:
            'skip' in connectorConfig ? `${serviceName}-sink-${dataShare.target_database}` : connectorConfig.name,
        };
      }
    }
  }

  async processConnector({ connectorConfig, resultKey }: SinkConnectorEntry): Promise<void> {
    if ('skip' in connectorConfig) {
      logger.info('Skipping sink connector %s: %s', connectorConfig.name, connectorConfig.reason);
      this.results[resultKey] = {
        action: 'skipped',
        reason: connectorConfig.reason,
        connector_name: connectorConfig.name,
      };
      return;
    }
    logger.info('Processing SINK connector: %s', connectorConfig.name);
    const existingStatus = await this.getConnectorStatus(connectorConfig.name);
    if (existingStatus) {
      logger.info('Sink connector %s already exists, skipping creation', connectorConfig.name);
      this.results[resultKey] = { action: 'unchanged', connector_name: connectorConfig.name };
      return;
    }
    await this.createConnector(connectorConfig, resultKey);
  }
}
