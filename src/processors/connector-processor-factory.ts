import { SinkConnectorProcessor } from './sink-connector-processor.js';
import { SourceConnectorProcessor } from './source-connector-processor.js';
import type { KafkaConnectService } from '../services/kafka-connect-service.js';
import type { BuilderCredentials } from '../types.js';

export interface ConnectorProcessors {
  source: SourceConnectorProcessor;
  sink: SinkConnectorProcessor;
}

export class ConnectorProcessorFactory {
  static createProcessors(
    connectorService: KafkaConnectService | null,
    credentials: BuilderCredentials = {},
  ): ConnectorProcessors {
    return {
      source: new SourceConnectorProcessor(connectorService, credentials),
      sink: new SinkConnectorProcessor(connectorService, credentials),
    };
  }
}
