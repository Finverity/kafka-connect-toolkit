import { ConnectorProcessorFactory } from './connector-processor-factory.js';
import type { ConnectorEntry } from './connector-processor.js';
import type { ConnectorProperties, Credentials, ExtendedConfig } from '../types.js';

export interface ExpectedConnector {
  type: 'source' | 'sink';
  name: string;
  config: ConnectorProperties;
  fullConfig: ConnectorEntry;
}

/**
 * Every connector the configuration defines, sources first, exactly as they would be sent to
 * Kafka Connect. Sinks whose configuration is invalid are left out (they are reported by the builder).
 * Pure: no Kafka Connect call.
 */
export const buildExpectedConnectors = (
  config: ExtendedConfig,
  projectName: string,
  credentials: Partial<Credentials>,
): ExpectedConnector[] => {
  const processors = ConnectorProcessorFactory.createProcessors(null, {
    ...credentials.application,
    databases: credentials.databases,
  });
  processors.source.initialize(projectName, config.kafka_connect);
  processors.sink.initialize(projectName, config.kafka_connect);

  const expected: ExpectedConnector[] = [];
  for (const entry of processors.source.getConnectorConfigs(config.connectors)) {
    expected.push({
      type: 'source',
      name: entry.connectorConfig.name,
      config: entry.connectorConfig.config,
      fullConfig: entry,
    });
  }
  for (const entry of processors.sink.getConnectorConfigs(config.connectors)) {
    if (!('skip' in entry.connectorConfig)) {
      expected.push({
        type: 'sink',
        name: entry.connectorConfig.name,
        config: entry.connectorConfig.config,
        fullConfig: entry,
      });
    }
  }
  return expected;
};
