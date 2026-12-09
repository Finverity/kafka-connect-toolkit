import { ConnectorProcessorFactory } from '../processors/connector-processor-factory.js';
import { Operation, type ConnectorActionResult, type OperationContext, type OperationResult } from './operation.js';

/** Creates every configured connector Kafka Connect does not have yet. Existing connectors are left untouched. */
export class InitOperation extends Operation {
  async execute({ connectorService, config, credentials, environment }: OperationContext): Promise<OperationResult> {
    const projectName = this.getProjectName(config);
    const processors = ConnectorProcessorFactory.createProcessors(connectorService, {
      ...credentials.application,
      databases: credentials.databases,
    });
    const sourceResults = await processors.source.process(config.connectors, projectName, config.kafka_connect);
    const sinkResults = await processors.sink.process(config.connectors, projectName, config.kafka_connect);
    const results = { ...sourceResults, ...sinkResults };
    return { operation: 'init', results, summary: this.createSummary(results), environment: environment.name };
  }

  createSummary(results: Record<string, ConnectorActionResult>): Record<string, number> {
    const summary: Record<string, number> = { total: 0, created: 0, unchanged: 0, failed: 0, skipped: 0 };
    for (const result of Object.values(results)) {
      summary.total++;
      summary[result.action] = (summary[result.action] || 0) + 1;
    }
    return summary;
  }
}
