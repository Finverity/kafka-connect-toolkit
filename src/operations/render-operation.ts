import { buildExpectedConnectors } from '../processors/expected-connectors.js';
import { maskIfSecret } from './sync-operation.js';
import { Operation, type OperationContext, type OperationResult } from './operation.js';
import type { ConnectorProperties } from '../types.js';

export type RenderWriter = (text: string) => void;

const writeToStdout: RenderWriter = (text) => {
  process.stdout.write(text);
};

/**
 * Prints every connector the configuration defines, as the JSON sent to Kafka Connect, without
 * contacting Kafka Connect. Secrets are masked unless `--show-secrets`.
 */
export class RenderOperation extends Operation {
  constructor(private readonly write: RenderWriter = writeToStdout) {
    super();
  }

  async execute({ config, credentials, args }: OperationContext): Promise<OperationResult> {
    const connectors = buildExpectedConnectors(config, this.getProjectName(config), credentials).map(
      ({ name, config: properties }) => ({
        name,
        config: args.showSecrets ? properties : maskSecrets(properties),
      }),
    );
    this.write(`${JSON.stringify(connectors, null, 2)}\n`);
    return { operation: 'render', total_connectors: connectors.length };
  }
}

const maskSecrets = (properties: ConnectorProperties): ConnectorProperties =>
  Object.fromEntries(Object.entries(properties).map(([key, value]) => [key, maskIfSecret(key, value)]));
