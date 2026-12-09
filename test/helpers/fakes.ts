import { vi } from 'vitest';
import type { EnvironmentInfo } from '../../src/environment/environment-detector.js';
import type { OperationArgs, OperationContext } from '../../src/operations/operation.js';
import type { KafkaConnectService } from '../../src/services/kafka-connect-service.js';
import type { ConnectorDetails, ConnectorStatus, Credentials, ExtendedConfig } from '../../src/types.js';

export const TEST_ENVIRONMENT: EnvironmentInfo = {
  nodeEnv: 'test',
  isLocal: true,
  isAws: false,
  name: 'test',
  type: 'kafka-connect',
};

export const connectorStatus = (state: string): ConnectorStatus => ({
  connector: { state },
  tasks: [{ id: 0, state }],
});

/**
 * An in-memory Kafka Connect: `connectors` maps a name to its details. Every method is a vi.fn
 * recording calls; writes update the map.
 */
export const fakeConnectorService = (connectors: Record<string, Omit<ConnectorDetails, 'name'>> = {}) => {
  const state = new Map(Object.entries(connectors).map(([name, details]) => [name, { name, ...details }]));
  const service = {
    getExistingConnectors: vi.fn(async () => [...state.keys()]),
    getConnectorDetails: vi.fn(async (name: string) => {
      const details = state.get(name);
      if (!details) throw new Error(`no ${name}`);
      return details;
    }),
    getConnectorStatus: vi.fn(async (name: string) => state.get(name)?.status ?? null),
    getAllConnectorsStatus: vi.fn(async () => Object.fromEntries([...state].map(([name, d]) => [name, d.status]))),
    createConnector: vi.fn(async ({ name, config }: { name: string; config: Record<string, string> }) => {
      state.set(name, { name, config, status: connectorStatus('RUNNING') });
    }),
    updateConnector: vi.fn(async (name: string, config: Record<string, string>) => {
      const existing = state.get(name);
      state.set(name, { name, config, status: existing?.status ?? null });
    }),
    deleteConnector: vi.fn(async (name: string) => {
      state.delete(name);
      return true;
    }),
    pauseConnector: vi.fn(async () => true),
    resumeConnector: vi.fn(async () => true),
    waitForConnectorState: vi.fn(async () => true),
    waitForConnectorsState: vi.fn(
      async (names: string[]): Promise<{ reached: string[]; notReached: Array<{ name: string; state: string }> }> => ({
        reached: names,
        notReached: [],
      }),
    ),
  };
  return { service, connectorService: service as unknown as KafkaConnectService, state };
};

export const operationContext = (
  connectorService: KafkaConnectService,
  overrides: {
    config?: Partial<ExtendedConfig>;
    credentials?: Credentials;
    args?: Partial<OperationArgs>;
  } = {},
): OperationContext => ({
  connectorService,
  config: {
    kafka_connect: { kafka_connect_url: 'http://connect:8083' },
    connectors: {},
    applicationCredentials: { project_name: 'shop' },
    project_name: 'shop',
    ...overrides.config,
  } as ExtendedConfig,
  credentials: overrides.credentials ?? { application: { project_name: 'shop' }, databases: {} },
  environment: TEST_ENVIRONMENT,
  args: { operation: 'sync', configFile: 'config.yaml', debug: false, ...overrides.args },
});
