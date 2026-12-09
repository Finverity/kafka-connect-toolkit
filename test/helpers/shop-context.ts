import { vi } from 'vitest';
import { ConfigurationManager } from '../../src/config/configuration-manager.js';
import { buildExpectedConnectors } from '../../src/processors/expected-connectors.js';
import type { ConnectorProperties, ConnectorStatus, Credentials, ExtendedConfig } from '../../src/types.js';
import { SHOP_CONFIG, SHOP_TEMPLATE_VARIABLES } from './env.js';

export const SHOP_CREDENTIALS: Credentials = {
  application: { project_name: 'shop', kafka_url: 'kafka:9092' },
  databases: {},
};

/** The shop fixture, loaded and extended with credentials as the application does. */
export const loadShopConfig = (credentials: Credentials = SHOP_CREDENTIALS): ExtendedConfig => {
  const manager = new ConfigurationManager();
  return manager.extend(manager.load(SHOP_CONFIG, SHOP_TEMPLATE_VARIABLES), credentials);
};

export const SHOP_SOURCE_NAMES = ['shop-source-orders_service-all-events', 'shop-source-customers_service-all-events'];

export const SHOP_SINK_NAMES = [
  'shop-sink-orders-from-orders_service-to-billing_service',
  'shop-sink-customer-replicas-from-customers_service-to-orders_service',
  'shop-sink-addresses-from-customers_service-to-billing_service',
];

/** Registered-connector map of a cluster that already runs exactly the shop configuration. */
export const convergedShopConnectors = (
  state = 'RUNNING',
): Record<string, { config: ConnectorProperties; status: ConnectorStatus | null }> =>
  Object.fromEntries(
    buildExpectedConnectors(loadShopConfig(), 'shop', SHOP_CREDENTIALS).map(({ name, config }) => [
      name,
      { config: { ...config, name }, status: { connector: { state }, tasks: [{ id: 0, state }] } },
    ]),
  );

/** Runs `work` with fake timers, so throttling sleeps cost nothing. */
export const withFakeTimers = async <T>(work: () => Promise<T>): Promise<T> => {
  vi.useFakeTimers();
  try {
    const pending = work();
    await vi.runAllTimersAsync();
    return await pending;
  } finally {
    vi.useRealTimers();
  }
};
