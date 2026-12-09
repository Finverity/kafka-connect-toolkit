import { afterEach, beforeEach, describe, expect, it } from 'vitest';
import { ConnectorProcessorFactory } from '../connector-processor-factory.js';
import { buildExpectedConnectors } from '../expected-connectors.js';
import { SinkConnectorProcessor } from '../sink-connector-processor.js';
import { SourceConnectorProcessor } from '../source-connector-processor.js';
import { logger } from '../../logger/logger.js';
import type { ServiceConfig } from '../../types.js';
import { isolateEnv } from '../../../test/helpers/env.js';
import { connectorStatus, fakeConnectorService } from '../../../test/helpers/fakes.js';
import {
  SHOP_CREDENTIALS,
  SHOP_SINK_NAMES,
  SHOP_SOURCE_NAMES,
  loadShopConfig,
} from '../../../test/helpers/shop-context.js';

logger.level = 'silent';

describe('connector processors', () => {
  let restoreEnv: () => void;

  beforeEach(() => {
    restoreEnv = isolateEnv();
  });

  afterEach(() => restoreEnv());

  const processAll = async (registered: string[]) => {
    const config = loadShopConfig();
    const fake = fakeConnectorService(
      Object.fromEntries(registered.map((name) => [name, { config: {}, status: connectorStatus('RUNNING') }])),
    );
    const processors = ConnectorProcessorFactory.createProcessors(fake.connectorService, SHOP_CREDENTIALS.application);
    const sourceResults = await processors.source.process(config.connectors, 'shop', config.kafka_connect);
    const sinkResults = await processors.sink.process(config.connectors, 'shop', config.kafka_connect);
    return { ...fake, sourceResults, sinkResults };
  };

  it('creates the connectors Connect lacks, keyed by service for sources and by name for sinks', async () => {
    const { sourceResults, sinkResults, service } = await processAll([SHOP_SOURCE_NAMES[1], SHOP_SINK_NAMES[0]]);

    expect(sourceResults).toEqual({
      orders_service: { action: 'created', connector_name: SHOP_SOURCE_NAMES[0] },
      customers_service: { action: 'unchanged', connector_name: SHOP_SOURCE_NAMES[1] },
    });
    expect(sinkResults).toEqual({
      [SHOP_SINK_NAMES[0]]: { action: 'unchanged', connector_name: SHOP_SINK_NAMES[0] },
      [SHOP_SINK_NAMES[1]]: { action: 'created', connector_name: SHOP_SINK_NAMES[1] },
      [SHOP_SINK_NAMES[2]]: { action: 'created', connector_name: SHOP_SINK_NAMES[2] },
    });
    expect(service.waitForConnectorState).toHaveBeenCalledWith(SHOP_SOURCE_NAMES[0], 'RUNNING', 30_000);
  });

  it('treats a failed status lookup as a missing connector', async () => {
    const { service, connectorService } = fakeConnectorService();
    service.getConnectorStatus.mockRejectedValue(new Error('timeout'));
    const processor = new SourceConnectorProcessor(connectorService);

    expect(await processor.getConnectorStatus('x')).toBeNull();
  });

  it('records a failed creation and survives a wait timeout', async () => {
    const { service, connectorService } = fakeConnectorService();
    const processor = new SourceConnectorProcessor(connectorService);
    service.createConnector.mockRejectedValueOnce(new Error('400 bad config'));
    service.waitForConnectorState.mockRejectedValue(new Error('timeout'));

    await processor.createConnector({ name: 'a', config: {} }, 'a-key');
    await processor.createConnector({ name: 'b', config: {} }, 'b-key');

    expect(processor.results).toEqual({
      'a-key': { action: 'failed', error: '400 bad config' },
      'b-key': { action: 'created', connector_name: 'b' },
    });
  });

  it('reports an invalid sink as skipped', async () => {
    const { connectorService } = fakeConnectorService();
    const processor = new SinkConnectorProcessor(connectorService);
    const inputConnectors: Record<string, ServiceConfig> = {
      orders_service: {
        db_name: 'orders_db',
        connector_name: 'c',
        tables: ['orders'],
        data_sharing: { broken: { source_table: 'orders', target_database: 'nowhere_service', columns: ['id'] } },
      },
    };

    const actual = await processor.process(inputConnectors, 'shop', {});

    expect(Object.values(actual)).toEqual([expect.objectContaining({ action: 'skipped' })]);
    expect(Object.keys(actual)).toEqual(['orders_service-sink-nowhere_service']);
  });

  it('throws when a processor without a Kafka Connect service must call it', async () => {
    const processor = new SourceConnectorProcessor(null);

    await processor.createConnector({ name: 'a', config: {} }, 'a');

    expect(processor.results.a).toEqual({
      action: 'failed',
      error: 'This processor was created without a Kafka Connect service',
    });
  });

  it('builds the expected connectors without calling Kafka Connect, sinks that cannot be built left out', () => {
    const inputConfig = loadShopConfig();
    inputConfig.connectors.orders_service.data_sharing = {
      ...inputConfig.connectors.orders_service.data_sharing,
      broken: { source_table: 'orders', target_database: 'nowhere_service', columns: ['id'] },
    };

    const actual = buildExpectedConnectors(inputConfig, 'shop', SHOP_CREDENTIALS);

    expect(actual.map(({ type, name }) => `${type}:${name}`)).toEqual([
      ...SHOP_SOURCE_NAMES.map((name) => `source:${name}`),
      ...SHOP_SINK_NAMES.map((name) => `sink:${name}`),
    ]);
    expect(actual[2].fullConfig).toMatchObject({
      type: 'sink',
      serviceName: 'orders_service',
      dataShare: { source_table: 'orders' },
    });
  });
});
