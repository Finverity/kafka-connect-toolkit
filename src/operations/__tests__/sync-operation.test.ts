import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import { SyncOperation, maskIfSecret, type SyncResults } from '../sync-operation.js';
import { CONNECTOR_STATE } from '../../config/constants.js';
import { logger } from '../../logger/logger.js';
import { DatabaseSnapshotSignaler } from '../../services/database-snapshot-signaler.js';
import type { ExpectedConnector } from '../../processors/expected-connectors.js';
import type { SinkConnectorEntry } from '../../processors/connector-processor.js';
import type { ConnectorDetails } from '../../types.js';
import { isolateEnv } from '../../../test/helpers/env.js';
import { connectorStatus, fakeConnectorService, operationContext } from '../../../test/helpers/fakes.js';
import {
  SHOP_CREDENTIALS,
  SHOP_SINK_NAMES,
  SHOP_SOURCE_NAMES,
  convergedShopConnectors,
  loadShopConfig,
  withFakeTimers,
} from '../../../test/helpers/shop-context.js';

logger.level = 'silent';

const expectedConnector = (name: string, config: Record<string, string> = { 'tasks.max': '1' }): ExpectedConnector => ({
  type: 'source',
  name,
  config,
  fullConfig: {
    type: 'source',
    serviceName: 's',
    serviceConfig: { db_name: 'd' },
    connectorConfig: { name, config },
    resultKey: 's',
  },
});

const sinkConnector = (name: string, serviceName: string, sourceTable: string): ExpectedConnector => ({
  type: 'sink',
  name,
  config: { 'tasks.max': '1' },
  fullConfig: {
    type: 'sink',
    serviceName,
    dataShareName: 'share',
    dataShare: { source_table: sourceTable, target_database: 't' },
    connectorConfig: { name, config: {} },
    resultKey: name,
  } satisfies SinkConnectorEntry,
});

const emptyResults = (): SyncResults => ({ connectorResults: {}, snapshotResults: { triggered: [], skipped: [] } });

describe('SyncOperation', () => {
  let restoreEnv: () => void;
  let signaler: DatabaseSnapshotSignaler;
  let mockSendSignal: ReturnType<typeof vi.fn>;

  beforeEach(() => {
    restoreEnv = isolateEnv();
    signaler = new DatabaseSnapshotSignaler();
    mockSendSignal = vi.fn().mockResolvedValue('signal-1');
    signaler.sendSnapshotSignal = mockSendSignal;
  });

  afterEach(() => restoreEnv());

  describe('execute', () => {
    it('creates every connector on an empty cluster, without signalling for sinks whose source is new', async () => {
      const { service, connectorService } = fakeConnectorService();
      const operation = new SyncOperation(signaler);

      const actual = await withFakeTimers(() =>
        operation.execute(
          operationContext(connectorService, { config: loadShopConfig(), credentials: SHOP_CREDENTIALS }),
        ),
      );

      expect(actual.operation).toBe('sync');
      expect(actual.exitCode).toBe(0);
      expect(actual.summary).toEqual({
        total: 5,
        created: 5,
        updated: 0,
        removed: 0,
        unchanged: 0,
        failed: 0,
        snapshots: { triggered: 0, skipped: 3 },
      });
      expect(service.createConnector.mock.calls.map(([definition]) => definition.name)).toEqual([
        ...SHOP_SOURCE_NAMES,
        ...SHOP_SINK_NAMES,
      ]);
      expect(mockSendSignal).not.toHaveBeenCalled();
      expect((actual.snapshotSummary as SyncResults['snapshotResults']).skipped[0].reason).toBe(
        "Source connector shop-source-orders_service-all-events doesn't exist (will auto-snapshot)",
      );
    });

    it('leaves a converged cluster alone', async () => {
      const { service, connectorService } = fakeConnectorService(convergedShopConnectors());

      const actual = await withFakeTimers(() =>
        new SyncOperation(signaler).execute(
          operationContext(connectorService, { config: loadShopConfig(), credentials: SHOP_CREDENTIALS }),
        ),
      );

      expect(actual.summary).toMatchObject({ total: 5, unchanged: 5 });
      expect(service.createConnector).not.toHaveBeenCalled();
      expect(service.updateConnector).not.toHaveBeenCalled();
      expect(service.deleteConnector).not.toHaveBeenCalled();
    });

    it('skips a connector whose details cannot be read', async () => {
      const { service, connectorService } = fakeConnectorService(convergedShopConnectors());
      service.getConnectorDetails.mockRejectedValueOnce(new Error('timeout'));

      const actual = await withFakeTimers(() =>
        new SyncOperation(signaler).execute(
          operationContext(connectorService, { config: loadShopConfig(), credentials: SHOP_CREDENTIALS }),
        ),
      );

      // The unreadable connector looks missing, so sync creates it again (Connect answers 409 in reality).
      expect(actual.summary).toMatchObject({ created: 1, unchanged: 4 });
    });

    describe('plan (dry run)', () => {
      it('reports drift with exit code 1 and writes nothing', async () => {
        const inputConnectors = convergedShopConnectors();
        inputConnectors[SHOP_SOURCE_NAMES[0]].config['snapshot.mode'] = 'initial';
        inputConnectors['shop-sink-legacy'] = { config: {}, status: connectorStatus('RUNNING') };
        delete inputConnectors[SHOP_SINK_NAMES[0]];
        const { service, connectorService } = fakeConnectorService(inputConnectors);

        const actual = await withFakeTimers(() =>
          new SyncOperation(signaler).execute(
            operationContext(connectorService, {
              config: loadShopConfig(),
              credentials: SHOP_CREDENTIALS,
              args: { operation: 'plan' },
            }),
          ),
        );

        expect(actual.operation).toBe('plan');
        expect(actual.exitCode).toBe(1);
        expect(actual.summary).toMatchObject({ created: 1, updated: 1, removed: 1, unchanged: 3 });
        expect(service.createConnector).not.toHaveBeenCalled();
        expect(service.updateConnector).not.toHaveBeenCalled();
        expect(service.deleteConnector).not.toHaveBeenCalled();
        expect(mockSendSignal).not.toHaveBeenCalled();
      });

      it('exits 0 when the cluster is converged, also through sync --dry-run', async () => {
        const { connectorService } = fakeConnectorService(convergedShopConnectors());

        const actual = await withFakeTimers(() =>
          new SyncOperation(signaler).execute(
            operationContext(connectorService, {
              config: loadShopConfig(),
              credentials: SHOP_CREDENTIALS,
              args: { operation: 'sync', dryRun: true },
            }),
          ),
        );

        expect(actual.operation).toBe('plan');
        expect(actual.exitCode).toBe(0);
      });
    });

    describe('prune', () => {
      const runWithPrune = async (prune?: 'project' | 'all' | 'none') => {
        const inputConnectors = {
          ...convergedShopConnectors(),
          'shop-sink-retired': { config: {}, status: connectorStatus('RUNNING') },
          'other-team-connector': { config: {}, status: connectorStatus('RUNNING') },
        };
        const { service, connectorService } = fakeConnectorService(inputConnectors);
        const actual = await withFakeTimers(() =>
          new SyncOperation(signaler).execute(
            operationContext(connectorService, {
              config: loadShopConfig(),
              credentials: SHOP_CREDENTIALS,
              args: { operation: 'sync', prune },
            }),
          ),
        );
        return { actual, deleted: service.deleteConnector.mock.calls.map(([name]) => name) };
      };

      it('removes only the connectors of the project by default', async () => {
        const { actual, deleted } = await runWithPrune();

        expect(deleted).toEqual(['shop-sink-retired']);
        expect(actual.summary).toMatchObject({ removed: 1 });
      });

      it('removes every unmanaged connector with prune=all', async () => {
        expect((await runWithPrune('all')).deleted).toEqual(['shop-sink-retired', 'other-team-connector']);
      });

      it('removes nothing with prune=none', async () => {
        expect((await runWithPrune('none')).deleted).toEqual([]);
      });
    });

    it('updates a changed sink and signals a snapshot of the columns it gains', async () => {
      const inputConnectors = convergedShopConnectors();
      const sinkName = SHOP_SINK_NAMES[0];
      inputConnectors[sinkName].config['fields.whitelist'] = 'id,customer_id';
      const { service, connectorService } = fakeConnectorService(inputConnectors);

      const actual = await withFakeTimers(() =>
        new SyncOperation(signaler).execute(
          operationContext(connectorService, { config: loadShopConfig(), credentials: SHOP_CREDENTIALS }),
        ),
      );

      expect(service.updateConnector).toHaveBeenCalledWith(
        sinkName,
        expect.objectContaining({ 'fields.whitelist': 'id,customer_id,total,status,deleted_at' }),
      );
      expect(mockSendSignal).toHaveBeenCalledWith(
        'orders_service',
        ['orders'],
        expect.objectContaining({ name: 'shop-source-orders_service-all-events' }),
        'public',
      );
      expect(actual.snapshotSummary).toMatchObject({
        triggered: [
          {
            connector: sinkName,
            service: 'orders_service',
            table: 'orders',
            reason: 'New columns added: total, status, deleted_at',
            signalId: 'signal-1',
            method: 'database',
          },
        ],
      });
    });

    it('updates a changed sink without a snapshot when it gains no column', async () => {
      const inputConnectors = convergedShopConnectors();
      inputConnectors[SHOP_SINK_NAMES[0]].config['batch.size'] = '999';
      const { service, connectorService } = fakeConnectorService(inputConnectors);

      await withFakeTimers(() =>
        new SyncOperation(signaler).execute(
          operationContext(connectorService, { config: loadShopConfig(), credentials: SHOP_CREDENTIALS }),
        ),
      );

      expect(service.updateConnector).toHaveBeenCalledTimes(1);
      expect(mockSendSignal).not.toHaveBeenCalled();
    });

    it('signals a new sink when its source connector is already registered', async () => {
      const inputConnectors = convergedShopConnectors();
      delete inputConnectors[SHOP_SINK_NAMES[1]];
      const { connectorService } = fakeConnectorService(inputConnectors);

      const actual = await withFakeTimers(() =>
        new SyncOperation(signaler).execute(
          operationContext(connectorService, { config: loadShopConfig(), credentials: SHOP_CREDENTIALS }),
        ),
      );

      expect(mockSendSignal).toHaveBeenCalledWith('customers_service', ['customers'], expect.anything(), 'public');
      expect(actual.snapshotSummary).toMatchObject({ triggered: [{ reason: 'New sink connector created' }] });
    });
  });

  describe('updateConnector', () => {
    it('does not wait for RUNNING when the connector was paused by stopAll — it cannot leave PAUSED before resumeAll', async () => {
      const { service, connectorService } = fakeConnectorService();
      const inputExisting: ConnectorDetails = {
        name: 'c1',
        config: {},
        status: connectorStatus(CONNECTOR_STATE.PAUSED),
      };

      const actual = await new SyncOperation().updateConnector(
        connectorService,
        expectedConnector('c1'),
        inputExisting,
      );

      expect(actual).toEqual({ action: 'updated', connector_name: 'c1' });
      expect(service.updateConnector).toHaveBeenCalledWith('c1', { 'tasks.max': '1' });
      expect(service.waitForConnectorState).not.toHaveBeenCalled();
    });

    it('still waits for RUNNING when the connector was running before the update', async () => {
      const { service, connectorService } = fakeConnectorService();
      const inputExisting: ConnectorDetails = {
        name: 'c1',
        config: {},
        status: connectorStatus(CONNECTOR_STATE.RUNNING),
      };

      await new SyncOperation().updateConnector(connectorService, expectedConnector('c1'), inputExisting);

      expect(service.waitForConnectorState).toHaveBeenCalledWith('c1', CONNECTOR_STATE.RUNNING, 30_000);
    });

    it('waits for RUNNING when the pre-update status is unknown', async () => {
      const { service, connectorService } = fakeConnectorService();

      await new SyncOperation().updateConnector(connectorService, expectedConnector('c1'), {
        name: 'c1',
        config: {},
        status: null,
      });

      expect(service.waitForConnectorState).toHaveBeenCalledWith('c1', CONNECTOR_STATE.RUNNING, 30_000);
    });

    it('reports a failed update without waiting', async () => {
      const { service, connectorService } = fakeConnectorService();
      service.updateConnector.mockRejectedValue(new Error('409 Conflict'));

      const actual = await new SyncOperation().updateConnector(connectorService, expectedConnector('c1'), {
        name: 'c1',
        config: {},
        status: connectorStatus(CONNECTOR_STATE.RUNNING),
      });

      expect(actual).toEqual({ action: 'failed', error: '409 Conflict', connector_name: 'c1' });
      expect(service.waitForConnectorState).not.toHaveBeenCalled();
    });

    it('survives a wait that throws', async () => {
      const { service, connectorService } = fakeConnectorService();
      service.waitForConnectorState.mockRejectedValue(new Error('boom'));

      const actual = await new SyncOperation().updateConnector(connectorService, expectedConnector('c1'), {
        name: 'c1',
        config: {},
        status: null,
      });

      expect(actual.action).toBe('updated');
    });
  });

  describe('createConnector and removeConnector', () => {
    it('waits for RUNNING — a freshly created connector is never paused', async () => {
      const { service, connectorService } = fakeConnectorService();

      const actual = await new SyncOperation().createConnector(connectorService, expectedConnector('c1'));

      expect(actual).toEqual({ action: 'created', connector_name: 'c1' });
      expect(service.waitForConnectorState).toHaveBeenCalledWith('c1', CONNECTOR_STATE.RUNNING, 30_000);
    });

    it('reports failed writes', async () => {
      const { service, connectorService } = fakeConnectorService();
      service.createConnector.mockRejectedValue(new Error('400'));
      service.deleteConnector.mockRejectedValue(new Error('500'));
      const operation = new SyncOperation();

      expect(await operation.createConnector(connectorService, expectedConnector('c1'))).toEqual({
        action: 'failed',
        error: '400',
        connector_name: 'c1',
      });
      expect(await operation.removeConnector(connectorService, 'c1')).toEqual({
        action: 'failed',
        error: '500',
        connector_name: 'c1',
      });
    });
  });

  describe('performSync', () => {
    it('hands the existing connector (with its pre-sync status) to the update so a paused connector is not waited on', async () => {
      const { service, connectorService } = fakeConnectorService();
      const inputExisting: ConnectorDetails[] = [
        { name: 'c1', config: { 'tasks.max': '1', a: '1' }, status: connectorStatus(CONNECTOR_STATE.PAUSED) },
      ];

      const actual = await withFakeTimers(() =>
        new SyncOperation().performSync(connectorService, inputExisting, [expectedConnector('c1')]),
      );

      expect(actual.connectorResults).toEqual({ c1: { action: 'updated', connector_name: 'c1' } });
      expect(service.waitForConnectorState).not.toHaveBeenCalled();
    });

    it('leaves an unchanged connector alone', async () => {
      const { service, connectorService } = fakeConnectorService();
      const inputExisting: ConnectorDetails[] = [
        { name: 'c1', config: { 'tasks.max': '1' }, status: connectorStatus(CONNECTOR_STATE.PAUSED) },
      ];

      const actual = await new SyncOperation().performSync(connectorService, inputExisting, [expectedConnector('c1')]);

      expect(actual.connectorResults).toEqual({ c1: { action: 'unchanged', connector_name: 'c1' } });
      expect(service.updateConnector).not.toHaveBeenCalled();
    });

    it('signals the snapshot of a new sink in the schema the source connector reads, from the credentials', async () => {
      const { connectorService } = fakeConnectorService();
      const operation = new SyncOperation(signaler);
      Object.assign(operation as unknown as Record<string, unknown>, {
        projectName: 'p',
        connectors: { customers_service: { db_name: 'customers_db' } },
        credentials: {
          application: { project_name: 'p' },
          databases: { customers_db: { db_schema: 'customers_schema' } },
        },
      });
      const inputSource: ConnectorDetails = {
        name: 'p-source-customers_service-all-events',
        config: { 'tasks.max': '1' },
        status: null,
      };

      const actual = await withFakeTimers(() =>
        operation.performSync(
          connectorService,
          [inputSource],
          [sinkConnector('customers-to-orders', 'customers_service', 'customers')],
        ),
      );

      expect(mockSendSignal).toHaveBeenCalledWith('customers_service', ['customers'], inputSource, 'customers_schema');
      expect(actual.snapshotResults.triggered).toHaveLength(1);
    });
  });

  describe('signalSnapshot', () => {
    it('reports a failed signal as skipped', async () => {
      mockSendSignal.mockRejectedValue(new Error('permission denied'));
      const inputResults = emptyResults();
      const operation = new SyncOperation(signaler);

      await operation.signalSnapshot(sinkConnector('s', 'svc', 't'), 'why', inputResults, [
        { name: `${operation.getSourceConnectorName('svc')}`, config: { a: '1' }, status: null },
      ]);

      expect(inputResults.snapshotResults.skipped).toEqual([
        { connector: 's', reason: 'Database signaling failed: permission denied' },
      ]);
    });

    it('hands null to the signaler when the source connector has no readable configuration', async () => {
      const inputResults = emptyResults();
      const operation = new SyncOperation(signaler);
      const inputSource: ConnectorDetails = {
        name: operation.getSourceConnectorName('svc'),
        config: null,
        status: null,
      };

      await operation.signalSnapshot(sinkConnector('s', 'svc', 't'), 'why', inputResults, [inputSource]);

      expect(mockSendSignal).toHaveBeenCalledWith('svc', ['t'], null, 'public');
    });

    it('skips when the sink names no source service or table', async () => {
      const inputResults = emptyResults();

      await new SyncOperation(signaler).signalSnapshot(expectedConnector('src'), 'why', inputResults, []);

      expect(inputResults.snapshotResults.skipped).toEqual([
        { connector: 'src', reason: 'Could not determine source service or table name from configuration' },
      ]);
    });
  });

  describe('configurationChanged', () => {
    const operation = new SyncOperation();

    it('ignores name, connector.class and key order', () => {
      expect(
        operation.configurationChanged(
          { name: 'c', 'connector.class': 'x', b: '2', a: '1' },
          { a: '1', b: '2', 'connector.class': 'y' },
        ),
      ).toBe(false);
    });

    it('sees a changed, added or removed key', () => {
      expect(operation.configurationChanged({ a: '1' }, { a: '2' })).toBe(true);
      expect(operation.configurationChanged({ a: '1' }, { a: '1', b: '2' })).toBe(true);
      expect(operation.configurationChanged(null, { a: '1' })).toBe(true);
    });

    it('treats a configuration that cannot be compared as changed', () => {
      const inputCircular: Record<string, unknown> = {};
      inputCircular.self = inputCircular;

      expect(operation.configurationChanged(inputCircular as Record<string, string>, { a: '1' })).toBe(true);
    });
  });

  describe('isPrunable', () => {
    it('defaults to the project prefix', () => {
      const operation = new SyncOperation();
      (operation as unknown as { projectName: string }).projectName = 'shop';

      expect(operation.isPrunable('shop-sink-x')).toBe(true);
      expect(operation.isPrunable('shopping-sink-x')).toBe(false);
    });
  });

  it('logs the masked diff of an update in a plan', async () => {
    const inputConnectors = convergedShopConnectors();
    inputConnectors[SHOP_SOURCE_NAMES[0]].config['database.password'] = 'old';
    const { connectorService } = fakeConnectorService(inputConnectors);
    const mockInfo = vi.spyOn(logger, 'info');

    await withFakeTimers(() =>
      new SyncOperation(signaler).execute(
        operationContext(connectorService, {
          config: loadShopConfig(),
          credentials: SHOP_CREDENTIALS,
          args: { operation: 'plan' },
        }),
      ),
    );

    expect(mockInfo).toHaveBeenCalledWith('    database.password: **** → ****');
  });
});

describe('maskIfSecret', () => {
  it('masks password, secret and JAAS values and marks missing ones', () => {
    expect(maskIfSecret('connection.password', 'pw')).toBe('****');
    expect(maskIfSecret('client.secret', 's')).toBe('****');
    expect(maskIfSecret('producer.override.sasl.jaas.config', 'x')).toBe('****');
    expect(maskIfSecret('tasks.max', '1')).toBe('1');
    expect(maskIfSecret('tasks.max', undefined)).toBe('∅');
  });
});
