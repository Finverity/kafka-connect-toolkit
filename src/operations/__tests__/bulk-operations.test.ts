import { describe, expect, it, vi } from 'vitest';
import { applyToAllConnectors, countAction } from '../bulk-connector-operation.js';
import { InitOperation } from '../init-operation.js';
import { RemoveAllOperation } from '../remove-all-operation.js';
import { StatusOperation } from '../status-operation.js';
import { StopAllOperation } from '../stop-all-operation.js';
import { logger } from '../../logger/logger.js';
import { connectorStatus, fakeConnectorService, operationContext } from '../../../test/helpers/fakes.js';
import {
  SHOP_CREDENTIALS,
  SHOP_SINK_NAMES,
  SHOP_SOURCE_NAMES,
  loadShopConfig,
  withFakeTimers,
} from '../../../test/helpers/shop-context.js';

logger.level = 'silent';

const registered = (state = 'RUNNING') => ({ config: {}, status: connectorStatus(state) });

describe('applyToAllConnectors', () => {
  it('records success and failure per connector and pauses between them', async () => {
    const mockApply = vi.fn(async (name: string) => {
      if (name === 'b') throw new Error('nope');
    });

    const actual = await withFakeTimers(() =>
      applyToAllConnectors(['a', 'b'], { verb: 'poke', doneAction: 'poked', apply: mockApply, pauseMs: 10 }),
    );

    expect(actual).toEqual({ a: { action: 'poked' }, b: { action: 'failed', error: 'nope' } });
    expect(countAction(actual, 'poked')).toBe(1);
    expect(countAction(actual, 'failed')).toBe(1);
  });

  it('turns a non-Error rejection into its string', async () => {
    const actual = await applyToAllConnectors(['a'], {
      verb: 'poke',
      doneAction: 'poked',
      apply: () => Promise.reject(new Error('x').message),
    });

    expect(actual).toEqual({ a: { action: 'failed', error: 'x' } });
  });
});

describe('StopAllOperation', () => {
  it('pauses every connector', async () => {
    const { service, connectorService } = fakeConnectorService({ a: registered(), b: registered() });
    service.pauseConnector.mockImplementation(async (name?: unknown) => {
      if (name === 'b') throw new Error('409');
      return true;
    });

    const actual = await new StopAllOperation().execute(operationContext(connectorService));

    expect(actual).toMatchObject({
      operation: 'stopAll',
      total_stopped: 1,
      failed: 1,
      environment: 'test',
      results: { a: { action: 'stopped' }, b: { action: 'failed', error: '409' } },
    });
  });

  it('does nothing on an empty cluster', async () => {
    const { connectorService } = fakeConnectorService();

    expect(await new StopAllOperation().execute(operationContext(connectorService))).toEqual({
      operation: 'stopAll',
      total_stopped: 0,
      details: [],
      environment: 'test',
    });
  });
});

describe('RemoveAllOperation', () => {
  it('deletes every connector, managed or not', async () => {
    const { service, connectorService, state } = fakeConnectorService({ 'shop-a': registered(), other: registered() });

    const actual = await new RemoveAllOperation().execute(operationContext(connectorService));

    expect(actual).toMatchObject({ operation: 'removeAll', total_removed: 2, failed: 0 });
    expect(service.deleteConnector.mock.calls.map(([name]) => name)).toEqual(['shop-a', 'other']);
    expect(state.size).toBe(0);
  });

  it('does nothing on an empty cluster', async () => {
    const { connectorService } = fakeConnectorService();

    expect(await new RemoveAllOperation().execute(operationContext(connectorService))).toMatchObject({
      total_removed: 0,
      details: [],
    });
  });
});

describe('StatusOperation', () => {
  it('reports every connector status, including unreadable ones', async () => {
    const { service, connectorService } = fakeConnectorService();
    const inputStatuses = {
      a: connectorStatus('RUNNING'),
      b: { error: 'timeout' },
      c: null,
      d: { connector: { state: 'PAUSED' } },
    };
    service.getAllConnectorsStatus.mockResolvedValue(inputStatuses as never);
    const mockError = vi.spyOn(logger, 'error');
    const mockInfo = vi.spyOn(logger, 'info');

    const actual = await new StatusOperation().execute(operationContext(connectorService));

    expect(actual).toEqual({ operation: 'status', total_connectors: 4, statuses: inputStatuses, environment: 'test' });
    expect(mockError).toHaveBeenCalledWith('%s: ERROR - %s', 'b', 'timeout');
    expect(mockInfo).toHaveBeenCalledWith('%s: %s (Tasks: %s)', 'a', 'RUNNING', 'RUNNING');
    expect(mockInfo).toHaveBeenCalledWith('%s: %s (Tasks: %s)', 'c', 'UNKNOWN', '');
    expect(mockInfo).toHaveBeenCalledWith('%s: %s (Tasks: %s)', 'd', 'PAUSED', '');
  });
});

describe('InitOperation', () => {
  it('creates the connectors Connect lacks and leaves the others alone', async () => {
    const { service, connectorService } = fakeConnectorService({ [SHOP_SOURCE_NAMES[0]]: registered() });

    const actual = await new InitOperation().execute(
      operationContext(connectorService, { config: loadShopConfig(), credentials: SHOP_CREDENTIALS }),
    );

    expect(actual.operation).toBe('init');
    expect(actual.summary).toEqual({ total: 5, created: 4, unchanged: 1, failed: 0, skipped: 0 });
    expect(service.createConnector.mock.calls.map(([definition]) => definition.name)).toEqual([
      SHOP_SOURCE_NAMES[1],
      ...SHOP_SINK_NAMES,
    ]);
  });

  it('counts failures and unknown actions', () => {
    const actual = new InitOperation().createSummary({ a: { action: 'failed' }, b: { action: 'odd' } });

    expect(actual).toEqual({ total: 2, created: 0, unchanged: 0, failed: 1, skipped: 0, odd: 1 });
  });
});
