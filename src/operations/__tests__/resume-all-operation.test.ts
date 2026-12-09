import { beforeEach, describe, expect, it } from 'vitest';
import { RESUME_HEALTH_CHECK_BUDGET_MS, ResumeAllOperation } from '../resume-all-operation.js';
import { CONNECTOR_STATE } from '../../config/constants.js';
import { logger } from '../../logger/logger.js';
import { connectorStatus, fakeConnectorService, operationContext } from '../../../test/helpers/fakes.js';
import { withFakeTimers } from '../../../test/helpers/shop-context.js';

logger.level = 'silent';

const running = { config: {}, status: connectorStatus('PAUSED') };

describe('ResumeAllOperation', () => {
  let operation: ResumeAllOperation;

  beforeEach(() => {
    operation = new ResumeAllOperation();
  });

  it('verifies that every resumed connector comes back RUNNING and reports the stragglers instead of failing', async () => {
    const { service, connectorService } = fakeConnectorService({ a: running, b: running });
    const mockHealth = { reached: ['a'], notReached: [{ name: 'b', state: 'connector=RUNNING tasks=[0:FAILED]' }] };
    service.waitForConnectorsState.mockResolvedValue(mockHealth);

    const actual = await withFakeTimers(() => operation.execute(operationContext(connectorService)));

    expect(actual).toMatchObject({
      operation: 'resumeAll',
      total_resumed: 2,
      failed: 0,
      not_running: mockHealth.notReached,
    });
    expect(service.waitForConnectorsState).toHaveBeenCalledWith(
      ['a', 'b'],
      CONNECTOR_STATE.RUNNING,
      RESUME_HEALTH_CHECK_BUDGET_MS,
    );
  });

  it('only health-checks the connectors that were actually resumed', async () => {
    const { service, connectorService } = fakeConnectorService({ a: running, refuses: running });
    service.resumeConnector.mockImplementation(async (name?: unknown) => {
      if (name === 'refuses') throw new Error('500 from herder');
      return true;
    });

    const actual = await withFakeTimers(() => operation.execute(operationContext(connectorService)));

    expect(actual).toMatchObject({ total_resumed: 1, failed: 1, not_running: [] });
    expect(actual.results).toMatchObject({ refuses: { action: 'failed', error: '500 from herder' } });
    expect(service.waitForConnectorsState).toHaveBeenCalledWith(
      ['a'],
      CONNECTOR_STATE.RUNNING,
      RESUME_HEALTH_CHECK_BUDGET_MS,
    );
  });

  it('skips the health check when there is nothing to resume', async () => {
    const { service, connectorService } = fakeConnectorService();

    const actual = await operation.execute(operationContext(connectorService));

    expect(actual).toMatchObject({ total_resumed: 0, failed: 0, not_running: [], details: [] });
    expect(service.resumeConnector).not.toHaveBeenCalled();
    expect(service.waitForConnectorsState).not.toHaveBeenCalled();
  });

  it('skips the health check when every resume failed', async () => {
    const { service, connectorService } = fakeConnectorService();

    const actual = await operation.verifyRunning(connectorService, []);

    expect(actual).toEqual([]);
    expect(service.waitForConnectorsState).not.toHaveBeenCalled();
  });
});
