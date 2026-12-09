import { describe, expect, it, vi } from 'vitest';
import { OperationManager } from '../operation-manager.js';
import { Operation, messageOf, type OperationName } from '../operation.js';
import { logger } from '../../logger/logger.js';
import { fakeConnectorService, operationContext } from '../../../test/helpers/fakes.js';

logger.level = 'silent';

class FakeOperation extends Operation {
  execute = vi.fn(async () => ({ operation: 'status' as const }));
}

describe('OperationManager', () => {
  it('dispatches to an override', async () => {
    const mockStatus = new FakeOperation();
    const { connectorService } = fakeConnectorService();
    const inputContext = operationContext(connectorService);

    const actual = await new OperationManager({ status: mockStatus }).execute('status', inputContext);

    expect(actual).toEqual({ operation: 'status' });
    expect(mockStatus.execute).toHaveBeenCalledWith(inputContext);
  });

  it('runs a built-in operation', async () => {
    const { connectorService } = fakeConnectorService();

    const actual = await new OperationManager().execute('status', operationContext(connectorService));

    expect(actual).toMatchObject({ operation: 'status', total_connectors: 0 });
  });

  it('routes plan to the sync operation', async () => {
    const { connectorService } = fakeConnectorService();

    const actual = await new OperationManager().execute(
      'plan',
      operationContext(connectorService, { args: { operation: 'plan' } }),
    );

    expect(actual).toMatchObject({ operation: 'plan', exitCode: 0 });
  });

  it('rejects an unknown operation', async () => {
    const { connectorService } = fakeConnectorService();

    await expect(
      new OperationManager().execute('nope' as OperationName, operationContext(connectorService)),
    ).rejects.toThrow('Unknown operation type: nope');
  });
});

describe('Operation helpers', () => {
  it('reads the project name from the credentials, then from PROJECT_NAME', () => {
    const operation = new FakeOperation();
    const previous = process.env.PROJECT_NAME;
    process.env.PROJECT_NAME = 'from-env';

    expect(operation.getProjectName(operationContext(fakeConnectorService().connectorService).config)).toBe('shop');
    expect(
      operation.getProjectName(
        operationContext(fakeConnectorService().connectorService, { config: { applicationCredentials: {} } }).config,
      ),
    ).toBe('from-env');

    if (previous === undefined) delete process.env.PROJECT_NAME;
    else process.env.PROJECT_NAME = previous;
  });

  it('turns anything thrown into a message', () => {
    expect(messageOf(new Error('a'))).toBe('a');
    expect(messageOf('b')).toBe('b');
  });
});
