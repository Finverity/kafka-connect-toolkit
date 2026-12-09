import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import { RenderOperation } from '../render-operation.js';
import { logger } from '../../logger/logger.js';
import type { Credentials } from '../../types.js';
import { isolateEnv } from '../../../test/helpers/env.js';
import { fakeConnectorService, operationContext } from '../../../test/helpers/fakes.js';
import { SHOP_SINK_NAMES, SHOP_SOURCE_NAMES, loadShopConfig } from '../../../test/helpers/shop-context.js';

logger.level = 'silent';

const inputCredentials: Credentials = {
  application: { project_name: 'shop', kafka_url: 'kafka:9092' },
  databases: { orders_db: { db_pass: 'orders-pw' } },
};

const render = async (showSecrets?: boolean) => {
  const mockWrite = vi.fn<(text: string) => void>();
  const { service, connectorService } = fakeConnectorService();
  const actual = await new RenderOperation(mockWrite).execute(
    operationContext(connectorService, {
      config: loadShopConfig(inputCredentials),
      credentials: inputCredentials,
      args: { operation: 'render', showSecrets },
    }),
  );
  const rendered = JSON.parse(mockWrite.mock.calls[0][0]) as Array<{ name: string; config: Record<string, string> }>;
  return { actual, rendered, service };
};

describe('RenderOperation', () => {
  let restoreEnv: () => void;

  beforeEach(() => {
    restoreEnv = isolateEnv();
  });

  afterEach(() => restoreEnv());

  it('prints every configured connector without contacting Kafka Connect, with secrets masked', async () => {
    const { actual, rendered, service } = await render();

    expect(actual).toEqual({ operation: 'render', total_connectors: 5 });
    expect(rendered.map(({ name }) => name)).toEqual([...SHOP_SOURCE_NAMES, ...SHOP_SINK_NAMES]);
    expect(rendered[0].config['database.password']).toBe('****');
    expect(rendered[0].config['database.dbname']).toBe('orders_db');
    expect(Object.values(service).every((method) => method.mock.calls.length === 0)).toBe(true);
  });

  it('prints secrets with showSecrets', async () => {
    const { rendered } = await render(true);

    expect(rendered[0].config['database.password']).toBe('orders-pw');
  });

  it('writes to stdout by default', async () => {
    const mockStdout = vi.spyOn(process.stdout, 'write').mockReturnValue(true);
    const { connectorService } = fakeConnectorService();

    await new RenderOperation().execute(operationContext(connectorService, { config: { connectors: {} } }));

    expect(mockStdout).toHaveBeenCalledWith('[]\n');
    mockStdout.mockRestore();
  });
});
