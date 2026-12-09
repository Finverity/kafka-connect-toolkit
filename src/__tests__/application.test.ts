import { mkdtempSync, readFileSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import { Application } from '../application.js';
import { CredentialManager } from '../credentials/credential-manager.js';
import { logger } from '../logger/logger.js';
import { Operation, type OperationContext, type OperationResult } from '../operations/operation.js';
import { OperationManager } from '../operations/operation-manager.js';
import { FIXTURES_DIR, isolateEnv } from '../../test/helpers/env.js';

class CapturingOperation extends Operation {
  context: OperationContext | null = null;

  constructor(private readonly result: Partial<OperationResult> = {}) {
    super();
  }

  async execute(context: OperationContext): Promise<OperationResult> {
    this.context = context;
    return { operation: context.args.operation, ...this.result };
  }
}

const SHOP_ARGS = ['-c', 'shop/config.yaml'];

describe('Application', () => {
  let restoreEnv: () => void;

  beforeEach(() => {
    restoreEnv = isolateEnv();
    logger.level = 'silent';
  });

  afterEach(() => {
    restoreEnv();
    vi.restoreAllMocks();
    logger.level = 'silent';
  });

  const application = (
    operations: Record<string, Operation>,
    options: ConstructorParameters<typeof Application>[0] = {},
  ) => new Application({ baseDir: FIXTURES_DIR, operationManager: new OperationManager(operations), ...options });

  it('loads the configuration from baseDir, renders it with the environment credentials, and runs the operation', async () => {
    Object.assign(process.env, {
      PROJECT_NAME: 'shop',
      KAFKA_CONNECT_URL: 'http://connect:9999',
      DB_CONFIG_ORDERS: 'orders_db',
    });
    const mockSync = new CapturingOperation({ exitCode: 0, summary: { total: 0 }, snapshotSummary: { triggered: [] } });

    const actual = await application({ sync: mockSync }).run(['sync', ...SHOP_ARGS]);

    expect(actual).toBe(0);
    const context = mockSync.context as OperationContext;
    expect(context.config.kafka_connect.kafka_connect_url).toBe('http://connect:9999');
    expect(context.config.default_connector_settings?.database_server_name).toBe('shop_events');
    expect(context.config.project_name).toBe('shop');
    expect(context.credentials.application.project_name).toBe('shop');
    expect(context.environment.isLocal).toBe(true);
    expect(context.args).toMatchObject({ operation: 'sync', configFile: 'shop/config.yaml' });
  });

  it('falls back to the defaults given in the options', async () => {
    const mockSync = new CapturingOperation();

    await application({ sync: mockSync }, { defaults: { projectName: 'fallback' } }).run(['sync', ...SHOP_ARGS]);

    expect(mockSync.context?.config.project_name).toBe('fallback');
    expect(mockSync.context?.config.default_connector_settings?.topic_prefix).toBe('dbz.fallback');
  });

  it('applies defaultArgs.prune to sync and plan unless the command line sets it', async () => {
    const mockSync = new CapturingOperation();
    const app = application({ sync: mockSync, plan: mockSync }, { defaultArgs: { prune: 'all' } });

    await app.run(['sync', ...SHOP_ARGS]);
    expect(mockSync.context?.args.prune).toBe('all');

    await app.run(['plan', '--prune', 'none', ...SHOP_ARGS]);
    expect(mockSync.context?.args.prune).toBe('none');

    expect(app.parseArgs(['status']).prune).toBeUndefined();
  });

  it('uses defaultArgs.configFile when the parsed configuration file is empty', async () => {
    const mockStatus = new CapturingOperation();
    const app = application({ status: mockStatus }, { defaultArgs: { configFile: 'plain/config.yaml' } });

    const actual = await app.execute({ ...app.parseArgs(['status']), configFile: '' });

    expect(actual).toBe(0);
    expect(mockStatus.context?.config.connectors).toHaveProperty('notes_service');
  });

  it('returns the exit code the operation reports', async () => {
    const actual = await application({ plan: new CapturingOperation({ exitCode: 1 }) }).run(['plan', ...SHOP_ARGS]);

    expect(actual).toBe(1);
  });

  it('renders to the --output file without the operation manager', async () => {
    const tmp = mkdtempSync(join(tmpdir(), 'kct-app-'));
    const inputOutput = join(tmp, 'connectors.json');
    process.env.PROJECT_NAME = 'shop';

    try {
      const actual = await application({}).run(['render', '-o', inputOutput, ...SHOP_ARGS]);

      expect(actual).toBe(0);
      const rendered = JSON.parse(readFileSync(inputOutput, 'utf8')) as Array<{ name: string }>;
      expect(rendered).toHaveLength(5);
      expect(rendered[0].name).toBe('shop-source-orders_service-all-events');
    } finally {
      rmSync(tmp, { recursive: true, force: true });
    }
  });

  it('keeps the logs out of stdout when render prints there', async () => {
    const mockRender = new CapturingOperation();

    await application({ render: mockRender }).run(['render', ...SHOP_ARGS]);

    expect(logger.level).toBe('error');
  });

  it('switches to debug logging with --debug', async () => {
    await application({ status: new CapturingOperation() }).run(['status', '-d', ...SHOP_ARGS]);

    expect(logger.level).toBe('debug');
  });

  describe('credentials', () => {
    it.each(['status', 'removeAll'] as const)(
      'still runs %s when credentials cannot be loaded',
      async (inputOperation) => {
        vi.spyOn(CredentialManager.prototype, 'loadApplicationCredentials').mockRejectedValue(new Error('vault down'));
        vi.spyOn(CredentialManager.prototype, 'loadDatabaseCredentials').mockRejectedValue(new Error('vault down'));
        const mockOperation = new CapturingOperation({ total_removed: 0 });

        const actual = await application({ [inputOperation]: mockOperation }).run([
          inputOperation,
          '-c',
          'plain/config.yaml',
        ]);

        expect(actual).toBe(0);
        expect(mockOperation.context?.credentials).toEqual({ application: {}, databases: {} });
      },
    );

    it('fails other operations when application credentials cannot be loaded', async () => {
      vi.spyOn(CredentialManager.prototype, 'loadApplicationCredentials').mockRejectedValue(new Error('vault down'));
      const mockSync = new CapturingOperation();
      const mockError = vi.spyOn(logger, 'error');

      const actual = await application({ sync: mockSync }).run(['sync', ...SHOP_ARGS]);

      expect(actual).toBe(1);
      expect(mockSync.context).toBeNull();
      expect(mockError).toHaveBeenCalledWith('❌ Application error: %s', 'vault down');
    });

    it('fails other operations when database credentials cannot be loaded', async () => {
      vi.spyOn(CredentialManager.prototype, 'loadDatabaseCredentials').mockRejectedValue(new Error('no db secret'));

      expect(await application({ init: new CapturingOperation() }).run(SHOP_ARGS)).toBe(1);
    });
  });

  describe('errors', () => {
    it('returns 1 on an unknown command', async () => {
      expect(await application({}).run(['frobnicate'])).toBe(1);
    });

    it('returns 1 on an unknown option instead of exiting the process', async () => {
      const mockExit = vi.spyOn(process, 'exit').mockImplementation(() => undefined as never);
      expect(await application({}).run(['--bogus'])).toBe(1);
      expect(mockExit).not.toHaveBeenCalled();
    });

    it('returns 1 on an invalid --prune value instead of exiting the process', async () => {
      const mockExit = vi.spyOn(process, 'exit').mockImplementation(() => undefined as never);
      expect(await application({}).run(['sync', '--prune', 'everything'])).toBe(1);
      expect(mockExit).not.toHaveBeenCalled();
    });

    it('returns 1 on a missing configuration file', async () => {
      expect(await application({}).run(['status', '-c', 'missing.yaml'])).toBe(1);
    });

    it('logs the stack trace in debug mode', async () => {
      const app = application({ sync: new CapturingOperation() });
      logger.level = 'debug';
      // pino swaps its level methods when the level changes: spy after setting it.
      const mockDebug = vi.spyOn(logger, 'debug').mockImplementation(() => undefined);
      vi.spyOn(logger, 'error').mockImplementation(() => undefined);

      app.handleError(new Error('boom'));
      app.handleError('not an error');

      expect(mockDebug).toHaveBeenCalledTimes(1);
      expect(mockDebug).toHaveBeenCalledWith('Stack trace: %s', expect.stringContaining('boom'));
    });
  });

  describe('logResults', () => {
    const environment = { nodeEnv: 'test', isLocal: true, isAws: false, name: 'test', type: 'kafka-connect' as const };

    it.each([
      [{ operation: 'status' }, '✅ Status check completed successfully'],
      [{ operation: 'removeAll', total_removed: 2 }, '🗑️ Remove operation completed. Removed: 2'],
      [{ operation: 'doctor', healthy: true }, '🩺 Debezium doctor: CDC healthy'],
      [{ operation: 'doctor', healthy: false }, '🩺 Debezium doctor: CDC UNHEALTHY (see report)'],
      [{ operation: 'stopAll' }, '✅ Operation completed'],
    ] as Array<[OperationResult, string]>)('logs the outcome of %j', (inputResult, expectedMessage) => {
      const mockInfo = vi.spyOn(logger, 'info');

      new Application().logResults(inputResult, environment);

      expect(mockInfo).toHaveBeenCalledWith('%s (%s)', expectedMessage, 'test');
    });

    it('logs nothing for render', () => {
      const mockInfo = vi.spyOn(logger, 'info');

      new Application().logResults({ operation: 'render' }, environment);

      expect(mockInfo).not.toHaveBeenCalled();
    });
  });
});
