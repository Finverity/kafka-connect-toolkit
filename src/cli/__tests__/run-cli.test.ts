import { mkdtempSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import { runCli } from '../run-cli.js';
import { logger } from '../../logger/logger.js';
import { Operation, type OperationContext } from '../../operations/operation.js';
import { OperationManager } from '../../operations/operation-manager.js';
import { FIXTURES_DIR, isolateEnv } from '../../../test/helpers/env.js';

logger.level = 'silent';

class RecordingOperation extends Operation {
  seenEnv: Record<string, string | undefined> = {};

  async execute({ args }: OperationContext) {
    this.seenEnv = { A: process.env.TOOLKIT_TEST_A, B: process.env.TOOLKIT_TEST_B, C: process.env.TOOLKIT_TEST_C };
    return { operation: args.operation, exitCode: 3 };
  }
}

describe('runCli', () => {
  let restoreEnv: () => void;
  let tmp: string;
  let status: RecordingOperation;

  beforeEach(() => {
    restoreEnv = isolateEnv();
    for (const key of ['TOOLKIT_TEST_A', 'TOOLKIT_TEST_B', 'TOOLKIT_TEST_C']) delete process.env[key];
    process.env.PROJECT_NAME = 'shop';
    tmp = mkdtempSync(join(tmpdir(), 'kct-cli-'));
    writeFileSync(join(tmp, 'first.env'), 'TOOLKIT_TEST_A=first\nTOOLKIT_TEST_B=first\n');
    writeFileSync(join(tmp, 'second.env'), 'TOOLKIT_TEST_B=second\nTOOLKIT_TEST_C=second\n');
    status = new RecordingOperation();
  });

  afterEach(() => {
    restoreEnv();
    for (const key of ['TOOLKIT_TEST_A', 'TOOLKIT_TEST_B', 'TOOLKIT_TEST_C']) delete process.env[key];
    rmSync(tmp, { recursive: true, force: true });
    vi.restoreAllMocks();
  });

  const run = (argv: string[], envFiles?: string[]) =>
    runCli(['status', '-c', 'shop/config.yaml', ...argv], {
      envFiles,
      baseDir: FIXTURES_DIR,
      operationManager: new OperationManager({ status }),
    });

  it('loads the option files then every --env-file, first value winning, and returns the operation exit code', async () => {
    const actual = await run(
      [`--env-file=${join(tmp, 'second.env')}`],
      [join(tmp, 'first.env'), join(tmp, 'missing.env')],
    );

    expect(actual).toBe(3);
    expect(status.seenEnv).toEqual({ A: 'first', B: 'first', C: 'second' });
  });

  it('never overrides a variable of the real environment', async () => {
    process.env.TOOLKIT_TEST_A = 'real';

    await run(['--env-file', join(tmp, 'first.env')], []);

    expect(status.seenEnv.A).toBe('real');
  });

  it('loads .env of the working directory by default', async () => {
    vi.spyOn(process, 'cwd').mockReturnValue(tmp);
    writeFileSync(join(tmp, '.env'), 'TOOLKIT_TEST_C=dotenv\n');

    await run([]);

    expect(status.seenEnv.C).toBe('dotenv');
  });
});
