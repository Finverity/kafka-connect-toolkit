import { existsSync } from 'node:fs';
import { resolve } from 'node:path';
import * as dotenv from 'dotenv';
import { Application, type ApplicationOptions } from '../application.js';
import { logger } from '../logger/logger.js';

const DEFAULT_ENV_FILE = '.env';

export interface RunCliOptions extends ApplicationOptions {
  /** Environment files loaded before running. Later files do not override earlier ones or the real environment. */
  envFiles?: string[];
}

/**
 * Runs the CLI with `argv` (without node and script) and returns the exit code.
 * `.env` of the working directory is loaded when present, then every `--env-file`.
 */
export const runCli = async (argv: string[], options: RunCliOptions = {}): Promise<number> => {
  const envFiles = [...(options.envFiles ?? [DEFAULT_ENV_FILE]), ...collectEnvFileArgs(argv)];
  for (const file of envFiles) {
    const path = resolve(file);
    if (existsSync(path)) {
      dotenv.config({ path, quiet: true });
    }
  }
  const exitCode = await new Application(options).run(argv);
  logger.flush();
  return exitCode;
};

const collectEnvFileArgs = (argv: string[]): string[] => {
  const files: string[] = [];
  argv.forEach((arg, index) => {
    if (arg === '--env-file' && argv[index + 1]) files.push(argv[index + 1]);
    else if (arg.startsWith('--env-file=')) files.push(arg.slice('--env-file='.length));
  });
  return files;
};
