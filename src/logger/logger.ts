import { pino, type Logger, type LoggerOptions } from 'pino';

/** `KCT_LOG_FORMAT=json` prints one JSON object per line (log shippers); anything else prints human-readable lines. */
const LOG_FORMAT_JSON = 'json';

const isPretty = (): boolean => process.env.KCT_LOG_FORMAT !== LOG_FORMAT_JSON && !process.env.VITEST;

const buildOptions = (): LoggerOptions => {
  const options: LoggerOptions = {
    level: process.env.KCT_LOG_LEVEL || 'info',
    timestamp: isPretty() ? false : pino.stdTimeFunctions.isoTime,
  };
  if (isPretty()) {
    options.transport = {
      target: 'pino-pretty',
      options: {
        ignore: 'pid,hostname,time,level',
        messageFormat: '{msg}',
      },
    };
  }
  return options;
};

/**
 * The toolkit's single logger. Set `logger.level` to change verbosity
 * (`debug`, `info`, `warn`, `error`, `silent`).
 */
export const logger: Logger = pino(buildOptions());
