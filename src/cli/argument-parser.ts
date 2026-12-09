import yargs from 'yargs/yargs';
import { OPERATION_NAMES, type OperationArgs, type OperationName } from '../operations/operation.js';
import { PRUNE_MODES, type PruneMode } from '../operations/sync-operation.js';

export const DEFAULT_CONFIG_FILE = 'config.yaml';

/** Subcommand spellings accepted besides the operation names themselves. */
const COMMAND_ALIASES: Record<string, OperationName> = {
  stop: 'stopAll',
  'stop-all': 'stopAll',
  resume: 'resumeAll',
  'resume-all': 'resumeAll',
  remove: 'removeAll',
  'remove-all': 'removeAll',
};

export interface ParsedArgs extends OperationArgs {
  envFiles: string[];
  output?: string;
}

interface RawArgs {
  _: Array<string | number>;
  configFile: string;
  removeAll: boolean;
  sync: boolean;
  status: boolean;
  stopAll: boolean;
  resumeAll: boolean;
  doctor: boolean;
  repair: boolean;
  strict: boolean;
  resumePaused: boolean;
  debug: boolean;
  prune?: PruneMode;
  dryRun: boolean;
  showSecrets: boolean;
  envFile?: string[];
  output?: string;
}

/**
 * Parses the command line. Both styles work:
 *   kafka-connect-toolkit sync -c config.yaml        (subcommand)
 *   kafka-connect-toolkit --sync -c config.yaml      (flag, as in the original tool)
 * Without either, the operation is `init`.
 */
export class ArgumentParser {
  parse(args: string[]): ParsedArgs {
    const parsed = yargs(args)
      .scriptName('kafka-connect-toolkit')
      .usage('$0 [command] [options]')
      .command('$0 [command]', 'Manage Kafka Connect connectors', (y) =>
        y.positional('command', {
          describe: `init | sync | plan | render | status | stop | resume | remove | doctor | prepare`,
          type: 'string',
        }),
      )
      .option('c', {
        alias: 'configFile',
        description: 'Root YAML configuration file',
        type: 'string',
        default: DEFAULT_CONFIG_FILE,
      })
      .option('env-file', {
        description: 'Load environment variables from this file (repeatable)',
        type: 'string',
        array: true,
      })
      .option('r', {
        alias: 'removeAll',
        description: 'Remove ALL connectors of the cluster',
        type: 'boolean',
        default: false,
      })
      .option('s', {
        alias: 'sync',
        description: 'Synchronize connectors with the configuration',
        type: 'boolean',
        default: false,
      })
      .option('st', {
        alias: 'status',
        description: 'Show the status of all connectors',
        type: 'boolean',
        default: false,
      })
      .option('stop', { alias: 'stopAll', description: 'Pause all connectors', type: 'boolean', default: false })
      .option('resume', { alias: 'resumeAll', description: 'Resume all connectors', type: 'boolean', default: false })
      .option('doctor', { alias: 'dr', description: 'Audit Debezium CDC health', type: 'boolean', default: false })
      .option('repair', { description: 'With doctor: apply the repair plan', type: 'boolean', default: false })
      .option('strict', {
        description: 'With doctor: exit 2 on any unhealthy verdict, transient ones included',
        type: 'boolean',
        default: false,
      })
      .option('resume-paused', {
        description: 'With doctor --repair: also resume PAUSED connectors',
        type: 'boolean',
        default: false,
      })
      .option('prune', {
        description: 'With sync/plan: which connectors absent from the configuration to delete',
        choices: PRUNE_MODES,
        type: 'string',
      })
      .option('dry-run', {
        description: 'With sync: only report what would change (same as `plan`)',
        type: 'boolean',
        default: false,
      })
      .option('show-secrets', {
        description: 'With render: print passwords instead of masking them',
        type: 'boolean',
        default: false,
      })
      .option('o', { alias: 'output', description: 'With render: write the JSON to this file', type: 'string' })
      .option('d', { alias: 'debug', description: 'Debug logging', type: 'boolean', default: false })
      .strictOptions()
      // Throw instead of process.exit(1): a library caller must keep its process; run() turns this into exit code 1.
      .fail((message: string | undefined, error: Error | undefined) => {
        throw error ?? new Error(message);
      })
      .help('h')
      .alias('h', 'help')
      .version(false)
      .parseSync() as unknown as RawArgs & { command?: string };

    const operation = this.determineOperation(parsed);
    return {
      operation,
      configFile: parsed.configFile,
      debug: parsed.debug,
      envFiles: parsed.envFile ?? [],
      output: parsed.output,
      ...(operation === 'doctor' && {
        repair: Boolean(parsed.repair),
        strict: Boolean(parsed.strict),
        resumePaused: Boolean(parsed.resumePaused),
      }),
      ...((operation === 'sync' || operation === 'plan') && { prune: parsed.prune, dryRun: parsed.dryRun }),
      ...(operation === 'render' && { showSecrets: parsed.showSecrets }),
    };
  }

  determineOperation(parsed: RawArgs & { command?: string }): OperationName {
    if (parsed.command) {
      return this.resolveCommand(parsed.command);
    }
    if (parsed.doctor) return 'doctor';
    if (parsed.status) return 'status';
    if (parsed.removeAll) return 'removeAll';
    if (parsed.sync) return parsed.dryRun ? 'plan' : 'sync';
    if (parsed.stopAll) return 'stopAll';
    if (parsed.resumeAll) return 'resumeAll';
    return 'init';
  }

  private resolveCommand(command: string): OperationName {
    const alias = COMMAND_ALIASES[command];
    if (alias) return alias;
    if ((OPERATION_NAMES as readonly string[]).includes(command)) return command as OperationName;
    throw new Error(
      `Unknown command "${command}". Known: ${[...OPERATION_NAMES, ...Object.keys(COMMAND_ALIASES)].join(', ')}`,
    );
  }
}
