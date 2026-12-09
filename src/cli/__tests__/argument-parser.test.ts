import { afterEach, describe, expect, it, vi } from 'vitest';
import { ArgumentParser, DEFAULT_CONFIG_FILE } from '../argument-parser.js';

describe('ArgumentParser', () => {
  const parser = new ArgumentParser();

  afterEach(() => vi.restoreAllMocks());

  it('defaults to init with config.yaml', () => {
    expect(parser.parse([])).toEqual({
      operation: 'init',
      configFile: DEFAULT_CONFIG_FILE,
      debug: false,
      envFiles: [],
      output: undefined,
    });
  });

  it.each([
    ['init', 'init'],
    ['sync', 'sync'],
    ['plan', 'plan'],
    ['render', 'render'],
    ['status', 'status'],
    ['doctor', 'doctor'],
    ['prepare', 'prepare'],
    ['stop', 'stopAll'],
    ['stop-all', 'stopAll'],
    ['stopAll', 'stopAll'],
    ['resume', 'resumeAll'],
    ['resume-all', 'resumeAll'],
    ['remove', 'removeAll'],
    ['remove-all', 'removeAll'],
  ])('reads the subcommand %s as %s', (inputCommand, expectedOperation) => {
    expect(parser.parse([inputCommand]).operation).toBe(expectedOperation);
  });

  it.each([
    [['--sync'], 'sync'],
    [['-s'], 'sync'],
    [['--sync', '--dry-run'], 'plan'],
    [['--status'], 'status'],
    [['--st'], 'status'],
    [['--removeAll'], 'removeAll'],
    [['-r'], 'removeAll'],
    [['--stopAll'], 'stopAll'],
    [['--stop'], 'stopAll'],
    [['--resumeAll'], 'resumeAll'],
    [['--resume'], 'resumeAll'],
    [['--doctor'], 'doctor'],
    [['--dr'], 'doctor'],
  ])('reads the legacy flags %j as %s', (inputArgs, expectedOperation) => {
    expect(parser.parse(inputArgs).operation).toBe(expectedOperation);
  });

  it('lets the subcommand win over a legacy flag', () => {
    expect(parser.parse(['status', '--sync']).operation).toBe('status');
  });

  it('reads the doctor flags for doctor only', () => {
    expect(parser.parse(['doctor', '--repair', '--strict', '--resume-paused'])).toMatchObject({
      operation: 'doctor',
      repair: true,
      strict: true,
      resumePaused: true,
    });
    expect(parser.parse(['--doctor'])).toMatchObject({ repair: false, strict: false, resumePaused: false });
    expect(parser.parse(['sync', '--repair'])).not.toHaveProperty('repair');
  });

  it('reads prune and dry-run for sync and plan', () => {
    expect(parser.parse(['sync', '--prune', 'all', '--dry-run'])).toMatchObject({
      operation: 'sync',
      prune: 'all',
      dryRun: true,
    });
    expect(parser.parse(['plan'])).toMatchObject({ operation: 'plan', prune: undefined, dryRun: false });
    expect(parser.parse(['status', '--prune', 'none'])).not.toHaveProperty('prune');
  });

  it('reads the render options', () => {
    expect(parser.parse(['render', '--show-secrets', '-o', 'out.json', '-c', 'conf/root.yaml'])).toEqual({
      operation: 'render',
      configFile: 'conf/root.yaml',
      debug: false,
      envFiles: [],
      output: 'out.json',
      showSecrets: true,
    });
  });

  it('collects every --env-file and the debug flag', () => {
    expect(parser.parse(['--env-file', 'a.env', '--env-file=b.env', '-d', '--configFile', 'x.yaml'])).toMatchObject({
      envFiles: ['a.env', 'b.env'],
      debug: true,
      configFile: 'x.yaml',
    });
  });

  it('rejects an unknown command', () => {
    expect(() => parser.parse(['frobnicate'])).toThrow(
      /^Unknown command "frobnicate"\. Known: init, sync, .*stop, stop-all/,
    );
  });
});
