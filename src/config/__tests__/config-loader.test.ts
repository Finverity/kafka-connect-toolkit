import { mkdtempSync, mkdirSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { afterEach, beforeEach, describe, expect, it } from 'vitest';
import { loadConfig, loadYamlFile } from '../config-loader.js';
import { logger } from '../../logger/logger.js';
import { SHOP_CONFIG, SHOP_CONFIG_DIR, SHOP_TEMPLATE_VARIABLES } from '../../../test/helpers/env.js';

logger.level = 'silent';

describe('loadConfig', () => {
  let workDir: string;

  beforeEach(() => {
    workDir = mkdtempSync(join(tmpdir(), 'kct-loader-'));
  });

  afterEach(() => {
    rmSync(workDir, { recursive: true, force: true });
  });

  const writeFile = (relativePath: string, content: string): string => {
    const path = join(workDir, relativePath);
    mkdirSync(join(path, '..'), { recursive: true });
    writeFileSync(path, content);
    return path;
  };

  it('resolves base and per-service !include files and renders their EJS variables', () => {
    const actual = loadConfig(SHOP_CONFIG, SHOP_TEMPLATE_VARIABLES);

    expect(actual.kafka_connect).toEqual({
      kafka_connect_url: 'http://connect:8083',
      db_host: 'pg',
      db_port: 5432,
      db_user: 'debezium',
      db_password: 'secret',
    });
    expect(Object.keys(actual.connectors)).toEqual(['orders_service', 'customers_service', 'billing_service']);
    expect(actual.connectors.orders_service.connector_name).toBe('shop-orders-all-events-connector');
    expect(actual.naming?.source_connector).toBe('shop-connector-{service}-all-events');
  });

  it('merges default_connector_settings under every service, the service winning', () => {
    const actual = loadConfig(SHOP_CONFIG, SHOP_TEMPLATE_VARIABLES);

    expect(actual.connectors.orders_service.snapshot_mode).toBe('when_needed');
    expect(actual.connectors.customers_service.snapshot_mode).toBe('initial');
    expect(actual.connectors.billing_service.topic_prefix).toBe('dbz.shop');
    expect(actual.default_connector_settings?.database_server_name).toBe('shop_events');
  });

  it('loads every file of an !include_dir directory in file-name order', () => {
    const actual = loadConfig(SHOP_CONFIG_DIR, SHOP_TEMPLATE_VARIABLES);

    expect(Object.keys(actual.connectors)).toEqual(['billing_service', 'customers_service', 'orders_service']);
    expect(actual.connectors.customers_service.data_sharing?.customers_to_orders.target_table).toBe(
      'customer_replicas',
    );
  });

  it('yields the same services through !include and !include_dir', () => {
    const inputByInclude = loadConfig(SHOP_CONFIG, SHOP_TEMPLATE_VARIABLES);
    const inputByDirectory = loadConfig(SHOP_CONFIG_DIR, SHOP_TEMPLATE_VARIABLES);

    expect(inputByDirectory.connectors).toEqual(inputByInclude.connectors);
  });

  it('accepts a single file with base settings at the root and services under connectors:', () => {
    const inputPath = writeFile(
      'single.yaml',
      [
        'kafka_connect:',
        '  kafka_connect_url: http://localhost:8083',
        'default_connector_settings:',
        '  tasks_max: 1',
        'connectors:',
        '  inventory_service:',
        '    db_name: inventory',
        '    connector_name: inv',
        '    tables: [items]',
      ].join('\n'),
    );

    const actual = loadConfig(inputPath);

    expect(actual.kafka_connect.kafka_connect_url).toBe('http://localhost:8083');
    expect(actual.connectors).toEqual({
      inventory_service: { tasks_max: 1, db_name: 'inventory', connector_name: 'inv', tables: ['items'] },
    });
  });

  it('unwraps an included file that holds several services', () => {
    writeFile('services/pair.yaml', ['a_service:', '  db_name: a', 'b_service:', '  db_name: b'].join('\n'));
    const inputPath = writeFile(
      'root.yaml',
      ['kafka_connect:', '  kafka_connect_url: x', 'services:', '  pair: !include services/pair.yaml'].join('\n'),
    );

    const actual = loadConfig(inputPath);

    expect(actual.connectors).toEqual({ a_service: { db_name: 'a' }, b_service: { db_name: 'b' } });
  });

  it('keeps an inline service that has no db_name as it is', () => {
    const inputPath = writeFile(
      'root.yaml',
      ['kafka_connect:', '  kafka_connect_url: x', 'services:', '  odd:', '    tables: [t]'].join('\n'),
    );

    const actual = loadConfig(inputPath);

    expect(actual.connectors).toEqual({ odd: { tables: ['t'] } });
  });

  it('returns no services when the root has none', () => {
    const inputPath = writeFile('root.yaml', 'kafka_connect:\n  kafka_connect_url: x\n');

    const actual = loadConfig(inputPath);

    expect(actual.connectors).toEqual({});
    expect(actual.default_connector_settings).toBeUndefined();
  });

  it('refuses a service that is not a mapping', () => {
    const inputPath = writeFile('root.yaml', 'services:\n  broken: just-a-string\n');

    expect(() => loadConfig(inputPath)).toThrow('Service "broken" must be a mapping');
  });

  it('refuses a root file that is not a mapping', () => {
    const inputPath = writeFile('root.yaml', '- a\n- b\n');

    expect(() => loadConfig(inputPath)).toThrow('must be a YAML mapping');
  });

  it('fails with the path of a missing configuration file', () => {
    const inputPath = join(workDir, 'absent.yaml');

    expect(() => loadConfig(inputPath)).toThrow(`Configuration file not found: ${inputPath}`);
  });

  it('fails with the path of a missing included file', () => {
    const inputPath = writeFile('root.yaml', 'base: !include nope.yaml\n');

    expect(() => loadConfig(inputPath)).toThrow('Configuration file not found');
  });

  it('fails with the path of a missing included directory', () => {
    const inputPath = writeFile('root.yaml', 'services: !include_dir nowhere\n');

    expect(() => loadConfig(inputPath)).toThrow(`Configuration directory not found: ${join(workDir, 'nowhere')}`);
  });

  it('refuses a directory file that does not hold a mapping of services', () => {
    writeFile('services/list.yaml', '- a\n');
    const inputPath = writeFile('root.yaml', 'services: !include_dir services\n');

    expect(() => loadConfig(inputPath)).toThrow('must contain a mapping of services');
  });

  it('ignores files of an included directory that are not YAML', () => {
    writeFile('services/a.yml', 'a_service:\n  db_name: a\n');
    writeFile('services/README.md', '# not yaml');
    const inputPath = writeFile('root.yaml', 'services: !include_dir services\n');

    const actual = loadConfig(inputPath);

    expect(Object.keys(actual.connectors)).toEqual(['a_service']);
  });
});

describe('loadYamlFile', () => {
  it('fails when a template references a variable that is not provided', () => {
    expect(() => loadYamlFile(SHOP_CONFIG, {})).toThrow(/is not defined/);
  });

  it('returns an empty object for an empty file', () => {
    const workDir = mkdtempSync(join(tmpdir(), 'kct-empty-'));
    const inputPath = join(workDir, 'empty.yaml');
    writeFileSync(inputPath, '');

    const actual = loadYamlFile(inputPath);

    expect(actual).toEqual({});
    rmSync(workDir, { recursive: true, force: true });
  });
});
