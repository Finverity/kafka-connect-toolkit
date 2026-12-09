import { dirname } from 'node:path';
import { describe, expect, it } from 'vitest';
import { ConfigurationManager } from '../configuration-manager.js';
import { parseColumnExcludeList } from '../column-exclude-list.js';
import { logger } from '../../logger/logger.js';
import { SHOP_CONFIG, SHOP_TEMPLATE_VARIABLES } from '../../../test/helpers/env.js';

logger.level = 'silent';

describe('ConfigurationManager', () => {
  const manager = new ConfigurationManager();

  it('resolves a relative configuration path against the given base directory', () => {
    const actual = manager.load('config.yaml', SHOP_TEMPLATE_VARIABLES, dirname(SHOP_CONFIG));

    expect(Object.keys(actual.connectors)).toHaveLength(3);
  });

  it('validates a loaded configuration', () => {
    expect(() => manager.validate({})).toThrow('connectors configuration is required');
  });

  it('extends the configuration with database credentials, application credentials and project name', () => {
    const inputConfig = manager.load(SHOP_CONFIG, SHOP_TEMPLATE_VARIABLES);

    const actual = manager.extend(inputConfig, {
      application: { project_name: 'shop', kafka_url: 'kafka:9092' },
      databases: { orders_db: { db_host: 'orders-host' } },
    });

    expect(actual.project_name).toBe('shop');
    expect(actual.applicationCredentials.kafka_url).toBe('kafka:9092');
    expect(actual.connectors.orders_service.db_host).toBe('orders-host');
    expect(actual.connectors.customers_service.db_host).toBe('pg');
  });

  it('extends with empty credentials', () => {
    const inputConfig = manager.load(SHOP_CONFIG, SHOP_TEMPLATE_VARIABLES);

    const actual = manager.extend(inputConfig, {});

    expect(actual.applicationCredentials).toEqual({});
    expect(actual.project_name).toBeUndefined();
  });
});

describe('parseColumnExcludeList', () => {
  it('splits, trims and drops empty entries', () => {
    expect(parseColumnExcludeList(' a.b ,, c.d ,')).toEqual(['a.b', 'c.d']);
  });

  it('returns nothing for an absent list', () => {
    expect(parseColumnExcludeList(undefined)).toEqual([]);
  });
});
