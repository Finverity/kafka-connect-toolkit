import { describe, it } from 'vitest';
import assert from 'node:assert/strict';
import { logger } from '../../logger/logger.js';

logger.level = 'silent';

import {
  KafkaTopicPolicyChecker,
  buildCompactConfigEntries,
  buildKafkaClientOptions,
  parseDescribeConfigsResource,
  resolveInternalTopics,
  type DescribeConfigsResource,
  type KafkaAdminLike,
  type KafkaClientOptions,
  type KafkaLike,
} from '../kafka-topic-policy.js';
import { DEFAULT_CONNECT_INTERNAL_TOPICS, REQUIRED_CLEANUP_POLICY } from '../doctor.consts.js';

// kafkajs ConfigSource enum values (kafkajs/src/protocol/configSource.js)
const CONFIG_SOURCE_DYNAMIC_TOPIC = 1;
const CONFIG_SOURCE_DEFAULT = 5;

describe('parseDescribeConfigsResource', () => {
  it('extracts the effective cleanup.policy for an existing topic', () => {
    const inputResource = {
      errorCode: 0,
      resourceName: 'connect-offsets',
      configEntries: [
        { configName: 'cleanup.policy', configValue: 'delete', configSource: CONFIG_SOURCE_DEFAULT, isDefault: true },
      ],
    };

    const actual = parseDescribeConfigsResource(inputResource);

    assert.deepEqual(actual, {
      topic: 'connect-offsets',
      exists: true,
      cleanupPolicy: 'delete',
      dynamicEntries: [],
    });
  });

  it('marks the topic as missing when the broker returns an error code', () => {
    const inputResource = { errorCode: 3, resourceName: 'connect-status', configEntries: [] };

    const actual = parseDescribeConfigsResource(inputResource);

    assert.equal(actual.exists, false);
    assert.equal(actual.cleanupPolicy, null);
  });

  it('keeps the topic-level dynamic overrides so an alter does not wipe them', () => {
    const inputResource = {
      errorCode: 0,
      resourceName: 'connect-configs',
      configEntries: [
        {
          configName: 'cleanup.policy',
          configValue: 'compact',
          configSource: CONFIG_SOURCE_DYNAMIC_TOPIC,
          isDefault: false,
        },
        { configName: 'retention.ms', configValue: '123', configSource: CONFIG_SOURCE_DYNAMIC_TOPIC, isDefault: false },
        { configName: 'segment.bytes', configValue: '1', configSource: CONFIG_SOURCE_DEFAULT, isDefault: true },
      ],
    };

    const actual = parseDescribeConfigsResource(inputResource);

    assert.deepEqual(actual.dynamicEntries, [
      { name: 'cleanup.policy', value: 'compact' },
      { name: 'retention.ms', value: '123' },
    ]);
  });
});

describe('buildCompactConfigEntries', () => {
  it('adds cleanup.policy=compact when the topic has no dynamic overrides', () => {
    const actual = buildCompactConfigEntries([]);
    assert.deepEqual(actual, [{ name: 'cleanup.policy', value: REQUIRED_CLEANUP_POLICY }]);
  });

  it('replaces a drifted cleanup.policy while preserving the other dynamic overrides', () => {
    const inputEntries = [
      { name: 'cleanup.policy', value: 'delete' },
      { name: 'retention.ms', value: '123' },
    ];

    const actual = buildCompactConfigEntries(inputEntries);

    assert.deepEqual(actual, [
      { name: 'retention.ms', value: '123' },
      { name: 'cleanup.policy', value: REQUIRED_CLEANUP_POLICY },
    ]);
  });

  it('does not mutate the input array', () => {
    const inputEntries = [{ name: 'cleanup.policy', value: 'delete' }];
    buildCompactConfigEntries(inputEntries);
    assert.deepEqual(inputEntries, [{ name: 'cleanup.policy', value: 'delete' }]);
  });
});

describe('resolveInternalTopics', () => {
  it('defaults to the stock connect-configs / connect-offsets / connect-status topics', () => {
    assert.deepEqual(resolveInternalTopics({}), [...DEFAULT_CONNECT_INTERNAL_TOPICS]);
  });

  it('accepts a comma-separated override and trims blanks', () => {
    assert.deepEqual(resolveInternalTopics({ KAFKA_CONNECT_INTERNAL_TOPICS: ' a , b,,c ' }), ['a', 'b', 'c']);
  });
});

describe('buildKafkaClientOptions', () => {
  it('returns null without a broker URL', () => {
    assert.equal(buildKafkaClientOptions({}), null);
  });

  it('builds a SASL_SSL SCRAM client from the connector credentials', () => {
    const actual = buildKafkaClientOptions({
      kafka_url: 'b-1:9096, b-2:9096',
      enable_kafka_sasl: 'true',
      kafka_sasl_mechanism: 'SCRAM-SHA-512',
      kafka_security_protocol: 'SASL_SSL',
      aws_msk_username: 'debezium',
      aws_msk_password: 'pw',
    });

    assert.ok(actual);
    assert.deepEqual(actual.brokers, ['b-1:9096', 'b-2:9096']);
    assert.equal(actual.ssl, true);
    assert.deepEqual(actual.sasl, { mechanism: 'scram-sha-512', username: 'debezium', password: 'pw' });
  });

  it('builds a plaintext client for the local stack', () => {
    const actual = buildKafkaClientOptions({ kafka_url: 'localhost:9092' });
    assert.ok(actual);
    assert.equal(actual.ssl, false);
    assert.equal(actual.sasl, undefined);
  });

  it('rejects an unsupported SASL mechanism', () => {
    assert.throws(
      () => buildKafkaClientOptions({ kafka_url: 'k', enable_kafka_sasl: true, kafka_sasl_mechanism: 'GSSAPI' }),
      /Unsupported SASL mechanism/,
    );
  });
});

type FakeCall = string | [string, unknown];

const buildFakeKafka = ({
  resources = [],
  alterError = null,
}: { resources?: DescribeConfigsResource[]; alterError?: Error | null } = {}): {
  kafka: KafkaLike;
  calls: FakeCall[];
} => {
  const calls: FakeCall[] = [];
  const admin: KafkaAdminLike = {
    async connect() {
      calls.push('connect');
    },
    async disconnect() {
      calls.push('disconnect');
    },
    async describeConfigs(request) {
      calls.push(['describeConfigs', request.resources.map((resource) => resource.name)]);
      return { resources };
    },
    async alterConfigs(request) {
      calls.push(['alterConfigs', request.resources]);
      if (alterError) throw alterError;
      return {};
    },
  };
  return { kafka: { admin: () => admin }, calls };
};

describe('KafkaTopicPolicyChecker', () => {
  const topics = ['connect-configs', 'connect-offsets'];

  it('describes every internal topic and disconnects afterwards', async () => {
    const { kafka, calls } = buildFakeKafka({
      resources: [
        {
          errorCode: 0,
          resourceName: 'connect-configs',
          configEntries: [{ configName: 'cleanup.policy', configValue: 'compact', configSource: 1 }],
        },
        {
          errorCode: 0,
          resourceName: 'connect-offsets',
          configEntries: [{ configName: 'cleanup.policy', configValue: 'delete', configSource: 5 }],
        },
      ],
    });
    const checker = new KafkaTopicPolicyChecker({ brokers: ['k'] } as KafkaClientOptions, topics, {
      kafkaFactory: () => kafka,
    });

    const actual = await checker.describe();

    assert.deepEqual(
      actual.map((policy) => [policy.topic, policy.cleanupPolicy]),
      [
        ['connect-configs', 'compact'],
        ['connect-offsets', 'delete'],
      ],
    );
    assert.deepEqual(calls, ['connect', ['describeConfigs', topics], 'disconnect']);
  });

  it('re-asserts compact while re-sending the other dynamic overrides', async () => {
    const { kafka, calls } = buildFakeKafka();
    const checker = new KafkaTopicPolicyChecker({ brokers: ['k'] } as KafkaClientOptions, topics, {
      kafkaFactory: () => kafka,
    });

    const actual = await checker.compact('connect-offsets', [
      { name: 'cleanup.policy', value: 'delete' },
      { name: 'retention.ms', value: '7' },
    ]);

    assert.deepEqual(actual.configEntries, [
      { name: 'retention.ms', value: '7' },
      { name: 'cleanup.policy', value: 'compact' },
    ]);
    const [, alteredResources] = calls[1] as [string, Array<{ name: string; configEntries: unknown }>];
    assert.deepEqual(alteredResources[0].name, 'connect-offsets');
    assert.deepEqual(alteredResources[0].configEntries, actual.configEntries);
    assert.equal(calls.at(-1), 'disconnect');
  });

  it('still disconnects when the broker rejects the alter', async () => {
    const { kafka, calls } = buildFakeKafka({ alterError: new Error('POLICY_VIOLATION') });
    const checker = new KafkaTopicPolicyChecker({ brokers: ['k'] } as KafkaClientOptions, topics, {
      kafkaFactory: () => kafka,
    });

    await assert.rejects(() => checker.compact('connect-offsets', []), /POLICY_VIOLATION/);
    assert.equal(calls.at(-1), 'disconnect');
  });

  it('is not created without a broker URL', () => {
    assert.equal(KafkaTopicPolicyChecker.fromCredentials({}), null);
  });
});
