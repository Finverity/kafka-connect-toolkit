import kafkajs from 'kafkajs';
import type { KafkaConfig } from 'kafkajs';
import { logger } from '../logger/logger.js';
import type { ApplicationCredentials } from '../types.js';
import {
  CLEANUP_POLICY_CONFIG_NAME,
  DEFAULT_CONNECT_INTERNAL_TOPICS,
  DOCTOR_ENV,
  KAFKA_CONFIG_SOURCE_DYNAMIC_TOPIC,
  KAFKA_DOCTOR_CLIENT_ID,
  REQUIRED_CLEANUP_POLICY,
} from './doctor.consts.js';
import type { CompactTopicResult, DoctorEnv, TopicCheckerPort, TopicConfigEntry, TopicPolicy } from './doctor.types.js';

// kafkajs is CommonJS: named imports are not available under ESM.
const { Kafka, ConfigResourceTypes } = kafkajs;

type KafkaSaslMechanism = 'scram-sha-512' | 'scram-sha-256' | 'plain';

const SASL_MECHANISM_MAP: Readonly<Record<string, KafkaSaslMechanism>> = Object.freeze({
  'SCRAM-SHA-512': 'scram-sha-512',
  'SCRAM-SHA-256': 'scram-sha-256',
  PLAIN: 'plain',
});

const DEFAULT_SASL_MECHANISM = 'SCRAM-SHA-512';
const SASL_SSL_PROTOCOL = 'SASL_SSL';
const PLAINTEXT_PROTOCOL = 'PLAINTEXT';

/** kafkajs client options the doctor builds from the application credentials. */
export interface KafkaClientOptions {
  clientId: string;
  brokers: string[];
  ssl: boolean;
  connectionTimeout: number;
  requestTimeout: number;
  retry: { retries: number };
  sasl?: { mechanism: KafkaSaslMechanism; username: string; password: string };
}

/** One DescribeConfigs resource, as kafkajs returns it. */
export interface DescribeConfigsResource {
  errorCode: number;
  resourceName: string;
  configEntries?: Array<{ configName: string; configValue: string; configSource?: number }>;
}

/** The kafkajs admin surface the doctor uses; tests inject a fake. */
export interface KafkaAdminLike {
  connect(): Promise<void>;
  disconnect(): Promise<void>;
  describeConfigs(request: {
    includeSynonyms: boolean;
    resources: Array<{ type: number; name: string }>;
  }): Promise<{ resources?: DescribeConfigsResource[] }>;
  alterConfigs(request: {
    validateOnly: boolean;
    resources: Array<{ type: number; name: string; configEntries: TopicConfigEntry[] }>;
  }): Promise<unknown>;
}

export interface KafkaLike {
  admin(): KafkaAdminLike;
}

export type KafkaFactory = (options: KafkaClientOptions) => KafkaLike;

const defaultKafkaFactory: KafkaFactory = (options) =>
  new Kafka(options as unknown as KafkaConfig) as unknown as KafkaLike;

/** Turns one DescribeConfigs resource into the doctor's topic-policy shape. */
export const parseDescribeConfigsResource = (resource: DescribeConfigsResource): TopicPolicy => {
  const exists = resource.errorCode === 0;
  const entries = exists ? resource.configEntries || [] : [];
  const cleanupEntry = entries.find((entry) => entry.configName === CLEANUP_POLICY_CONFIG_NAME);
  const dynamicEntries = entries
    .filter((entry) => entry.configSource === KAFKA_CONFIG_SOURCE_DYNAMIC_TOPIC)
    .map((entry) => ({ name: entry.configName, value: entry.configValue }));

  return {
    topic: resource.resourceName,
    exists,
    cleanupPolicy: exists ? (cleanupEntry?.configValue ?? null) : null,
    dynamicEntries,
  };
};

/**
 * AlterConfigs replaces the whole set of topic-level overrides, so the existing
 * dynamic entries are re-sent alongside the corrected cleanup.policy.
 */
export const buildCompactConfigEntries = (dynamicEntries: TopicConfigEntry[] = []): TopicConfigEntry[] => [
  ...dynamicEntries.filter((entry) => entry.name !== CLEANUP_POLICY_CONFIG_NAME),
  { name: CLEANUP_POLICY_CONFIG_NAME, value: REQUIRED_CLEANUP_POLICY },
];

/** Reads the internal topic list from the environment, falling back to the defaults. */
export const resolveInternalTopics = (env: DoctorEnv = process.env): string[] => {
  const raw = env[DOCTOR_ENV.INTERNAL_TOPICS];
  if (!raw) {
    return [...DEFAULT_CONNECT_INTERNAL_TOPICS];
  }
  return raw
    .split(',')
    .map((topic) => topic.trim())
    .filter((topic) => topic.length > 0);
};

/**
 * Builds the kafkajs client options from the application credentials
 * (the same fields the connector auth strategies use).
 * @returns null when no broker URL is configured
 */
export const buildKafkaClientOptions = (
  applicationCredentials: ApplicationCredentials = {},
): KafkaClientOptions | null => {
  // CLI_KAFKA_URL: the brokers as seen from this process, when Connect reaches them under another address.
  const kafkaUrl = process.env.CLI_KAFKA_URL || applicationCredentials.kafka_url;
  if (!kafkaUrl) {
    return null;
  }

  const enableSasl =
    applicationCredentials.enable_kafka_sasl === 'true' || applicationCredentials.enable_kafka_sasl === true;
  const securityProtocol =
    applicationCredentials.kafka_security_protocol || (enableSasl ? SASL_SSL_PROTOCOL : PLAINTEXT_PROTOCOL);
  const options: KafkaClientOptions = {
    clientId: KAFKA_DOCTOR_CLIENT_ID,
    brokers: kafkaUrl.split(',').map((broker) => broker.trim()),
    ssl: securityProtocol.includes('SSL'),
    connectionTimeout: 15_000,
    requestTimeout: 30_000,
    retry: { retries: 2 },
  };

  if (enableSasl) {
    const mechanismName = applicationCredentials.kafka_sasl_mechanism || DEFAULT_SASL_MECHANISM;
    const mechanism = SASL_MECHANISM_MAP[mechanismName];
    if (!mechanism) {
      throw new Error(`Unsupported SASL mechanism for doctor: ${mechanismName}`);
    }
    options.sasl = {
      mechanism,
      username: applicationCredentials.aws_msk_username as string,
      password: applicationCredentials.aws_msk_password as string,
    };
  }

  return options;
};

/** Checks (and with --repair fixes) the cleanup.policy of the Connect internal topics. */
export class KafkaTopicPolicyChecker implements TopicCheckerPort {
  private readonly kafkaFactory: KafkaFactory;

  constructor(
    readonly clientOptions: KafkaClientOptions,
    readonly topics: string[],
    { kafkaFactory = defaultKafkaFactory }: { kafkaFactory?: KafkaFactory } = {},
  ) {
    this.kafkaFactory = kafkaFactory;
  }

  /** @returns null when the credentials hold no broker URL. */
  static fromCredentials(
    applicationCredentials: ApplicationCredentials,
    topics: string[] = resolveInternalTopics(),
    deps: { kafkaFactory?: KafkaFactory } = {},
  ): KafkaTopicPolicyChecker | null {
    const clientOptions = buildKafkaClientOptions(applicationCredentials);
    return clientOptions ? new KafkaTopicPolicyChecker(clientOptions, topics, deps) : null;
  }

  async withAdmin<T>(fn: (admin: KafkaAdminLike) => Promise<T>): Promise<T> {
    const admin = this.kafkaFactory(this.clientOptions).admin();
    await admin.connect();
    try {
      return await fn(admin);
    } finally {
      await admin.disconnect();
    }
  }

  async describe(): Promise<TopicPolicy[]> {
    return this.withAdmin(async (admin) => {
      const response = await admin.describeConfigs({
        includeSynonyms: false,
        resources: this.topics.map((topic) => ({ type: ConfigResourceTypes.TOPIC, name: topic })),
      });
      return (response.resources || []).map(parseDescribeConfigsResource);
    });
  }

  /** Re-asserts cleanup.policy=compact on one topic, preserving its other overrides. */
  async compact(topic: string, dynamicEntries: TopicConfigEntry[] = []): Promise<CompactTopicResult> {
    const configEntries = buildCompactConfigEntries(dynamicEntries);
    logger.info('Setting %s=%s on topic %s', CLEANUP_POLICY_CONFIG_NAME, REQUIRED_CLEANUP_POLICY, topic);

    return this.withAdmin(async (admin) => {
      await admin.alterConfigs({
        validateOnly: false,
        resources: [{ type: ConfigResourceTypes.TOPIC, name: topic, configEntries }],
      });
      return { topic, configEntries };
    });
  }
}
