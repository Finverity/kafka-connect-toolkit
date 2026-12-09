import { describe, expect, it } from 'vitest';
import { KafkaAuthStrategyFactory } from '../kafka-auth-strategy-factory.js';
import { isSaslEnabled } from '../kafka-auth-strategy.js';
import { PlaintextAuthStrategy } from '../plaintext-auth-strategy.js';
import { SaslPlainAuthStrategy } from '../sasl-plain-auth-strategy.js';
import { SaslScramAuthStrategy } from '../sasl-scram-auth-strategy.js';
import type { ApplicationCredentials } from '../../types.js';

const mockSaslCredentials: ApplicationCredentials = {
  enable_kafka_sasl: 'true',
  aws_msk_username: 'alice',
  aws_msk_password: 's3cret',
};

const mockStores: ApplicationCredentials = {
  kafka_ssl_truststore_location: '/certs/truststore.jks',
  kafka_ssl_truststore_password: 'trust-pw',
  kafka_ssl_keystore_location: '/certs/keystore.jks',
  kafka_ssl_keystore_password: 'key-store-pw',
  kafka_ssl_key_password: 'key-pw',
};

describe('isSaslEnabled', () => {
  it('accepts the string and the boolean form', () => {
    expect(isSaslEnabled({ enable_kafka_sasl: 'true' })).toBe(true);
    expect(isSaslEnabled({ enable_kafka_sasl: true })).toBe(true);
    expect(isSaslEnabled({ enable_kafka_sasl: 'false' })).toBe(false);
    expect(isSaslEnabled({})).toBe(false);
  });
});

describe('KafkaAuthStrategyFactory', () => {
  it('picks plaintext when SASL is off', () => {
    expect(KafkaAuthStrategyFactory.create({})).toBeInstanceOf(PlaintextAuthStrategy);
  });

  it('picks SCRAM-SHA-512 by default when SASL is on', () => {
    const actual = KafkaAuthStrategyFactory.create(mockSaslCredentials).buildConfig(mockSaslCredentials, 'p');

    expect(actual['p.sasl.mechanism']).toBe('SCRAM-SHA-512');
  });

  it.each([
    ['PLAIN', SaslPlainAuthStrategy],
    ['SCRAM-SHA-256', SaslScramAuthStrategy],
    ['SCRAM-SHA-512', SaslScramAuthStrategy],
  ])('picks the %s strategy', (inputMechanism, expectedClass) => {
    const actual = KafkaAuthStrategyFactory.create({ ...mockSaslCredentials, kafka_sasl_mechanism: inputMechanism });

    expect(actual).toBeInstanceOf(expectedClass);
  });

  it('refuses an unknown mechanism', () => {
    expect(() => KafkaAuthStrategyFactory.create({ ...mockSaslCredentials, kafka_sasl_mechanism: 'GSSAPI' })).toThrow(
      'Unsupported SASL mechanism: GSSAPI',
    );
  });
});

describe('PlaintextAuthStrategy', () => {
  it('only sets the protocol', () => {
    expect(new PlaintextAuthStrategy().buildConfig({}, 'consumer.override')).toEqual({
      'consumer.override.security.protocol': 'PLAINTEXT',
    });
  });
});

describe('SaslPlainAuthStrategy', () => {
  const strategy = new SaslPlainAuthStrategy();

  it('builds the PLAIN JAAS line over SASL_SSL', () => {
    expect(strategy.buildConfig(mockSaslCredentials, 'p')).toEqual({
      'p.security.protocol': 'SASL_SSL',
      'p.sasl.mechanism': 'PLAIN',
      'p.sasl.jaas.config':
        'org.apache.kafka.common.security.plain.PlainLoginModule required username="alice" password="s3cret";',
    });
  });

  it('adds the stores over SASL_SSL, and the endpoint algorithm only when set', () => {
    const actualWithout = strategy.buildConfig({ ...mockSaslCredentials, ...mockStores }, 'p');
    const actualWith = strategy.buildConfig(
      { ...mockSaslCredentials, kafka_ssl_endpoint_identification_algorithm: 'https' },
      'p',
    );

    expect(actualWithout).toMatchObject({
      'p.ssl.truststore.location': '/certs/truststore.jks',
      'p.ssl.truststore.password': 'trust-pw',
      'p.ssl.keystore.location': '/certs/keystore.jks',
      'p.ssl.keystore.password': 'key-store-pw',
      'p.ssl.key.password': 'key-pw',
    });
    expect('p.ssl.endpoint.identification.algorithm' in actualWithout).toBe(false);
    expect(actualWith['p.ssl.endpoint.identification.algorithm']).toBe('https');
  });

  it('adds no TLS settings over SASL_PLAINTEXT', () => {
    const actual = strategy.buildConfig(
      { ...mockSaslCredentials, ...mockStores, kafka_security_protocol: 'SASL_PLAINTEXT' },
      'p',
    );

    expect(Object.keys(actual)).toEqual(['p.security.protocol', 'p.sasl.mechanism', 'p.sasl.jaas.config']);
  });
});

describe('SaslScramAuthStrategy', () => {
  it('builds the SCRAM JAAS line, the stores and always verifies the host name', () => {
    const actual = new SaslScramAuthStrategy('SCRAM-SHA-256').buildConfig(
      { ...mockSaslCredentials, ...mockStores },
      'p',
    );

    expect(actual).toEqual({
      'p.security.protocol': 'SASL_SSL',
      'p.sasl.mechanism': 'SCRAM-SHA-256',
      'p.sasl.jaas.config':
        'org.apache.kafka.common.security.scram.ScramLoginModule required username="alice" password="s3cret";',
      'p.ssl.truststore.location': '/certs/truststore.jks',
      'p.ssl.truststore.password': 'trust-pw',
      'p.ssl.keystore.location': '/certs/keystore.jks',
      'p.ssl.keystore.password': 'key-store-pw',
      'p.ssl.key.password': 'key-pw',
      'p.ssl.endpoint.identification.algorithm': 'https',
    });
  });

  it('defaults to SCRAM-SHA-512, keeps an explicit protocol, and skips a truststore password that is not set', () => {
    const actual = new SaslScramAuthStrategy().buildConfig(
      { ...mockSaslCredentials, kafka_security_protocol: 'SASL_PLAINTEXT', kafka_ssl_truststore_location: '/t.jks' },
      'p',
    );

    expect(actual['p.sasl.mechanism']).toBe('SCRAM-SHA-512');
    expect(actual['p.security.protocol']).toBe('SASL_PLAINTEXT');
    expect(actual['p.ssl.truststore.location']).toBe('/t.jks');
    expect('p.ssl.truststore.password' in actual).toBe(false);
  });
});
