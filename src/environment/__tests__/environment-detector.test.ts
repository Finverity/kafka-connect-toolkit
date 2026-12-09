import { afterEach, beforeEach, describe, expect, it } from 'vitest';
import { EnvironmentDetector, isLocalEnvironment } from '../environment-detector.js';
import { isolateEnv } from '../../../test/helpers/env.js';

describe('EnvironmentDetector', () => {
  let restoreEnv: () => void;

  beforeEach(() => {
    restoreEnv = isolateEnv();
  });

  afterEach(() => restoreEnv());

  it('is local without NODE_ENV', () => {
    expect(new EnvironmentDetector().detect()).toEqual({
      nodeEnv: 'local',
      isLocal: true,
      isAws: false,
      name: 'Local Environment',
      type: 'kafka-connect',
    });
    expect(isLocalEnvironment()).toBe(true);
  });

  it('is deployed for any other NODE_ENV', () => {
    process.env.NODE_ENV = 'production';

    expect(new EnvironmentDetector().detect()).toEqual({
      nodeEnv: 'production',
      isLocal: false,
      isAws: true,
      name: 'Deployed Environment (production)',
      type: 'kafka-connect',
    });
    expect(isLocalEnvironment()).toBe(false);
  });
});
