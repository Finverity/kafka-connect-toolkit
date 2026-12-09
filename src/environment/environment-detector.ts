export interface EnvironmentInfo {
  nodeEnv: string;
  isLocal: boolean;
  /** Kept for backward compatibility: true for every non-local environment. */
  isAws: boolean;
  name: string;
  type: 'kafka-connect';
}

export const LOCAL_ENVIRONMENT = 'local';

/** `NODE_ENV` (default `local`) decides where credentials come from by default. */
export const isLocalEnvironment = (): boolean => (process.env.NODE_ENV || LOCAL_ENVIRONMENT) === LOCAL_ENVIRONMENT;

export class EnvironmentDetector {
  detect(): EnvironmentInfo {
    const nodeEnv = process.env.NODE_ENV || LOCAL_ENVIRONMENT;
    const isLocal = nodeEnv === LOCAL_ENVIRONMENT;
    return {
      nodeEnv,
      isLocal,
      isAws: !isLocal,
      name: isLocal ? 'Local Environment' : `Deployed Environment (${nodeEnv})`,
      type: 'kafka-connect',
    };
  }
}
