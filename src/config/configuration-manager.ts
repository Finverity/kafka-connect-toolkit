import { resolve } from 'node:path';
import { loadConfig, type TemplateVariables } from './config-loader.js';
import { validateConfig } from './config-validator.js';
import { fillMissingDbConfig } from './fill-database-config.js';
import type { Credentials, ExtendedConfig, ToolkitConfig } from '../types.js';

/** Loads, validates and extends the configuration with credentials. */
export class ConfigurationManager {
  /**
   * @param configFile - Path of the root configuration file, relative to `baseDir`.
   * @param baseDir - Directory relative paths are resolved against. Defaults to the working directory.
   */
  load(configFile: string, templateVariables: TemplateVariables = {}, baseDir: string = process.cwd()): ToolkitConfig {
    return loadConfig(resolve(baseDir, configFile), templateVariables);
  }

  validate(config: unknown): void {
    validateConfig(config);
  }

  extend(config: ToolkitConfig, credentials: Partial<Credentials>): ExtendedConfig {
    const extendedConfig = fillMissingDbConfig(config, credentials.databases || {});
    return {
      ...extendedConfig,
      applicationCredentials: credentials.application || {},
      project_name: credentials.application?.project_name,
    };
  }
}
