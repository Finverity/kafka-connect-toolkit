import { existsSync, readdirSync, readFileSync, statSync } from 'node:fs';
import { dirname, extname, join, resolve } from 'node:path';
import * as ejs from 'ejs';
import yaml from 'js-yaml';
import { logger } from '../logger/logger.js';
import type { KafkaConnectSection, ServiceConfig, ToolkitConfig } from '../types.js';

/** Variables a configuration file can reference as `<%= name %>`. */
export type TemplateVariables = Record<string, unknown>;

type YamlObject = Record<string, unknown>;

const YAML_EXTENSIONS = new Set(['.yaml', '.yml']);
const INCLUDE_TAG = '!include';
const INCLUDE_DIR_TAG = '!include_dir';

const isObject = (value: unknown): value is YamlObject =>
  typeof value === 'object' && value !== null && !Array.isArray(value);

/**
 * Reads one YAML file: renders it as an EJS template first, then parses it with the
 * `!include <file>` and `!include_dir <directory>` tags resolved relative to that file.
 */
export const loadYamlFile = (filePath: string, templateVariables: TemplateVariables = {}): unknown => {
  if (!existsSync(filePath)) {
    throw new Error(`Configuration file not found: ${filePath}`);
  }
  const rendered = ejs.render(readFileSync(filePath, 'utf8'), templateVariables);
  const parsed = yaml.load(rendered, {
    filename: filePath,
    schema: buildSchema(dirname(filePath), templateVariables),
  });
  return parsed ?? {};
};

const buildSchema = (baseDir: string, templateVariables: TemplateVariables): yaml.Schema =>
  yaml.DEFAULT_SCHEMA.extend([
    new yaml.Type(INCLUDE_TAG, {
      kind: 'scalar',
      resolve: (data: unknown) => typeof data === 'string' && data.trim().length > 0,
      construct: (data: string) => loadYamlFile(resolve(baseDir, data.trim()), templateVariables),
    }),
    new yaml.Type(INCLUDE_DIR_TAG, {
      kind: 'scalar',
      resolve: (data: unknown) => typeof data === 'string' && data.trim().length > 0,
      construct: (data: string) => loadYamlDirectory(resolve(baseDir, data.trim()), templateVariables),
    }),
  ]);

/** Merges the top-level keys of every `*.yaml` / `*.yml` file of a directory, in file-name order. */
const loadYamlDirectory = (directory: string, templateVariables: TemplateVariables): YamlObject => {
  if (!existsSync(directory) || !statSync(directory).isDirectory()) {
    throw new Error(`Configuration directory not found: ${directory}`);
  }
  const merged: YamlObject = {};
  const files = readdirSync(directory)
    .filter((file) => YAML_EXTENSIONS.has(extname(file).toLowerCase()))
    .sort();
  for (const file of files) {
    const content = loadYamlFile(join(directory, file), templateVariables);
    if (!isObject(content)) {
      throw new Error(`${join(directory, file)} must contain a mapping of services`);
    }
    Object.assign(merged, content);
  }
  return merged;
};

/**
 * A service entry is either the service itself (it has `db_name`) or a map of services, which is
 * what `name: !include services/name.yaml` yields when that file starts with `name:` itself.
 */
const flattenServices = (services: YamlObject): Record<string, ServiceConfig> => {
  const flat: Record<string, ServiceConfig> = {};
  for (const [name, value] of Object.entries(services)) {
    if (!isObject(value)) {
      throw new Error(`Service "${name}" must be a mapping`);
    }
    if ('db_name' in value) {
      flat[name] = value as ServiceConfig;
      continue;
    }
    const nested = Object.entries(value);
    if (nested.length > 0 && nested.every(([, inner]) => isObject(inner))) {
      Object.assign(flat, Object.fromEntries(nested) as Record<string, ServiceConfig>);
      continue;
    }
    flat[name] = value as ServiceConfig;
  }
  return flat;
};

/**
 * Loads the configuration and normalises it.
 *
 * The root file holds the base settings either inline or under `base:` (typically
 * `base: !include config/base.yaml`), and the services under `services:` (or `connectors:`),
 * each inline, through `!include`, or all at once through `!include_dir`.
 * `default_connector_settings` are applied under every service, the service winning.
 */
export const loadConfig = (configFilePath: string, templateVariables: TemplateVariables = {}): ToolkitConfig => {
  logger.debug('Loading configuration from %s', configFilePath);
  const root = loadYamlFile(configFilePath, templateVariables);
  if (!isObject(root)) {
    throw new Error(`Configuration ${configFilePath} must be a YAML mapping`);
  }

  const base = isObject(root.base) ? root.base : root;
  const rawServices = isObject(root.services) ? root.services : isObject(root.connectors) ? root.connectors : {};
  const services = flattenServices(rawServices);
  const defaults = isObject(base.default_connector_settings) ? base.default_connector_settings : undefined;

  if (defaults) {
    for (const [serviceName, serviceConfig] of Object.entries(services)) {
      services[serviceName] = { ...defaults, ...serviceConfig } as ServiceConfig;
      logger.debug('Applied default connector settings to service: %s', serviceName);
    }
  }

  const config: ToolkitConfig = {
    kafka_connect: base.kafka_connect as KafkaConnectSection,
    default_connector_settings: defaults,
    naming: base.naming as Record<string, string> | undefined,
    connectors: services,
  };

  logger.info('Successfully loaded configuration');
  logger.debug('Loaded %s service configurations', Object.keys(services).length);
  return config;
};
