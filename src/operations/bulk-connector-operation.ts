import { logger } from '../logger/logger.js';
import { messageOf, sleep, type ConnectorActionResult } from './operation.js';

export interface BulkAction {
  /** Verb for the failure log, e.g. `remove`. */
  verb: string;
  /** Action recorded on success, e.g. `deleted`. */
  doneAction: string;
  apply: (connectorName: string) => Promise<unknown>;
  /** Pause after each connector, so the Connect herder is not hammered. */
  pauseMs?: number;
}

/** Applies one action to every given connector, one by one, recording success or failure per connector. */
export const applyToAllConnectors = async (
  connectorNames: string[],
  { verb, doneAction, apply, pauseMs = 0 }: BulkAction,
): Promise<Record<string, ConnectorActionResult>> => {
  const results: Record<string, ConnectorActionResult> = {};
  for (const connectorName of connectorNames) {
    try {
      await apply(connectorName);
      results[connectorName] = { action: doneAction };
    } catch (error) {
      logger.error(`Failed to ${verb} connector ${connectorName}: ${messageOf(error)}`);
      results[connectorName] = { action: 'failed', error: messageOf(error) };
    }
    if (pauseMs > 0) {
      await sleep(pauseMs);
    }
  }
  return results;
};

export const countAction = (results: Record<string, ConnectorActionResult>, action: string): number =>
  Object.values(results).filter((result) => result.action === action).length;
