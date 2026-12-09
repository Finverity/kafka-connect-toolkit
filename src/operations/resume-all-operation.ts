import { CONNECTOR_STATE } from '../config/constants.js';
import { logger } from '../logger/logger.js';
import type { KafkaConnectService } from '../services/kafka-connect-service.js';
import { applyToAllConnectors, countAction } from './bulk-connector-operation.js';
import { Operation, type OperationContext, type OperationResult } from './operation.js';

/** Time budget of the post-resume health summary, shared by ALL resumed connectors. */
export const RESUME_HEALTH_CHECK_BUDGET_MS = 30_000;
const RESUME_PAUSE_MS = 300;

/** Resumes every connector, then reports (without failing) the ones that do not come back RUNNING. */
export class ResumeAllOperation extends Operation {
  async execute({ connectorService, environment }: OperationContext): Promise<OperationResult> {
    const existingConnectors = await connectorService.getExistingConnectors();
    if (existingConnectors.length === 0) {
      logger.info('No connectors found to resume');
      return {
        operation: 'resumeAll',
        total_resumed: 0,
        failed: 0,
        not_running: [],
        details: [],
        environment: environment.name,
      };
    }
    logger.info(`Found ${existingConnectors.length} connectors to resume`);
    const results = await applyToAllConnectors(existingConnectors, {
      verb: 'resume',
      doneAction: 'resumed',
      pauseMs: RESUME_PAUSE_MS,
      apply: async (name) => {
        await connectorService.resumeConnector(name);
        logger.info(`Successfully resumed connector: ${name}`);
      },
    });
    const resumedNames = Object.entries(results)
      .filter(([, result]) => result.action === 'resumed')
      .map(([connectorName]) => connectorName);
    const notRunning = await this.verifyRunning(connectorService, resumedNames);
    return {
      operation: 'resumeAll',
      total_resumed: resumedNames.length,
      failed: countAction(results, 'failed'),
      not_running: notRunning,
      results,
      environment: environment.name,
    };
  }

  /**
   * Waits (bounded) for every resumed connector and its tasks to be RUNNING and logs the stragglers
   * as ONE warning. Never fails the operation: a straggler needs a human decision, not a rollback.
   */
  async verifyRunning(
    connectorService: KafkaConnectService,
    resumedNames: string[],
  ): Promise<Array<{ name: string; state: string }>> {
    if (resumedNames.length === 0) {
      return [];
    }
    const { reached, notReached } = await connectorService.waitForConnectorsState(
      resumedNames,
      CONNECTOR_STATE.RUNNING,
      RESUME_HEALTH_CHECK_BUDGET_MS,
    );
    if (notReached.length === 0) {
      logger.info(`✅ All ${reached.length} resumed connectors are RUNNING`);
      return [];
    }
    const summary = notReached.map(({ name, state }) => `${name} (${state})`).join('; ');
    logger.warn(
      `⚠️ ${notReached.length} of ${resumedNames.length} resumed connectors are not RUNNING after ${RESUME_HEALTH_CHECK_BUDGET_MS}ms: ${summary}`,
    );
    return notReached;
  }
}
