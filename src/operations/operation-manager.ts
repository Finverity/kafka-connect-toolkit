import { logger } from '../logger/logger.js';
import { InitOperation } from './init-operation.js';
import type { Operation, OperationContext, OperationName, OperationResult } from './operation.js';
import { PrepareOperation } from './prepare-operation.js';
import { RemoveAllOperation } from './remove-all-operation.js';
import { RenderOperation } from './render-operation.js';
import { ResumeAllOperation } from './resume-all-operation.js';
import { StatusOperation } from './status-operation.js';
import { StopAllOperation } from './stop-all-operation.js';
import { SyncOperation } from './sync-operation.js';
import { DoctorOperation } from './doctor-operation.js';

/** Dispatches an operation by name. Pass `overrides` to replace or add operations. */
export class OperationManager {
  private readonly operations: Record<string, Operation>;

  constructor(overrides: Partial<Record<OperationName, Operation>> = {}) {
    const sync = new SyncOperation();
    this.operations = {
      status: new StatusOperation(),
      removeAll: new RemoveAllOperation(),
      init: new InitOperation(),
      sync,
      plan: sync,
      stopAll: new StopAllOperation(),
      resumeAll: new ResumeAllOperation(),
      doctor: new DoctorOperation(),
      prepare: new PrepareOperation(),
      render: new RenderOperation(),
      ...overrides,
    };
  }

  async execute(operationType: OperationName, context: OperationContext): Promise<OperationResult> {
    const operation = this.operations[operationType];
    if (!operation) {
      throw new Error(`Unknown operation type: ${operationType}`);
    }
    logger.info('Executing %s operation', operationType);
    return operation.execute(context);
  }
}
