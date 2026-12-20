import { SparkError } from './errors.js';

export interface ShuffleFetchFailure {
  readonly contextId: string;
  readonly shuffleId: string;
  readonly mapPartitionId: number;
  readonly attemptNumber: number;
  readonly endpoint: string;
}

export class ShuffleFetchError extends SparkError {
  readonly failure: ShuffleFetchFailure;

  constructor(failure: ShuffleFetchFailure, message: string, options?: ErrorOptions) {
    super('TASK_FAILED', message, options);
    this.name = 'ShuffleFetchError';
    this.failure = failure;
  }
}

export function isShuffleFetchFailure(value: unknown): value is ShuffleFetchFailure {
  if (value === null || typeof value !== 'object') return false;
  const failure = value as Partial<ShuffleFetchFailure>;
  return typeof failure.contextId === 'string' && typeof failure.shuffleId === 'string' &&
    typeof failure.endpoint === 'string' && Number.isSafeInteger(failure.mapPartitionId) &&
    failure.mapPartitionId! >= 0 && Number.isSafeInteger(failure.attemptNumber) &&
    failure.attemptNumber! >= 0;
}
