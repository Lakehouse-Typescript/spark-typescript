import type { TaskContext } from './execution.js';

function emptyCounters() {
  return {
    combineInputRecords: 0, combineOutputRecords: 0,
    spillRuns: 0, spillBytesWritten: 0, spillBytesRead: 0,
    peakMapKeys: 0, peakReduceKeys: 0,
  };
}

export interface SparkTaskMetrics extends Readonly<ReturnType<typeof emptyCounters>> {
  readonly stageId: number;
  readonly partitionId: number;
  readonly attemptNumber: number;
  readonly durationMs: number;
  readonly status: 'succeeded' | 'failed';
}

const attempts = new WeakMap<TaskContext, ReturnType<typeof emptyCounters> & { started: number }>();

export function startAttempt(task: TaskContext): void {
  attempts.set(task, { ...emptyCounters(), started: performance.now() });
}

export function combineCounters(task: TaskContext | undefined) {
  return task && attempts.get(task);
}

export function finishAttempt(task: TaskContext, status: SparkTaskMetrics['status']): SparkTaskMetrics {
  const { started, ...counts } = attempts.get(task)!;
  attempts.delete(task);
  return Object.freeze({
    stageId: task.stageId, partitionId: task.partitionId, attemptNumber: task.attemptNumber,
    durationMs: performance.now() - started, status, ...counts,
  });
}
