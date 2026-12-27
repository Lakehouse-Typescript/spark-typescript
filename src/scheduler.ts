import {
  EvaluationContext,
  TaskContext,
} from './execution.js';
import type { TaskScheduler } from './execution.js';
import type { SparkContext } from './context.js';
import type { RDD } from './rdd.js';

export interface SparkStagePlan {
  readonly stageId: number;
  readonly kind: 'result' | 'shuffle-map';
  readonly rootRDDId: number;
  readonly rddIds: readonly number[];
  readonly numTasks: number;
  readonly parentStageIds: readonly number[];
}

export interface SparkJobPlan {
  readonly rddId: number;
  readonly resultStageId: number;
  readonly stages: readonly SparkStagePlan[];
}

export interface PartitionTask<T> {
  readonly partitionId: number;
  readonly stageId?: number;
  readonly run: (
    taskContext: TaskContext,
    evaluation: EvaluationContext,
  ) => Promise<T>;
}

export async function runTasks<T>(options: {
  readonly sparkContext: SparkContext;
  readonly jobId: number;
  readonly parallelism: number;
  readonly maxFailures?: number;
  readonly taskTimeoutMs?: number;
  readonly stageId?: number;
  readonly stageForRDD?: (rddId: number) => number | undefined;
  readonly scheduler?: TaskScheduler;
  readonly tasks: readonly PartitionTask<T>[];
  readonly signal?: AbortSignal;
  /** Consume successful results as they arrive and release them immediately. */
  readonly onResult?: (partitionId: number, result: T) => void;
}): Promise<T[]> {
  const controller = new AbortController();
  const onAbort = (): void => controller.abort(options.signal?.reason);
  if (options.signal?.aborted) onAbort();
  else options.signal?.addEventListener('abort', onAbort, { once: true });

  const maxFailures = options.maxFailures ?? 4;
  const evaluation = new EvaluationContext(
    options.sparkContext,
    options.jobId,
    controller.signal,
    {
      parallelism: options.parallelism,
      maxFailures,
      ...(options.taskTimeoutMs === undefined ? {} : { taskTimeoutMs: options.taskTimeoutMs }),
      ...(options.scheduler === undefined ? {} : { scheduler: options.scheduler }),
      ...(options.stageForRDD === undefined
        ? {}
        : { stageForRDD: options.stageForRDD }),
      onTaskFailure: (error) => controller.abort(error),
    },
  );
  const results = options.onResult ? [] : new Array<T>(options.tasks.length);
  let nextTask = 0;
  let firstError: unknown;
  let failed = false;

  const runWorker = async (): Promise<void> => {
    while (!controller.signal.aborted) {
      const taskIndex = nextTask;
      nextTask += 1;
      const task = options.tasks[taskIndex];
      if (task === undefined) return;
      try {
        const result = await runTaskWithRetries({
          task,
          jobId: options.jobId,
          stageId: task.stageId ?? options.stageId ?? 0,
          maxFailures,
          signal: controller.signal,
          evaluation,
        });
        if (options.onResult) options.onResult(task.partitionId, result);
        else results[taskIndex] = result;
      } catch (error) {
        if (!failed) firstError = error;
        failed = true;
        controller.abort(error);
        return;
      }
    }
  };

  const workerCount = Math.min(options.parallelism, options.tasks.length);
  try {
    await Promise.all(
      Array.from({ length: workerCount }, () => runWorker()),
    );
    if (failed) throw firstError;
    controller.signal.throwIfAborted();
    return results;
  } finally {
    options.signal?.removeEventListener('abort', onAbort);
    await evaluation.cleanup();
  }
}

export async function runTaskWithRetries<T>(options: {
  readonly task: PartitionTask<T>;
  readonly jobId: number;
  readonly stageId: number;
  readonly maxFailures: number;
  readonly signal: AbortSignal;
  readonly evaluation: EvaluationContext;
}): Promise<T> {
  return options.evaluation.runTask({
    jobId: options.jobId,
    stageId: options.stageId,
    partitionId: options.task.partitionId,
    maxFailures: options.maxFailures,
    signal: options.signal,
    run: (taskContext) => options.task.run(taskContext, options.evaluation),
  });
}

export function buildJobPlan(rdd: RDD<unknown>): SparkJobPlan {
  const stages: SparkStagePlan[] = [];
  const stageByRoot = new Map<number, SparkStagePlan>();
  const building = new Set<number>();
  const pending: {
    readonly root: RDD<unknown>;
    readonly kind: SparkStagePlan['kind'];
    readonly members: Map<number, RDD<unknown>>;
    readonly parents: RDD<unknown>[];
    nextParent: number;
  }[] = [];

  const enterStage = (root: RDD<unknown>, kind: SparkStagePlan['kind']): void => {
    if (building.has(root.id)) {
      throw new Error(`RDD lineage contains a cycle at RDD ${root.id}`);
    }
    building.add(root.id);
    const members = new Map<number, RDD<unknown>>([[root.id, root]]);
    const shuffleParents = new Map<number, RDD<unknown>>();
    const lineage = [{ rdd: root, nextDependency: 0 }];
    while (lineage.length > 0) {
      const current = lineage.at(-1)!;
      const dependency = current.rdd.dependencies[current.nextDependency++];
      if (dependency === undefined) {
        lineage.pop();
      } else if (dependency.kind === 'shuffle') {
        shuffleParents.set(dependency.rdd.id, dependency.rdd);
      } else if (!members.has(dependency.rdd.id)) {
        members.set(dependency.rdd.id, dependency.rdd);
        lineage.push({ rdd: dependency.rdd, nextDependency: 0 });
      }
    }
    pending.push({ root, kind, members, parents: [...shuffleParents.values()], nextParent: 0 });
  };

  enterStage(rdd, 'result');
  while (pending.length > 0) {
    const current = pending.at(-1)!;
    const parent = current.parents[current.nextParent++];
    if (parent !== undefined) {
      if (!stageByRoot.has(parent.id)) enterStage(parent, 'shuffle-map');
      continue;
    }
    const stage: SparkStagePlan = {
      stageId: stages.length,
      kind: current.kind,
      rootRDDId: current.root.id,
      rddIds: [...current.members.keys()],
      numTasks: current.root.numPartitions,
      parentStageIds: current.parents.map((parentRoot) => stageByRoot.get(parentRoot.id)!.stageId),
    };
    stages.push(stage);
    stageByRoot.set(current.root.id, stage);
    building.delete(current.root.id);
    pending.pop();
  }
  return { rddId: rdd.id, resultStageId: stageByRoot.get(rdd.id)!.stageId, stages };
}
