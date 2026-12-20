import { availableParallelism } from 'node:os';
import { randomUUID } from 'node:crypto';
import { deserialize, serialize } from 'node:v8';
import { createReadStream } from 'node:fs';
import { mkdir, open, readFile, readdir, rm, stat, writeFile } from 'node:fs/promises';
import { join, resolve } from 'node:path';
import { createInterface } from 'node:readline';
import { Broadcast } from './broadcast.js';
import { SparkConf } from './conf.js';
import { DoubleAccumulator, LongAccumulator } from './accumulator.js';
import {
  isSparkErrorCode,
  SparkError,
  invalidArgument,
} from './errors.js';
import {
  collectAsync,
  EvaluationContext,
  nextWithSignal,
  TaskContext,
  TaskScheduler,
  waitWithSignal,
} from './execution.js';
import type {
  MaybePromise,
  RemoteAccumulatorUpdate,
  TaskAccumulator,
} from './execution.js';
import { buildJobPlan, runTaskWithRetries, runTasks } from './scheduler.js';
import type { SparkJobPlan } from './scheduler.js';
import { RDD } from './rdd.js';
import type { PartitionCompute, RDDDependency } from './rdd.js';
import { PairRDD } from './pair-rdd.js';
import type { Pair } from './pair-rdd.js';
import { isShuffleFetchFailure, ShuffleFetchError } from './shuffle-fetch.js';
import type { ShuffleFetchFailure } from './shuffle-fetch.js';
import { INTERNAL_FACTORY_TOKEN, isInternalFactoryToken } from './internal.js';
import {
  createCoordinatorPlanProvider,
  createParallelizedPlan,
  createRangePlan,
  defineRemoteTask,
  getRemoteBroadcastCaptures,
  selectRemotePartition,
} from './remote.js';

const remoteCleanupTimeoutMs = 5_000;
import type {
  RemoteAccumulatorCapture,
  RemoteBroadcastCapture,
  RemoteFunctionDescriptor,
  RemoteMapSideCombineDescriptor,
  RemoteRDDPlan,
  RemoteRDDPlanProvider,
  RemoteShuffleMapOutput,
  RemoteShuffleOutputDescriptor,
} from './remote.js';

export interface RunJobOptions {
  readonly signal?: AbortSignal;
}

/** @internal */
interface ManagedBroadcast {
  _destroyFromContext(): void;
}

interface RemoteTaskAttempt {
  readonly jobId: number;
  readonly stageId: number;
  readonly partitionId: number;
  readonly attemptNumber: number;
  readonly signal: AbortSignal;
}

/** Coordinates local RDD creation and action execution. */
export class SparkContext {
  readonly conf: SparkConf;
  readonly appName: string;
  readonly master: string;
  readonly defaultParallelism: number;
  readonly defaultMinPartitions: number;
  readonly #maxTaskConcurrency: number;
  readonly #taskScheduler: TaskScheduler;
  readonly #maxTaskFailures: number;
  readonly #executorUrls: readonly string[];
  readonly #executorToken: string | undefined;
  readonly #remoteContextId = randomUUID();
  readonly #stopController = new AbortController();
  readonly #broadcasts = new Set<ManagedBroadcast>();
  readonly #remoteBroadcastValues = new Map<number, unknown>();
  readonly #broadcastUploads = new Map<string, Promise<void>>();
  readonly #broadcastUses = new Map<string, Set<Promise<void>>>();
  readonly #broadcastDeletes = new Map<string, Promise<void>>();
  readonly #broadcastCleanup = new Set<Promise<void>>();
  readonly #accumulators = new Map<number, TaskAccumulator>();
  readonly #accumulatorKinds = new Map<number, RemoteAccumulatorCapture['__sparkAccumulator']>();
  readonly #accumulatorCaptures = new WeakMap<object, RemoteAccumulatorCapture>();
  readonly #checkpointing = new Map<number, Promise<void>>();
  readonly #remoteShuffles = new Map<string, (failure: ShuffleFetchFailure) => Promise<boolean>>();
  readonly #activeJobs = new Set<Promise<unknown>>();
  readonly #activeIterators = new Set<EvaluationContext>();
  #stopped = false;
  #stopPromise: Promise<void> | undefined;
  #checkpointDirectory: string | undefined;
  #nextRdd = 0;
  #nextJob = 0;
  #nextBroadcast = 0;
  #nextAccumulator = 0;
  #nextExecutor = 0;

  constructor(conf: SparkConf = new SparkConf()) {
    this.conf = conf.clone();
    this.appName = this.conf.get('spark.app.name', 'spark-typescript');
    this.master = this.conf.get('spark.master', 'local[*]');
    this.#executorUrls = parseExecutorUrls(this.conf.get('spark.executor.urls'));
    this.#executorToken = this.conf.get('spark.executor.token');
    if (this.master === 'remote') {
      if (this.#executorUrls.length === 0) {
        throw invalidArgument('Remote SparkContext requires executor URLs');
      }
      if ((this.#executorToken ?? '').trim().length < 16) {
        throw invalidArgument('Remote SparkContext requires an executor token of at least 16 characters');
      }
    } else if (this.#executorUrls.length > 0) {
      throw invalidArgument('Configure executor URLs with spark.master=remote');
    }
    const fallbackParallelism = this.master === 'remote'
      ? this.#executorUrls.length
      : availableParallelism();
    const masterOptions = resolveMaster(this.master, fallbackParallelism);
    this.#maxTaskConcurrency = masterOptions.parallelism;
    this.#taskScheduler = new TaskScheduler(this.#maxTaskConcurrency);
    const configured = this.conf.getInt(
      'spark.default.parallelism',
      this.#maxTaskConcurrency,
    );
    if (!Number.isSafeInteger(configured) || configured < 1) {
      throw invalidArgument('Default parallelism must be a positive safe integer');
    }
    this.defaultParallelism = configured;
    this.defaultMinPartitions = Math.min(configured, 2);
    this.#maxTaskFailures = masterOptions.maxFailures ?? this.conf.getInt(
      'spark.task.maxFailures',
      4,
    );
    if (!Number.isSafeInteger(this.#maxTaskFailures) || this.#maxTaskFailures < 1) {
      throw invalidArgument('Task failure limit must be a positive safe integer');
    }
  }

  get isStopped(): boolean {
    return this.#stopped;
  }

  get isRemote(): boolean {
    return this.#executorUrls.length > 0;
  }

  task<F>(fn: F, captures: Readonly<Record<string, unknown>> = {}): F {
    this.#assertActive();
    if (typeof fn !== 'function') return defineRemoteTask(fn, captures);
    if (!this.isRemote) return fn;
    if (captures === null || typeof captures !== 'object' || Array.isArray(captures) ||
      (Object.getPrototypeOf(captures) !== Object.prototype &&
        Object.getPrototypeOf(captures) !== null)) {
      return defineRemoteTask(fn, captures);
    }
    const remoteCaptures: Record<string, unknown> = {};
    for (const key of Reflect.ownKeys(captures)) {
      if (typeof key !== 'string') {
        throw invalidArgument('task() capture names must be strings');
      }
      const value = captures[key];
      if (value instanceof LongAccumulator || value instanceof DoubleAccumulator) {
        const descriptor = this.#accumulatorCaptures.get(value);
        if (descriptor === undefined) {
          throw invalidArgument('Remote tasks can capture accumulators created by this SparkContext');
        }
        remoteCaptures[key] = descriptor;
      } else if (value instanceof Broadcast) {
        if (!this.#broadcasts.has(value)) {
          throw invalidArgument('Remote tasks can capture broadcasts created by this SparkContext');
        }
        remoteCaptures[key] = {
          __sparkBroadcast: true,
          contextId: this.#remoteContextId,
          id: value.id,
        } satisfies RemoteBroadcastCapture;
      } else {
        remoteCaptures[key] = value;
      }
    }
    return defineRemoteTask(fn, remoteCaptures);
  }

  setCheckpointDir(path: string): void {
    this.#assertActive();
    validateInputPath(path);
    this.#checkpointDirectory = resolve(path);
  }

  getCheckpointDir(): string | null {
    this.#assertActive();
    return this.#checkpointDirectory ?? null;
  }

  parallelize<T>(values: Iterable<T>, numSlices = this.defaultParallelism): RDD<T> {
    this.#assertActive();
    validatePartitionCount(numSlices);
    const collected = Array.from(values);
    const partitions = Array.from({ length: numSlices }, (_, index) => {
      const start = Math.floor(index * collected.length / numSlices);
      const end = Math.floor((index + 1) * collected.length / numSlices);
      return collected.slice(start, end);
    });
    if (this.isRemote) {
      try {
        for (const partition of partitions) serialize(partition);
      } catch (error) {
        throw invalidArgument(
          `parallelize() values must be serializable for remote execution: ${error instanceof Error ? error.message : String(error)}`,
        );
      }
    }
    return this._createRDD(
      INTERNAL_FACTORY_TOKEN,
      'ParallelCollectionRDD',
      numSlices,
      [],
      async function* (partitionId, evaluation) {
        evaluation.signal.throwIfAborted();
        yield* partitions[partitionId] ?? [];
      },
      createParallelizedPlan(partitions),
    );
  }

  parallelizePairs<K, V>(
    pairs: Iterable<Pair<K, V>>,
    numSlices = this.defaultParallelism,
  ): PairRDD<K, V> {
    return this.parallelize(pairs, numSlices)
      .mapToPair(this.task((pair) => pair));
  }

  union<T>(rdds: Iterable<RDD<T>>): RDD<T> {
    this.#assertActive();
    const parents = Array.from(rdds);
    if (parents.length === 0) return this.emptyRDD<T>();
    if (parents.some((rdd) => rdd.context !== this)) {
      throw invalidArgument('RDDs in a union must use the same SparkContext');
    }

    const numPartitions = parents.reduce(
      (count, rdd) => count + rdd.numPartitions,
      0,
    );
    if (!Number.isSafeInteger(numPartitions)) {
      throw invalidArgument('union() would create too many partitions');
    }
    const offsets: number[] = [];
    let offset = 0;
    for (const rdd of parents) {
      offsets.push(offset);
      offset += rdd.numPartitions;
    }
    const parentForPartition = (partitionId: number): { readonly rdd: RDD<T>; readonly index: number } => {
      for (let index = parents.length - 1; index >= 0; index -= 1) {
        const rdd = parents[index]!;
        const start = offsets[index]!;
        if (partitionId >= start && partitionId < start + rdd.numPartitions) {
          return { rdd, index: partitionId - start };
        }
      }
      throw invalidArgument(`Union partition ${partitionId} is invalid`);
    };
    const remotePlan: RemoteRDDPlanProvider | undefined = this.isRemote
      ? async (partitionId, evaluation) => {
          const { rdd, index } = parentForPartition(partitionId);
          const plan = await rdd._remotePlanFor(index, evaluation);
          if (plan === undefined) {
            throw new SparkError('UNSUPPORTED_OPERATION', 'Remote union input has no worker plan');
          }
          return {
            source: {
              kind: 'union',
              parent: selectRemotePartition(plan, index),
              parentPartitionId: index,
              outputPartitionId: partitionId,
            },
            operations: [],
          };
        }
      : undefined;
    return this._createRDD(
      INTERNAL_FACTORY_TOKEN,
      'UnionRDD',
      numPartitions,
      parents.map((rdd) => ({ rdd: rdd as RDD<unknown>, kind: 'narrow' })),
      async function* (partitionId, evaluation) {
        const { rdd, index } = parentForPartition(partitionId);
        yield* rdd.computePartition(index, evaluation);
      },
      remotePlan,
    );
  }

  range(
    start: number,
    end: number,
    step?: number,
    numSlices?: number,
  ): RDD<number>;
  range(
    start: bigint,
    end: bigint,
    step?: bigint,
    numSlices?: number,
  ): RDD<bigint>;
  range(
    start: number | bigint,
    end: number | bigint,
    step?: number | bigint,
    numSlices = this.defaultParallelism,
  ): RDD<number | bigint> {
    this.#assertActive();
    validatePartitionCount(numSlices);
    if (typeof start !== typeof end ||
      (step !== undefined && typeof step !== typeof start)) {
      throw invalidArgument('range() requires start, end, and step to use one numeric type');
    }
    if (typeof start === 'number' &&
      (!Number.isSafeInteger(start) || !Number.isSafeInteger(end) ||
        (step !== undefined && !Number.isSafeInteger(step)))) {
      throw invalidArgument('range() number values must be safe integers');
    }

    const first = BigInt(start);
    const limit = BigInt(end);
    const increment = BigInt(step ?? (typeof start === 'bigint' ? 1n : 1));
    if (increment === 0n) throw invalidArgument('range() step must not be zero');
    const distance = increment > 0n ? limit - first : first - limit;
    const magnitude = increment > 0n ? increment : -increment;
    const length = distance <= 0n ? 0n : (distance + magnitude - 1n) / magnitude;
    const partitionCount = BigInt(numSlices);
    const baseSize = length / partitionCount;
    const extraItems = length % partitionCount;
    const outputBigInt = typeof start === 'bigint';

    return this._createRDD(
      INTERNAL_FACTORY_TOKEN,
      'ParallelRangeRDD',
      numSlices,
      [],
      async function* (partitionId, evaluation) {
        const index = BigInt(partitionId);
        const partitionSize = baseSize + (index < extraItems ? 1n : 0n);
        const offset = index * baseSize +
          (index < extraItems ? index : extraItems);
        let value = first + offset * increment;
        for (let emitted = 0n; emitted < partitionSize; emitted += 1n) {
          evaluation.signal.throwIfAborted();
          yield outputBigInt ? value : Number(value);
          value += increment;
        }
      },
      createRangePlan({
        kind: 'range',
        start: first,
        step: increment,
        baseSize,
        extraItems,
        outputBigInt,
        numPartitions: numSlices,
      }),
    );
  }

  textFile(path: string, minPartitions = this.defaultMinPartitions): RDD<string> {
    this.#assertActive();
    validateInputPath(path);
    validatePartitionCount(minPartitions);
    const source = resolve(path);
    const key = Symbol('textFile');
    return this._createRDD(
      INTERNAL_FACTORY_TOKEN,
      'TextFileRDD',
      minPartitions,
      [],
      async function* (partitionId, evaluation) {
        const partitions = await evaluation.getOrCreate(key, () =>
          buildTextFilePartitions(source, minPartitions, evaluation.signal),
        );
        for (const split of partitions[partitionId] ?? []) {
          yield* readTextSplit(split, evaluation.signal);
        }
      },
    );
  }

  wholeTextFiles(
    path: string,
    minPartitions = this.defaultMinPartitions,
  ): PairRDD<string, string> {
    return this.#filePairs(
      path,
      minPartitions,
      'WholeTextFilesRDD',
      (file, signal) => readFile(file, { encoding: 'utf8', signal }),
    );
  }

  binaryFiles(
    path: string,
    minPartitions = this.defaultMinPartitions,
  ): PairRDD<string, Uint8Array> {
    return this.#filePairs<Uint8Array>(
      path,
      minPartitions,
      'BinaryFilesRDD',
      (file, signal) => readFile(file, { signal }),
    );
  }

  #filePairs<T>(
    path: string,
    minPartitions: number,
    name: string,
    read: (file: string, signal: AbortSignal) => Promise<T>,
  ): PairRDD<string, T> {
    this.#assertActive();
    validateInputPath(path);
    validatePartitionCount(minPartitions);
    const source = resolve(path);
    const key = Symbol(name);
    return this._createPairRDD(INTERNAL_FACTORY_TOKEN, {
      name,
      numPartitions: minPartitions,
      dependencies: [],
      computePartition: async function* (partitionId, evaluation) {
        const files = await evaluation.getOrCreate(key, async () =>
          listInputFiles(source),
        );
        const start = Math.floor(partitionId * files.length / minPartitions);
        const end = Math.floor((partitionId + 1) * files.length / minPartitions);
        for (let index = start; index < end; index += 1) {
          evaluation.signal.throwIfAborted();
          const file = files[index]!;
          yield [file, await read(file, evaluation.signal)] as const;
        }
      },
    });
  }

  emptyRDD<T = never>(numSlices = 0): RDD<T> {
    this.#assertActive();
    validateNonNegativePartitionCount(numSlices);
    return this._createRDD(
      INTERNAL_FACTORY_TOKEN,
      'EmptyRDD',
      numSlices,
      [],
      async function* (_partitionId, evaluation) {
        evaluation.signal.throwIfAborted();
      },
      createParallelizedPlan(Array.from({ length: numSlices }, () => [])),
    );
  }

  longAccumulator(name?: string): LongAccumulator {
    this.#assertActive();
    return this.#registerAccumulator(new LongAccumulator(name), 'long');
  }

  doubleAccumulator(name?: string): DoubleAccumulator {
    this.#assertActive();
    return this.#registerAccumulator(new DoubleAccumulator(name), 'double');
  }

  broadcast<T>(value: T): Broadcast<T> {
    this.#assertActive();
    const id = this.#nextBroadcast;
    this.#nextBroadcast += 1;
    let remoteValue = value;
    if (this.isRemote) {
      try {
        remoteValue = deserialize(serialize(value)) as T;
      } catch (error) {
        throw invalidArgument(
          `Broadcast values must be serializable for remote execution: ${error instanceof Error ? error.message : String(error)}`,
        );
      }
    }
    this.#remoteBroadcastValues.set(id, remoteValue);
    const broadcast = Broadcast._create<T>(
      INTERNAL_FACTORY_TOKEN,
      id,
      value,
      () => {
        this.#broadcasts.delete(broadcast);
        this.#remoteBroadcastValues.delete(id);
        this.#scheduleRemoteBroadcastDelete(id);
      },
      () => this.#scheduleRemoteBroadcastDelete(id),
    );
    this.#broadcasts.add(broadcast);
    return broadcast;
  }

  runJob<T, U>(
    rdd: RDD<T>,
    process: (
      taskContext: TaskContext,
      values: AsyncIterable<T>,
    ) => MaybePromise<U>,
    partitions?: readonly number[],
    options: RunJobOptions = {},
  ): Promise<U[]> {
    const job = this.#runJob(rdd, process, partitions, options, true);
    this.#activeJobs.add(job);
    const remove = (): void => { this.#activeJobs.delete(job); };
    void job.then(remove, remove);
    return job;
  }

  async #runJob<T, U>(
    rdd: RDD<T>,
    process: (
      taskContext: TaskContext,
      values: AsyncIterable<T>,
    ) => MaybePromise<U>,
    partitions: readonly number[] | undefined,
    options: RunJobOptions,
    checkpointAfterJob: boolean,
  ): Promise<U[]> {
    this.#assertActive();
    if (rdd.context !== this) {
      throw invalidArgument('RDD belongs to a different SparkContext');
    }
    options.signal?.throwIfAborted();
    const selected = partitions ?? Array.from(
      { length: rdd.numPartitions },
      (_, index) => index,
    );
    for (const partitionId of selected) {
      if (!Number.isSafeInteger(partitionId) ||
        partitionId < 0 || partitionId >= rdd.numPartitions) {
        throw invalidArgument(`Invalid partition index ${partitionId}`);
      }
    }

    const jobId = this.#nextJob;
    this.#nextJob += 1;
    const plan = buildJobPlan(rdd as RDD<unknown>);
    const stageForRDD = createStageResolver(plan);
    const signal = options.signal === undefined
      ? this.#stopController.signal
      : AbortSignal.any([options.signal, this.#stopController.signal]);
    const results = await runTasks({
      sparkContext: this,
      jobId,
      parallelism: this.#maxTaskConcurrency,
      maxFailures: this.#maxTaskFailures,
      scheduler: this.#taskScheduler,
      stageId: plan.resultStageId,
      stageForRDD,
      signal,
      tasks: selected.map((partitionId) => ({
        partitionId,
        stageId: plan.resultStageId,
        run: async (taskContext, evaluation) => process(
          taskContext,
          throwOnAbort(
            rdd.computePartition(partitionId, evaluation),
            evaluation.signal,
          ),
        ),
      })),
    });
    if (checkpointAfterJob) {
      await this._checkpointMarkedRdds(rdd as RDD<unknown>, signal);
    }
    return results;
  }

  /** @internal */
  async _runRemotePartition<T>(
    token: symbol,
    plan: RemoteRDDPlan,
    task: {
      readonly jobId: number;
      readonly stageId: number;
      readonly partitionId: number;
      readonly attemptNumber: number;
      readonly signal: AbortSignal;
    },
  ): Promise<T[]> {
    return (await this.#runRemoteTask<T>(token, plan, task)).result;
  }

  /** @internal */
  async _runRemoteShuffleMap(
    token: symbol,
    plan: RemoteRDDPlan,
    task: {
      readonly jobId: number;
      readonly stageId: number;
      readonly partitionId: number;
      readonly attemptNumber: number;
      readonly signal: AbortSignal;
    },
    shuffleOutput: RemoteShuffleOutputDescriptor,
    excludedEndpoint?: string,
  ): Promise<RemoteShuffleMapOutput> {
    const result = await this.#runRemoteTask<unknown>(
      token,
      plan,
      task,
      shuffleOutput,
      excludedEndpoint,
    );
    const recordCount = result.result[0];
    if (shuffleOutput.partitionMode === 'roundRobin' &&
      (result.result.length !== 1 || typeof recordCount !== 'number' ||
        !Number.isSafeInteger(recordCount) || recordCount < 0)) {
      throw new SparkError('TASK_FAILED', 'Executor returned an invalid shuffle row count');
    }
    return {
      endpoint: result.endpoint,
      mapPartitionId: task.partitionId,
      attemptNumber: task.attemptNumber,
      ...(shuffleOutput.partitionMode === 'roundRobin' ? { recordCount: recordCount as number } : {}),
    };
  }

  async #runRemoteTask<T>(
    token: symbol,
    plan: RemoteRDDPlan,
    task: RemoteTaskAttempt,
    shuffleOutput?: RemoteShuffleOutputDescriptor,
    excludedEndpoint?: string,
  ): Promise<{ readonly endpoint: string; readonly result: T[] }> {
    if (!isInternalFactoryToken(token)) {
      throw invalidArgument('Remote tasks are created by SparkContext');
    }
    this.#assertActive();
    if (!this.isRemote || this.#executorToken === undefined) {
      throw invalidArgument('Remote task execution requires spark.master=remote');
    }
    let endpoint: string;
    do {
      endpoint = this.#executorUrls[this.#nextExecutor % this.#executorUrls.length]!;
      this.#nextExecutor += 1;
    } while (endpoint === excludedEndpoint && this.#executorUrls.length > 1);
    const remotePlan = selectRemotePartition(plan, task.partitionId);
    const shuffleFunctionDescriptors = [
      ...(shuffleOutput?.partitioner === undefined ? [] : [shuffleOutput.partitioner]),
      ...(shuffleOutput?.mapSideCombine === undefined
        ? []
        : [
            shuffleOutput.mapSideCombine.createCombiner,
            shuffleOutput.mapSideCombine.mergeValue,
          ]),
    ];
    const captures = getRemoteBroadcastCaptures(remotePlan, shuffleFunctionDescriptors);
    for (;;) {
      task.signal.throwIfAborted();
      const release = this.#retainRemoteBroadcasts(endpoint, captures);
      let failure: unknown;
      try {
        return await this.#sendRemoteTask<T>(endpoint, task, remotePlan, shuffleOutput, captures);
      } catch (error) {
        failure = error;
      } finally {
        release();
      }
      if (failure instanceof ShuffleFetchError) {
        const recover = this.#remoteShuffles.get(failure.failure.shuffleId);
        if (recover !== undefined && await recover(failure.failure)) continue;
      }
      throw failure;
    }
  }

  async #sendRemoteTask<T>(
    endpoint: string,
    task: RemoteTaskAttempt,
    remotePlan: RemoteRDDPlan,
    shuffleOutput: RemoteShuffleOutputDescriptor | undefined,
    captures: readonly RemoteBroadcastCapture[],
  ): Promise<{ readonly endpoint: string; readonly result: T[] }> {
    const url = new URL('v1/tasks', `${endpoint}/`).toString();
    await Promise.all(
      captures.map((capture) =>
        this.#ensureRemoteBroadcast(endpoint, capture, task.signal)),
    );
    const body = serialize({
      jobId: task.jobId,
      stageId: task.stageId,
      partitionId: task.partitionId,
      attemptNumber: task.attemptNumber,
      plan: remotePlan,
      ...(shuffleOutput === undefined ? {} : { shuffleOutput }),
    });
    const response = await fetch(url, {
      method: 'POST',
      headers: {
        authorization: `Bearer ${this.#executorToken}`,
        'content-type': 'application/vnd.spark-typescript.task',
      },
      body,
      signal: task.signal,
    });
    const contentType = response.headers.get('content-type') ?? '';
    if (!contentType.startsWith('application/vnd.spark-typescript.task')) {
      const message = await response.text();
      const errorMessage =
        `Executor ${endpoint} returned HTTP ${response.status}: ${message.slice(0, 500)}`;
      if ([400, 401, 404, 413].includes(response.status)) {
        throw invalidArgument(errorMessage);
      }
      throw new SparkError(
        'TASK_FAILED',
        errorMessage,
      );
    }
    const payload = deserialize(Buffer.from(await response.arrayBuffer())) as {
      readonly ok?: boolean;
      readonly result?: T[];
      readonly error?: {
        readonly message?: string;
        readonly code?: unknown;
        readonly shuffleFetch?: unknown;
      };
      readonly accumulatorUpdates?: readonly RemoteAccumulatorUpdate[];
    };
    if (!response.ok || payload.ok !== true || !Array.isArray(payload.result)) {
      if (isShuffleFetchFailure(payload.error?.shuffleFetch)) {
        throw new ShuffleFetchError(
          payload.error.shuffleFetch,
          payload.error?.message ?? 'Shuffle block is unavailable',
        );
      }
      throw new SparkError(
        isSparkErrorCode(payload.error?.code) ? payload.error.code : 'TASK_FAILED',
        `Executor ${endpoint} failed: ${payload.error?.message ?? `HTTP ${response.status}`}`,
      );
    }
    const updates = payload.accumulatorUpdates ?? [];
    if (!Array.isArray(updates)) {
      throw invalidArgument(`Executor ${endpoint} returned invalid accumulator updates`);
    }
    const taskContext = TaskContext.getOptional();
    for (const update of updates) {
      if (update === null || typeof update !== 'object' ||
        !Number.isSafeInteger(update.id) || update.id < 0 ||
        (update.kind !== 'long' && update.kind !== 'double')) {
        throw invalidArgument(`Executor ${endpoint} returned an invalid accumulator update`);
      }
      const accumulator = this.#accumulators.get(update.id);
      const kind = this.#accumulatorKinds.get(update.id);
      if (accumulator === undefined || kind === undefined || kind !== update.kind ||
        (kind === 'long' ? typeof update.value !== 'bigint' : typeof update.value !== 'number')) {
        throw invalidArgument(`Executor ${endpoint} returned an unknown accumulator update`);
      }
      if (taskContext === undefined) {
        throw new SparkError(
          'TASK_FAILED',
          'Remote accumulator updates require an active driver task',
        );
      }
      taskContext._recordAccumulatorUpdate(accumulator, update.value);
    }
    return { endpoint, result: payload.result };
  }

  /** @internal */
  async *iteratePartitions<T>(
    rdd: RDD<T>,
    options: RunJobOptions = {},
  ): AsyncGenerator<T, void, unknown> {
    for await (const rows of this.iteratePartitionBatches(rdd, options)) {
      yield* rows;
    }
  }

  /** @internal */
  async *iteratePartitionBatches<T>(
    rdd: RDD<T>,
    options: RunJobOptions = {},
    maxRecords?: number,
  ): AsyncGenerator<readonly T[], void, unknown> {
    this.#assertActive();
    if (rdd.context !== this) {
      throw invalidArgument('RDD belongs to a different SparkContext');
    }
    if (maxRecords !== undefined && (!Number.isSafeInteger(maxRecords) || maxRecords < 0)) {
      throw invalidArgument('Record limit must be a non-negative safe integer');
    }
    const parentSignal = options.signal === undefined
      ? this.#stopController.signal
      : AbortSignal.any([options.signal, this.#stopController.signal]);
    const iteratorController = new AbortController();
    const signal = AbortSignal.any([parentSignal, iteratorController.signal]);
    const jobId = this.#nextJob;
    this.#nextJob += 1;
    const plan = buildJobPlan(rdd as RDD<unknown>);
    const evaluation = new EvaluationContext(this, jobId, signal, {
      parallelism: this.#maxTaskConcurrency,
      maxFailures: this.#maxTaskFailures,
      scheduler: this.#taskScheduler,
      stageForRDD: createStageResolver(plan),
      onTaskFailure: (error) => iteratorController.abort(error),
    });
    this.#activeIterators.add(evaluation);
    let completed = false;
    let emitted = 0;
    try {
      signal.throwIfAborted();
      for (let partitionId = 0; partitionId < rdd.numPartitions; partitionId += 1) {
        signal.throwIfAborted();
        const limit = maxRecords === undefined ? undefined : maxRecords - emitted;
        if (limit === 0) break;
        let partitionRdd = rdd;
        if (this.isRemote && limit !== undefined) {
          const takePartition = this.task(async function* (values: AsyncIterable<T>) {
            let taken = 0;
            for await (const value of values) {
              TaskContext.get().signal.throwIfAborted();
              yield value;
              taken += 1;
              if (taken >= limit) return;
            }
          }, { limit });
          partitionRdd = rdd.mapPartitions(takePartition);
        }
        const rows = await runTaskWithRetries({
          task: {
            partitionId,
            stageId: plan.resultStageId,
            run: async (_taskContext, taskEvaluation) => {
              const values = partitionRdd.computePartition(partitionId, taskEvaluation);
              if (limit === undefined) return collectAsync(values, signal);
              return collectUpTo(values, limit, signal);
            },
          },
          jobId,
          stageId: plan.resultStageId,
          maxFailures: this.#maxTaskFailures,
          signal,
          evaluation,
        });
        emitted += rows.length;
        const reachedLimit = maxRecords !== undefined && emitted >= maxRecords;
        if (reachedLimit) completed = true;
        yield rows;
        if (reachedLimit) return;
      }
      completed = true;
    } finally {
      try {
        if (completed) {
          await this._checkpointMarkedRdds(rdd as RDD<unknown>, signal);
        }
      } finally {
        try {
          await evaluation.cleanup();
        } finally {
          this.#activeIterators.delete(evaluation);
          iteratorController.abort();
        }
      }
    }
  }

  /** @internal */
  async _checkpointMarkedRdds(
    root: RDD<unknown>,
    signal: AbortSignal,
  ): Promise<void> {
    const candidates: RDD<unknown>[] = [];
    const visited = new Set<number>();
    const visit = (rdd: RDD<unknown>): void => {
      if (visited.has(rdd.id)) return;
      visited.add(rdd.id);
      for (const dependency of rdd.dependencies) visit(dependency.rdd);
      if (rdd._checkpointIsRequested()) candidates.push(rdd);
    };
    visit(root);

    for (const rdd of candidates) {
      while (rdd._checkpointIsRequested()) {
        signal.throwIfAborted();
        const existing = this.#checkpointing.get(rdd.id);
        if (existing !== undefined) {
          try {
            await waitWithSignal(existing, signal);
          } catch {
            // A different action may have cancelled the write. Retry with this signal.
            signal.throwIfAborted();
          }
          continue;
        }
        const base = this.#checkpointDirectory;
        if (base === undefined) {
          throw invalidArgument(
            'Set a checkpoint directory with SparkContext.setCheckpointDir() before running a checkpointed RDD',
          );
        }
        const pending: Promise<void> = this.#writeCheckpoint(rdd, base, signal).finally(() => {
          if (this.#checkpointing.get(rdd.id) === pending) {
            this.#checkpointing.delete(rdd.id);
          }
        });
        this.#checkpointing.set(rdd.id, pending);
        await pending;
      }
    }
  }

  async #writeCheckpoint(rdd: RDD<unknown>, base: string, signal: AbortSignal): Promise<void> {
    const directory = join(base, `rdd-${rdd.id}-${randomUUID()}`);
    const pendingWrites = new Set<Promise<void>>();
    try {
      await mkdir(base, { recursive: true });
      await mkdir(directory);
      await this.#runJob(
        rdd,
        async (taskContext, values) => {
          const write = rdd._writeCheckpointPartition(directory, taskContext, values);
          pendingWrites.add(write);
          try {
            await write;
          } finally {
            pendingWrites.delete(write);
          }
        },
        undefined,
        { signal },
        false,
      );
      signal.throwIfAborted();
      await writeFile(join(directory, '_SUCCESS'), '', { flag: 'wx' });
      signal.throwIfAborted();
      rdd._markCheckpointed(directory);
    } catch (error) {
      await Promise.allSettled(pendingWrites);
      await rm(directory, { recursive: true, force: true });
      throw error;
    }
  }

  plan<T>(rdd: RDD<T>): SparkJobPlan {
    this.#assertActive();
    if (rdd.context !== this) {
      throw invalidArgument('RDD belongs to a different SparkContext');
    }
    return buildJobPlan(rdd as RDD<unknown>);
  }

  stop(): Promise<void> {
    if (this.#stopPromise !== undefined) return this.#stopPromise;
    this.#stopped = true;
    this.#stopPromise = Promise.resolve().then(() => this.#finishStop());
    this.#stopController.abort(
      new SparkError('CONTEXT_STOPPED', 'SparkContext has been stopped'),
    );
    for (const broadcast of this.#broadcasts) {
      broadcast._destroyFromContext();
    }
    this.#broadcasts.clear();
    return this.#stopPromise;
  }

  async #finishStop(): Promise<void> {
    await Promise.allSettled([
      ...this.#activeJobs,
      ...this.#checkpointing.values(),
      ...Array.from(this.#activeIterators, (evaluation) => evaluation.cleanup()),
    ]);
    this.#activeIterators.clear();
    await Promise.allSettled([...this.#broadcastCleanup]);
    await Promise.allSettled([...this.#broadcastUploads.values()]);
    await Promise.all(this.#executorUrls.map((endpoint) =>
      this.#deleteRemoteBroadcasts(endpoint),
    ));
    this.#remoteBroadcastValues.clear();
    this.#broadcastUploads.clear();
    this.#broadcastUses.clear();
    this.#broadcastDeletes.clear();
    this.#accumulators.clear();
    this.#accumulatorKinds.clear();
  }

  /** @internal */
  _remoteBroadcastCaptureValue(contextId: string, id: number): unknown {
    this.#assertActive();
    if (contextId !== this.#remoteContextId ||
      !Number.isSafeInteger(id) || id < 0 ||
      !this.#remoteBroadcastValues.has(id)) {
      throw new SparkError('BROADCAST_DESTROYED', 'Remote broadcast capture is unavailable');
    }
    return this.#remoteBroadcastValues.get(id);
  }

  /** @internal */
  _remoteShufflePlanProvider(
    source: RDD<unknown>,
    numPartitions: number,
    partitioner?: RemoteFunctionDescriptor,
    partitionMode: 'pairs' | 'roundRobin' = 'pairs',
    mapSideCombine?: RemoteMapSideCombineDescriptor,
  ): RemoteRDDPlanProvider {
    this.#assertActive();
    if (!this.isRemote) {
      throw invalidArgument('Remote shuffle plans require spark.master=remote');
    }
    validatePartitionCount(numPartitions);
    const preparedKey = Symbol('remote-shuffle');
    return async (reducePartitionId, evaluation) => {
      if (!Number.isSafeInteger(reducePartitionId) ||
        reducePartitionId < 0 || reducePartitionId >= numPartitions) {
        throw invalidArgument(`Remote shuffle partition ${reducePartitionId} is invalid`);
      }
      const prepared = await evaluation.getOrCreate(preparedKey, async () => {
        const shuffleId = randomUUID();
        const cleanupKey = `remote-shuffle:${this.#remoteContextId}:${shuffleId}`;
        evaluation.registerCleanup(cleanupKey, () => {
          this.#remoteShuffles.delete(shuffleId);
          return Promise.all(this.#executorUrls.map((endpoint) =>
            this.#deleteRemoteShuffle(endpoint, shuffleId),
          )).then(() => undefined);
        });
        const stageId = evaluation.stageIdFor(source.id) ??
          TaskContext.getOptional()?.stageId ?? 0;
        const output = {
          contextId: this.#remoteContextId,
          shuffleId,
          numPartitions,
          partitionMode,
          ...(partitioner === undefined ? {} : { partitioner }),
          ...(mapSideCombine === undefined ? {} : { mapSideCombine }),
        } satisfies RemoteShuffleOutputDescriptor;
        const runMap = async (
          mapPartitionId: number,
          attemptBase = 0,
          excludedEndpoint?: string,
        ): Promise<RemoteShuffleMapOutput> => {
          const taskContext = TaskContext.get();
          const plan = await source._remotePlanFor(mapPartitionId, evaluation);
          if (plan === undefined) {
            throw new SparkError(
              'UNSUPPORTED_OPERATION',
              'Remote shuffle input has no worker plan',
            );
          }
          return this._runRemoteShuffleMap(
            INTERNAL_FACTORY_TOKEN,
            plan,
            {
              jobId: evaluation.jobId,
              stageId,
              partitionId: mapPartitionId,
              attemptNumber: attemptBase + taskContext.attemptNumber,
              signal: evaluation.signal,
            },
            output,
            excludedEndpoint,
          );
        };
        const mapOutputs = await evaluation.runTasks(
          Array.from({ length: source.numPartitions }, (_, partitionId) => partitionId),
          (mapPartitionId) => runMap(mapPartitionId),
          stageId,
        );
        if (partitionMode === 'roundRobin') {
          // Align each map's stored blocks with the running row position.
          let nextPartition = 0;
          for (let index = 0; index < mapOutputs.length; index += 1) {
            const mapOutput = mapOutputs[index]!;
            const offset = (mapOutput.mapPartitionId % numPartitions - nextPartition + numPartitions) %
              numPartitions;
            mapOutputs[index] = { ...mapOutput, roundRobinOffset: offset };
            nextPartition = (nextPartition + mapOutput.recordCount! % numPartitions) % numPartitions;
          }
        }
        const repairs = new Map<number, Promise<boolean>>();
        const repairCounts = new Map<number, number>();
        const repairErrors = new Map<number, SparkError>();
        this.#remoteShuffles.set(shuffleId, async (failure) => {
          if (failure.contextId !== this.#remoteContextId || failure.shuffleId !== shuffleId) {
            return false;
          }
          const id = failure.mapPartitionId;
          const current = mapOutputs[id];
          if (current === undefined) return false;
          if (current.attemptNumber !== failure.attemptNumber || current.endpoint !== failure.endpoint) {
            return true;
          }
          const previousError = repairErrors.get(id);
          if (previousError !== undefined) throw previousError;
          const existing = repairs.get(id);
          if (existing !== undefined) return existing;
          const count = repairCounts.get(id) ?? 0;
          if (count >= this.#maxTaskFailures) return false;
          repairCounts.set(id, count + 1);
          const pending = evaluation.runTasks(
            [id],
            () => runMap(id, current.attemptNumber + 1, current.endpoint),
            stageId,
          ).then(([replacement]) => {
            if (replacement === undefined) return false;
            if (partitionMode === 'roundRobin' && replacement.recordCount !== current.recordCount) {
              const error = new SparkError(
                'TASK_FAILED',
                `Recomputed shuffle partition ${id} changed its row count`,
              );
              repairErrors.set(id, error);
              throw error;
            }
            mapOutputs[id] = {
              ...replacement,
              ...(current.roundRobinOffset === undefined
                ? {}
                : { roundRobinOffset: current.roundRobinOffset }),
            };
            return true;
          }).finally(() => {
            if (repairs.get(id) === pending) repairs.delete(id);
          });
          repairs.set(id, pending);
          return pending;
        });
        return { contextId: this.#remoteContextId, shuffleId, mapOutputs };
      });
      return {
        source: {
          kind: 'shuffle',
          contextId: prepared.contextId,
          shuffleId: prepared.shuffleId,
          reducePartitionId,
          numPartitions,
          mapOutputs: prepared.mapOutputs,
        },
        operations: [],
      };
    };
  }

  /** @internal */
  _createRDD<T>(
    token: symbol,
    name: string,
    numPartitions: number,
    dependencies: readonly RDDDependency[],
    computePartition: PartitionCompute<T>,
    remotePlan?: RemoteRDDPlan | RemoteRDDPlanProvider,
  ): RDD<T> {
    if (!isInternalFactoryToken(token)) {
      throw invalidArgument('RDD instances must be created by SparkContext');
    }
    this.#assertActive();
    validateNonNegativePartitionCount(numPartitions);
    const resolvedRemotePlan = this.isRemote && remotePlan === undefined
      ? createCoordinatorPlanProvider(numPartitions, computePartition)
      : remotePlan;
    return RDD._create(token, {
      context: this,
      id: this._nextRddId(),
      name,
      numPartitions,
      dependencies,
      computePartition,
      ...(resolvedRemotePlan === undefined ? {} : { remotePlan: resolvedRemotePlan }),
    });
  }

  /** @internal */
  _mapToPair<T, K, V>(
    token: symbol,
    parent: RDD<T>,
    mapper: (value: T) => MaybePromise<readonly [K, V]>,
    remotePlan?: RemoteRDDPlan | RemoteRDDPlanProvider,
  ): PairRDD<K, V> {
    if (!isInternalFactoryToken(token)) {
      throw invalidArgument('Pair RDD instances must be created by SparkContext');
    }
    if (this.isRemote && remotePlan === undefined) {
      throw invalidArgument('Wrap remote task callbacks with SparkContext.task() and provide explicit captures');
    }
    const context = this;
    return PairRDD._createPair(token, {
      context,
      id: this._nextRddId(),
      name: 'MapPartitionsRDD',
      numPartitions: parent.numPartitions,
      dependencies: [{ rdd: parent as RDD<unknown>, kind: 'narrow' }],
      ...(remotePlan === undefined ? {} : { remotePlan }),
      computePartition: async function* (partitionId, evaluation) {
        for await (const value of parent.computePartition(partitionId, evaluation)) {
          evaluation.signal.throwIfAborted();
          yield await mapper(value);
        }
      },
    });
  }

  /** @internal */
  _createPairRDD<K, V>(token: symbol, options: {
    readonly name: string;
    readonly numPartitions: number;
    readonly dependencies: readonly RDDDependency[];
    readonly computePartition: PartitionCompute<readonly [K, V]>;
    readonly remotePlan?: RemoteRDDPlan | RemoteRDDPlanProvider;
  }): PairRDD<K, V> {
    if (!isInternalFactoryToken(token)) {
      throw invalidArgument('Pair RDD instances must be created by SparkContext');
    }
    this.#assertActive();
    validateNonNegativePartitionCount(options.numPartitions);
    const { remotePlan: suppliedRemotePlan, ...pairOptions } = options;
    const remotePlan = this.isRemote && suppliedRemotePlan === undefined
      ? createCoordinatorPlanProvider(options.numPartitions, options.computePartition)
      : suppliedRemotePlan;
    return PairRDD._createPair(token, {
      context: this,
      id: this._nextRddId(),
      ...pairOptions,
      ...(remotePlan === undefined ? {} : { remotePlan }),
    });
  }

  /** @internal */
  _nextRddId(): number {
    this.#assertActive();
    const id = this.#nextRdd;
    this.#nextRdd += 1;
    return id;
  }

  /** @internal */
  _assertActive(): void {
    this.#assertActive();
  }

  #registerAccumulator<T extends LongAccumulator | DoubleAccumulator>(
    accumulator: T,
    kind: RemoteAccumulatorCapture['__sparkAccumulator'],
  ): T {
    const id = this.#nextAccumulator;
    this.#nextAccumulator += 1;
    const descriptor: RemoteAccumulatorCapture = { __sparkAccumulator: kind, id };
    this.#accumulators.set(id, accumulator);
    this.#accumulatorKinds.set(id, kind);
    this.#accumulatorCaptures.set(accumulator, descriptor);
    return accumulator;
  }

  #retainRemoteBroadcasts(endpoint: string, captures: readonly RemoteBroadcastCapture[]): () => void {
    if (captures.length === 0) return () => undefined;
    const keys = new Set(captures.map((capture) => `${endpoint}\0${capture.id}`));
    let finish!: () => void;
    const use = new Promise<void>((resolve) => { finish = resolve; });
    for (const key of keys) {
      let uses = this.#broadcastUses.get(key);
      if (uses === undefined) {
        uses = new Set();
        this.#broadcastUses.set(key, uses);
      }
      uses.add(use);
    }
    return () => {
      for (const key of keys) {
        const uses = this.#broadcastUses.get(key);
        uses?.delete(use);
        if (uses?.size === 0) this.#broadcastUses.delete(key);
      }
      finish();
    };
  }

  async #ensureRemoteBroadcast(
    endpoint: string,
    capture: RemoteBroadcastCapture,
    signal: AbortSignal,
  ): Promise<void> {
    if (capture.contextId !== this.#remoteContextId ||
      !this.#remoteBroadcastValues.has(capture.id)) {
      throw invalidArgument('Remote task uses a broadcast that is no longer available');
    }
    signal.throwIfAborted();
    const key = `${endpoint}\0${capture.id}`;
    const existing = this.#broadcastUploads.get(key);
    if (existing !== undefined) return waitWithSignal(existing, signal);

    const previousDelete = this.#broadcastDeletes.get(key);
    const value = this.#remoteBroadcastValues.get(capture.id);
    const upload = (async () => {
      if (previousDelete !== undefined) await previousDelete;
      this.#stopController.signal.throwIfAborted();
      const url = new URL('v1/broadcasts', `${endpoint}/`).toString();
      const response = await fetch(url, {
        method: 'PUT',
        headers: {
          authorization: `Bearer ${this.#executorToken}`,
          'content-type': 'application/vnd.spark-typescript.broadcast',
        },
        body: serialize({
          __sparkBroadcast: true,
          contextId: capture.contextId,
          id: capture.id,
          value,
        }),
        signal: this.#stopController.signal,
      });
      if (response.status === 204) return;
      const message = await response.text();
      const errorMessage =
        `Executor ${endpoint} rejected broadcast ${capture.id}: ${message.slice(0, 500)}`;
      if ([400, 401, 404, 413].includes(response.status)) {
        throw invalidArgument(errorMessage);
      }
      throw new SparkError('TASK_FAILED', errorMessage);
    })();
    this.#broadcastUploads.set(key, upload);
    void upload.catch(() => {
      if (this.#broadcastUploads.get(key) === upload) {
        this.#broadcastUploads.delete(key);
      }
    });
    await waitWithSignal(upload, signal);
  }

  #scheduleRemoteBroadcastDelete(id: number): void {
    if (!this.isRemote || this.#executorToken === undefined) return;
    for (const endpoint of this.#executorUrls) {
      const key = `${endpoint}\0${id}`;
      const pendingUpload = this.#broadcastUploads.get(key);
      this.#broadcastUploads.delete(key);
      const previousDelete = this.#broadcastDeletes.get(key);
      if (pendingUpload === undefined && previousDelete !== undefined) continue;
      const uses = [...(this.#broadcastUses.get(key) ?? [])];
      const deletion = Promise.allSettled([
        ...(pendingUpload === undefined ? [] : [pendingUpload]),
        ...uses,
        ...(previousDelete === undefined ? [] : [previousDelete]),
      ]).then(() => this.#deleteRemoteBroadcast(endpoint, id));
      this.#broadcastDeletes.set(key, deletion);
      this.#broadcastCleanup.add(deletion);
      const cleanup = (): void => {
        this.#broadcastCleanup.delete(deletion);
        if (this.#broadcastDeletes.get(key) === deletion) this.#broadcastDeletes.delete(key);
      };
      void deletion.then(cleanup, cleanup);
    }
  }

  async #deleteRemoteBroadcasts(endpoint: string): Promise<void> {
    if (this.#executorToken === undefined) return;
    const url = new URL(
      `v1/broadcasts/${encodeURIComponent(this.#remoteContextId)}`,
      `${endpoint}/`,
    ).toString();
    await fetch(url, {
      method: 'DELETE',
      headers: { authorization: `Bearer ${this.#executorToken}` },
      signal: AbortSignal.timeout(remoteCleanupTimeoutMs),
    }).catch(() => undefined);
  }

  async #deleteRemoteBroadcast(endpoint: string, id: number): Promise<void> {
    if (this.#executorToken === undefined) return;
    const url = new URL(
      `v1/broadcasts/${encodeURIComponent(this.#remoteContextId)}/${id}`,
      `${endpoint}/`,
    ).toString();
    await fetch(url, {
      method: 'DELETE',
      headers: { authorization: `Bearer ${this.#executorToken}` },
      signal: AbortSignal.timeout(remoteCleanupTimeoutMs),
    }).catch(() => undefined);
  }

  async #deleteRemoteShuffle(endpoint: string, shuffleId: string): Promise<void> {
    if (this.#executorToken === undefined) return;
    const url = new URL(
      `v1/shuffles/${encodeURIComponent(this.#remoteContextId)}/${encodeURIComponent(shuffleId)}`,
      `${endpoint}/`,
    ).toString();
    await fetch(url, {
      method: 'DELETE',
      headers: { authorization: `Bearer ${this.#executorToken}` },
      signal: AbortSignal.timeout(remoteCleanupTimeoutMs),
    }).catch(() => undefined);
  }

  #assertActive(): void {
    if (this.#stopped) {
      throw new SparkError('CONTEXT_STOPPED', 'SparkContext has been stopped');
    }
  }
}

async function collectUpTo<T>(
  values: AsyncIterable<T>,
  limit: number,
  signal: AbortSignal,
): Promise<T[]> {
  const iterator = values[Symbol.asyncIterator]();
  const rows: T[] = [];
  let completed = false;
  let closed = false;
  const closeOnAbort = (): void => {
    if (completed || closed) return;
    closed = true;
    try {
      void Promise.resolve(iterator.return?.()).catch(() => undefined);
    } catch {
      // Cancellation must not wait for iterator cleanup.
    }
  };
  signal.addEventListener('abort', closeOnAbort, { once: true });
  try {
    while (rows.length < limit) {
      signal.throwIfAborted();
      const next = await iterator.next();
      signal.throwIfAborted();
      if (next.done) {
        completed = true;
        break;
      }
      rows.push(next.value);
    }
    return rows;
  } finally {
    signal.removeEventListener('abort', closeOnAbort);
    if (!completed && !closed) {
      if (signal.aborted) closeOnAbort();
      else await iterator.return?.();
    }
  }
}

async function* throwOnAbort<T>(
  values: AsyncIterable<T>,
  signal: AbortSignal,
): AsyncGenerator<T, void, unknown> {
  const iterator = values[Symbol.asyncIterator]();
  let completed = false;
  try {
    for (;;) {
      signal.throwIfAborted();
      const result = await nextWithSignal(iterator, signal);
      signal.throwIfAborted();
      if (result.done) {
        completed = true;
        return;
      }
      yield result.value;
    }
  } finally {
    if (!completed) {
      if (signal.aborted) {
        try {
          void Promise.resolve(iterator.return?.()).catch(() => undefined);
        } catch {
          // Cancellation must not wait for asynchronous iterator cleanup.
        }
      } else {
        await iterator.return?.();
      }
    }
  }
}

function resolveMaster(
  master: string,
  fallback: number,
): { readonly parallelism: number; readonly maxFailures?: number } {
  if (master === 'remote') return { parallelism: fallback };
  if (master === 'local') return { parallelism: 1 };
  const match = /^local\[\s*(\*|\d+)\s*(?:,\s*(\d+)\s*)?\]$/.exec(master);
  if (match === null) {
    throw new SparkError(
      'UNSUPPORTED_MASTER',
      `Master ${master} is not supported by the local Spark runtime`,
    );
  }
  const parallelism = match[1] === '*' ? Math.max(1, fallback) : Number(match[1]);
  validatePartitionCount(parallelism);
  const maxFailures = match[2] === undefined ? undefined : Number(match[2]);
  if (maxFailures !== undefined &&
    (!Number.isSafeInteger(maxFailures) || maxFailures < 1)) {
    throw invalidArgument('Task failure limit must be a positive safe integer');
  }
  return maxFailures === undefined
    ? { parallelism }
    : { parallelism, maxFailures };
}

function parseExecutorUrls(value: string | undefined): string[] {
  if (value === undefined || value.trim().length === 0) return [];
  const endpoints = value.split(',').map((endpoint) => endpoint.trim());
  if (endpoints.some((endpoint) => endpoint.length === 0)) {
    throw invalidArgument('spark.executor.urls contains an empty endpoint');
  }
  const normalized = endpoints.map((endpoint) => {
    let parsed: URL;
    try {
      parsed = new URL(endpoint);
    } catch {
      throw invalidArgument('Invalid spark.executor.urls endpoint');
    }
    if ((parsed.protocol !== 'http:' && parsed.protocol !== 'https:') ||
      parsed.username.length > 0 || parsed.password.length > 0 ||
      parsed.search.length > 0 || parsed.hash.length > 0) {
      throw invalidArgument(
        'Executor URLs must use HTTP(S) without credentials, query parameters, or fragments',
      );
    }
    return parsed.toString().replace(/\/$/u, '');
  });
  if (new Set(normalized).size !== normalized.length) {
    throw invalidArgument('spark.executor.urls must not contain duplicate endpoints');
  }
  return normalized;
}

function validatePartitionCount(count: number): void {
  if (!Number.isSafeInteger(count) || count < 1) {
    throw invalidArgument('Partition count must be a positive safe integer');
  }
}

function validateNonNegativePartitionCount(count: number): void {
  if (!Number.isSafeInteger(count) || count < 0) {
    throw invalidArgument('RDD partition count must be a non-negative safe integer');
  }
}

function createStageResolver(
  plan: SparkJobPlan,
): (rddId: number) => number | undefined {
  const stageIds = new Map(
    plan.stages.map(({ rootRDDId, stageId }) => [rootRDDId, stageId]),
  );
  return (rddId) => stageIds.get(rddId);
}

function validateInputPath(path: string): void {
  if (path.trim().length === 0) throw invalidArgument('Input path must not be empty');
}

async function listInputFiles(path: string): Promise<string[]> {
  const metadata = await stat(path);
  if (metadata.isFile()) return [path];
  if (!metadata.isDirectory()) {
    throw invalidArgument(`Input path ${path} is not a file or directory`);
  }
  const files: string[] = [];
  const visit = async (directory: string): Promise<void> => {
    const entries = await readdir(directory, { withFileTypes: true });
    entries.sort((left, right) => left.name < right.name ? -1 : left.name > right.name ? 1 : 0);
    for (const entry of entries) {
      if (entry.name.startsWith('.') || entry.name.startsWith('_')) continue;
      const child = join(directory, entry.name);
      if (entry.isDirectory()) await visit(child);
      else if (entry.isFile()) files.push(child);
    }
  };
  await visit(path);
  return files;
}

interface TextFileSplit {
  readonly path: string;
  readonly start: number;
  readonly end: number;
}

interface FileRange {
  readonly path: string;
  readonly start: number;
  readonly end: number;
}

async function buildTextFilePartitions(
  source: string,
  numPartitions: number,
  signal: AbortSignal,
): Promise<TextFileSplit[][]> {
  const paths = await listInputFiles(source);
  const files: FileRange[] = [];
  let totalBytes = 0;
  for (const path of paths) {
    signal.throwIfAborted();
    const { size } = await stat(path);
    if (!Number.isSafeInteger(size) || !Number.isSafeInteger(totalBytes + size)) {
      throw invalidArgument('textFile() input is larger than the local runtime can partition');
    }
    files.push({ path, start: totalBytes, end: totalBytes + size });
    totalBytes += size;
  }

  const partitions = Array.from({ length: numPartitions }, () => [] as TextFileSplit[]);
  if (totalBytes === 0) return partitions;

  const boundaries = [0];
  for (let index = 1; index < numPartitions; index += 1) {
    signal.throwIfAborted();
    const target = Number(
      BigInt(totalBytes) * BigInt(index) / BigInt(numPartitions),
    );
    const file = files.find(({ start, end }) => start <= target && target < end);
    const boundary = file === undefined || target === file.start
      ? target
      : file.start + await nextLineBoundary(
        file.path,
        target - file.start,
        file.end - file.start,
        signal,
      );
    boundaries.push(Math.max(boundaries.at(-1) ?? 0, Math.min(totalBytes, boundary)));
  }
  boundaries.push(totalBytes);

  for (let partition = 0; partition < numPartitions; partition += 1) {
    const globalStart = boundaries[partition] ?? 0;
    const globalEnd = boundaries[partition + 1] ?? globalStart;
    for (const file of files) {
      const start = Math.max(globalStart, file.start) - file.start;
      const end = Math.min(globalEnd, file.end) - file.start;
      if (start < end) partitions[partition]!.push({ path: file.path, start, end });
    }
  }
  return partitions;
}

async function nextLineBoundary(
  path: string,
  target: number,
  size: number,
  signal: AbortSignal,
): Promise<number> {
  if (target <= 0 || target >= size) return Math.min(target, size);
  const file = await open(path, 'r');
  try {
    const previous = Buffer.alloc(1);
    await file.read(previous, 0, 1, target - 1);
    if (previous[0] === 0x0a) return target;
    if (previous[0] === 0x0d) {
      const current = Buffer.alloc(1);
      const { bytesRead } = await file.read(current, 0, 1, target);
      return target + (bytesRead > 0 && current[0] === 0x0a ? 1 : 0);
    }

    const buffer = Buffer.alloc(64 * 1024);
    let position = target;
    while (position < size) {
      signal.throwIfAborted();
      const { bytesRead } = await file.read(
        buffer,
        0,
        Math.min(buffer.length, size - position),
        position,
      );
      if (bytesRead === 0) return size;
      for (let index = 0; index < bytesRead; index += 1) {
        const byte = buffer[index];
        if (byte === 0x0a) return position + index + 1;
        if (byte === 0x0d) {
          const afterCarriageReturn = position + index + 1;
          if (afterCarriageReturn >= size) return afterCarriageReturn;
          const next = index + 1 < bytesRead
            ? buffer[index + 1]
            : await readByte(file, afterCarriageReturn);
          return afterCarriageReturn + (next === 0x0a ? 1 : 0);
        }
      }
      position += bytesRead;
    }
    return size;
  } finally {
    await file.close();
  }
}

async function readByte(
  file: Awaited<ReturnType<typeof open>>,
  position: number,
): Promise<number | undefined> {
  const byte = Buffer.alloc(1);
  const { bytesRead } = await file.read(byte, 0, 1, position);
  return bytesRead === 0 ? undefined : byte[0];
}

async function* readTextSplit(
  split: TextFileSplit,
  signal: AbortSignal,
): AsyncGenerator<string, void, unknown> {
  signal.throwIfAborted();
  const stream = createReadStream(split.path, {
    start: split.start,
    end: split.end - 1,
    signal,
  });
  const lines = createInterface({ input: stream, crlfDelay: Infinity });
  try {
    for await (const line of lines) {
      signal.throwIfAborted();
      yield line;
    }
  } finally {
    lines.close();
    stream.destroy();
  }
}
