import { catalogIdentifier, planIcebergPartitions, rowTable, type IcebergCatalog, type IcebergRowTable } from './iceberg-catalog.js';
import { bigintRange } from './execution/columnar.js';
import { shuffleBytes } from './execution/adaptive-shuffle.js';
import { seekTable } from './seekable-zstd.js';
import { checkpointPartitionName, readCheckpointPartition } from './checkpoint.js';
import { parseLocation, publishDirectory, stageInputs, type RemotePath, type SparkFileSystem } from './file-system.js';
import { createOwnedTemporaryDirectory } from './temp-directory.js';
import { startAttempt, finishAttempt, type SparkTaskMetrics } from './task-metrics.js';
import { AsyncLocalStorage } from 'node:async_hooks';
import { availableParallelism } from 'node:os';
import { randomUUID } from 'node:crypto';
import { performance } from 'node:perf_hooks';
import { deserialize, serialize } from 'node:v8';
import { mkdir, readFile, readdir, rm, writeFile } from 'node:fs/promises';
import { join, resolve } from 'node:path';
import { setTimeout as delay } from 'node:timers/promises';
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
  collectUpTo,
  throwOnAbort,
  EvaluationContext,
  TaskContext,
  TaskScheduler,
  withTaskAttemptObserver,
  waitWithSignal,
} from './execution.js';
import type {
  MaybePromise,
  RemoteAccumulatorUpdate,
  TaskAccumulator,
  TaskAttemptObserver,
} from './execution.js';
import {
  arrayRows,
  concatenatedRows,
  deferredRows,
  mapRows,
  rangeRows,
  rowsOf,
  RowStream,
} from './rows.js';
import { buildJobPlan, runTaskWithRetries, runTasks } from './scheduler.js';
import type { SparkJobPlan } from './scheduler.js';
import { RDD } from './rdd.js';
import type { PartitionCompute, RDDDependency } from './rdd.js';
import { PairRDD } from './pair-rdd.js';
import type { Pair, Partitioner } from './pair-rdd.js';
import { parseMemoryLimitBytes } from './memory.js';
import { parseExecutorUrls, resolveMaster, sliceStart, validateNonNegativePartitionCount, validatePartitionCount } from './context-config.js';
import { buildTextFilePartitions, listInputFiles, readTextFile, readTextSplit, resolveInputPaths, validateInputPath } from './file-input.js';
import { isShuffleFetchFailure, ShuffleFetchError } from './shuffle-fetch.js';
import type { ShuffleFetchFailure } from './shuffle-fetch.js';
import {
  ExecutorConnectionError,
  ExecutorHealth,
  executorResponseError,
  MissingBroadcastError,
  receiveQueuedTask,
  remoteCause,
  TaskDeadline,
} from './executor-health.js';
import { INTERNAL_FACTORY_TOKEN, isInternalFactoryToken } from './internal.js';
import { LocalThreadPool } from './local-threads.js';
import {
  createCoordinatorPlanProvider,
  createParallelizedPlan,
  createRangePlan,
  createUnionPlan,
  defineRemoteTask,
  getRemoteBroadcastCaptures,
  selectRemotePartition,
} from './remote.js';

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
import type { RemoteTaskFailure } from './remote-task.js';
import {
  queuedPadding,
  runningPadding,
  taskContentType,
  taskContextHeader,
  taskQueuedHeader,
  taskShuffleHeader,
} from './remote-validation.js';

const remoteCleanupTimeoutMs = 5_000;
/** Failed heartbeats after which an executor counts as lost. */
const maxMissedHeartbeats = 3;
const maxFetchTimeoutMs = 30_000;
const maxRecentJobMetrics = 100;

export interface RunJobOptions {
  readonly signal?: AbortSignal;
}

/** @internal */
interface ManagedBroadcast {
  _destroyFromContext(): void;
}

/** @internal */
interface ManagedPartitionCache {
  close(): Promise<void>;
}

interface RemoteTaskAttempt {
  readonly jobId: number;
  readonly stageId: number;
  readonly partitionId: number;
  readonly attemptNumber: number;
  readonly signal: AbortSignal;
}

export type SparkJobStatus = 'running' | 'succeeded' | 'failed' | 'cancelled';

export interface SparkJobMetrics {
  readonly jobId: number;
  readonly status: SparkJobStatus;
  readonly startedAt: string;
  readonly completedAt?: string;
  readonly durationMs: number;
  readonly stageCount: number;
  readonly taskCount: number;
  readonly taskAttempts: number;
  readonly completedTasks: number;
  readonly failedTasks: number;
  readonly failedTaskAttempts: number;
  readonly retriedTasks: number;
  readonly recentTaskAttempts: readonly SparkTaskMetrics[];
  readonly errorMessage?: string;
}

interface MutableSparkJobMetrics {
  readonly recentTaskAttempts: SparkTaskMetrics[];
  readonly jobId: number;
  readonly startedAt: string;
  readonly startedAtMs: number;
  readonly stageIds: Set<number>;
  readonly taskKeys: Set<string>;
  readonly completedTaskKeys: Set<string>;
  readonly failedTaskKeys: Set<string>;
  readonly retriedTaskKeys: Set<string>;
  status: SparkJobStatus;
  completedAt?: string;
  durationMs: number;
  taskAttempts: number;
  failedTaskAttempts: number;
  errorMessage?: string;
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
  #localThreads: LocalThreadPool | undefined;
  readonly #maxTaskFailures: number;
  readonly #taskTimeoutMs: number;
  readonly #heartbeatIntervalMs: number;
  readonly #heartbeatTimers = new Map<string, NodeJS.Timeout>();
  readonly #missedHeartbeats = new Map<string, number>();
  /** Shuffles whose files are still on executors that do not answer. */
  readonly #staleShuffles = new Map<string, readonly string[]>();
  readonly #executorUrls: readonly string[];
  readonly #executors: ExecutorHealth;
  readonly #executorToken: string | undefined;
  readonly #remoteContextId = randomUUID();
  readonly #stopController = new AbortController();
  readonly #broadcasts = new Set<ManagedBroadcast>();
  readonly #measuredJobs = new Set<number>();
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
  readonly #checkpointCleanups = new Set<Promise<void>>();
  readonly #partitionCaches = new Set<ManagedPartitionCache>();
  readonly #partitionCacheCleanups = new Set<Promise<void>>();
  readonly #activeIterators = new Set<EvaluationContext>();
  readonly #jobCapture = new AsyncLocalStorage<number[]>();
  readonly #jobMetrics = new Map<number, MutableSparkJobMetrics>();
  #stopped = false;
  #stopPromise: Promise<void> | undefined;
  #checkpointDirectory: string | undefined;
  #nextRdd = 0;
  #nextJob = 0;
  #nextBroadcast = 0;
  #nextAccumulator = 0;

  constructor(conf: SparkConf = new SparkConf()) {
    this.conf = conf.clone();
    this.appName = this.conf.get('spark.app.name', 'spark-typescript');
    this.master = this.conf.get('spark.master', 'local[*]');
    const insecureHttp = this.conf.get('spark.executor.allowInsecureHttp', 'false');
    if (insecureHttp !== 'true' && insecureHttp !== 'false') {
      throw invalidArgument('spark.executor.allowInsecureHttp must be true or false');
    }
    this.#executorUrls = parseExecutorUrls(
      this.conf.get('spark.executor.urls'), insecureHttp === 'true',
    );
    this.#executorToken = this.conf.get('spark.executor.token')?.trim();
    this.#executors = new ExecutorHealth(this.#executorUrls);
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
    const executorCores = this.conf.getInt('spark.executor.cores', 1);
    if (!Number.isSafeInteger(executorCores) || executorCores < 1) {
      throw invalidArgument('Executor cores must be a positive safe integer');
    }
    const fallbackParallelism = this.master === 'remote'
      ? this.#executorUrls.length * executorCores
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
      this.isRemote ? 4 : 1,
    );
    if (!Number.isSafeInteger(this.#maxTaskFailures) || this.#maxTaskFailures < 1) {
      throw invalidArgument('Task failure limit must be a positive safe integer');
    }
    this.#taskTimeoutMs = this.conf.getInt('spark.task.timeoutMs', 300_000);
    if (this.#taskTimeoutMs < 0 || this.#taskTimeoutMs > 2_147_483_647) {
      throw invalidArgument('Task timeout must be between 0 and 2147483647 milliseconds');
    }
    this.#heartbeatIntervalMs = this.conf.getInt('spark.executor.heartbeatIntervalMs', 30_000);
    if (this.#heartbeatIntervalMs < 10 || this.#heartbeatIntervalMs > 2_147_483_647) {
      throw invalidArgument('Executor heartbeat interval must be between 10 and 2147483647 milliseconds');
    }
  }

  get isStopped(): boolean {
    return this.#stopped;
  }

  get isRemote(): boolean {
    return this.#executorUrls.length > 0;
  }

  /** @internal */
  _registerPartitionCache(cache: ManagedPartitionCache): void {
    this.#assertActive();
    this.#partitionCaches.add(cache);
  }

  /** @internal */
  _releasePartitionCache(cache: ManagedPartitionCache): void {
    if (!this.#partitionCaches.delete(cache)) return;
    const cleanup = cache.close();
    this.#partitionCacheCleanups.add(cleanup);
    const finish = (): void => { this.#partitionCacheCleanups.delete(cleanup); };
    void cleanup.then(finish, finish);
  }

  /** @internal */
  _mapInLocalThreads<T, U>(
    mapper: RemoteFunctionDescriptor,
    values: readonly T[],
    signal: AbortSignal,
  ): Promise<U[]> {
    this.#assertActive();
    const task = TaskContext.get();
    this.#localThreads ??= new LocalThreadPool(this.#maxTaskConcurrency);
    return this.#localThreads.map<T, U>(mapper, values, task, AbortSignal.any([signal, task.signal]));
  }

  metrics(jobId: number): SparkJobMetrics | undefined {
    if (!Number.isSafeInteger(jobId) || jobId < 0) return undefined;
    const metrics = this.#jobMetrics.get(jobId);
    return metrics === undefined ? undefined : snapshotSparkJobMetrics(metrics);
  }

  async withJobMetrics<T>(
    operation: () => MaybePromise<T>,
  ): Promise<{
    readonly value: T;
    readonly jobIds: readonly number[];
    readonly metrics: readonly SparkJobMetrics[];
  }> {
    this.#assertActive();
    if (typeof operation !== 'function') {
      throw invalidArgument('Job metrics capture requires an operation');
    }
    const capturedJobIds: number[] = [];
    const value = await this.#jobCapture.run(capturedJobIds, operation);
    const jobIds = Object.freeze([...capturedJobIds]);
    const metrics = Object.freeze(jobIds.flatMap((jobId) => {
      const snapshot = this.metrics(jobId);
      return snapshot === undefined ? [] : [snapshot];
    }));
    return Object.freeze({ value, jobIds, metrics });
  }

  task<F>(fn: F, captures: Readonly<Record<string, unknown>> = {}): F {
    this.#assertActive();
    if (typeof fn === 'function' && !this.isRemote) return fn;
    return defineRemoteTask(fn, captures, (value) => {
      if (value instanceof LongAccumulator || value instanceof DoubleAccumulator) {
        const descriptor = this.#accumulatorCaptures.get(value);
        if (descriptor === undefined) {
          throw invalidArgument('Remote tasks can capture accumulators created by this SparkContext');
        }
        return descriptor;
      }
      if (!(value instanceof Broadcast)) return undefined;
      if (!this.#broadcasts.has(value)) {
        throw invalidArgument('Remote tasks can capture broadcasts created by this SparkContext');
      }
      return { __sparkBroadcast: true, contextId: this.#remoteContextId, id: value.id };
    });
  }

  readonly #fileSystems = new Map<string, SparkFileSystem>();

  readonly #workerWrites = new Set<string>();

  /** @internal */
  _usesWorkerReads(root: string): boolean {
    return this.isRemote && this.#workerReads.has(parseLocation(root).key!);
  }

  /** @internal */
  _usesWorkerWrites(root: string): boolean {
    return this.isRemote && this.#workerWrites.has(parseLocation(root).key!);
  }

  readonly #workerReads = new Set<string>();

  registerFileSystem(root: string, fs: SparkFileSystem, options: { workerReads?: boolean; workerWrites?: boolean } = {}): this {
    this.#assertActive();
    const location = parseLocation(root);
    if (!location.key || location.path !== '/') throw invalidArgument('Register a filesystem root such as s3://bucket');
    if (this.#fileSystems.has(location.key)) throw invalidArgument('Filesystem already registered: ' + root);
    this.#fileSystems.set(location.key, fs);
    if (options.workerWrites) this.#workerWrites.add(location.key);
    if (options.workerReads) this.#workerReads.add(location.key);
    return this;
  }

  /** @internal */
  _location(path: string): string | RemotePath {
    const location = parseLocation(path);
    if (location.local !== undefined) return location.local;
    const fs = this.#fileSystems.get(location.key);
    if (!fs) throw invalidArgument('Register a filesystem for ' + location.root);
    return { fs, root: location.root, path: location.path };
  }

  /** @internal */
  _outputSignal(signal?: AbortSignal): AbortSignal {
    return signal ? AbortSignal.any([signal, this.#stopController.signal]) : this.#stopController.signal;
  }

  setCheckpointDir(path: string): void {
    this.#assertActive();
    validateInputPath(path);
    const location = this._location(path);
    this.#checkpointDirectory = typeof location === 'string' ? resolve(location) : location.root + location.path;
  }

  /** Reopen a trusted, completed RDD checkpoint in this context. */
  async checkpointFile<T>(path: string): Promise<RDD<T>> {
    this.#assertActive();
    validateInputPath(path);
    const location = this._location(path);
    const directory = typeof location === 'string' ? resolve(location) : location;
    const signal = this.#stopController.signal;
    const files = typeof directory === 'string' ? await readdir(directory)
      : (await directory.fs.list(directory.path, signal)).map(file => file.slice(directory.path.length + 1));
    const parts = new Set(files.filter(name => /^part-\d+$/.test(name)));
    let marker = '';
    if (typeof directory === 'string') {
      marker = await readFile(join(directory, '_SUCCESS'), { encoding: 'utf8', signal });
    } else {
      for await (const bytes of directory.fs.read(directory.path + '/_SUCCESS', signal)) {
        marker += Buffer.from(bytes).toString('latin1');
        if (marker.length > 64) throw invalidArgument('Invalid checkpoint marker');
      }
    }
    if (marker !== 'SPARKTS2 ' + parts.size) throw invalidArgument('Incomplete or incompatible checkpoint');
    for (let index = 0; index < parts.size; index++) {
      if (!parts.has(checkpointPartitionName(index, parts.size))) throw invalidArgument('Missing checkpoint partition');
    }
    const rdd = this._createRDD<T>(INTERNAL_FACTORY_TOKEN, 'CheckpointRDD', parts.size, [],
      (id, evaluation) => readCheckpointPartition<T>(directory, parts.size, id, evaluation.signal));
    rdd._markCheckpointed(typeof directory === 'string' ? directory : directory.root + directory.path);
    return rdd;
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
      (partitionId, evaluation) =>
        new RowStream(arrayRows(partitions[partitionId] ?? [], evaluation.signal)),
      createParallelizedPlan(partitions),
      (partitionId) => BigInt(partitions[partitionId]!.length),
      BigInt(collected.length),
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
          return createUnionPlan(plan, index, partitionId);
        }
      : undefined;
    return this._createRDD(
      INTERNAL_FACTORY_TOKEN,
      'UnionRDD',
      numPartitions,
      parents.map((rdd) => ({ rdd: rdd as RDD<unknown>, kind: 'narrow' })),
      (partitionId, evaluation) => {
        const { rdd, index } = parentForPartition(partitionId);
        return rdd.computePartition(index, evaluation);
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
    const { count: length } = bigintRange(first, limit, increment);
    const sliceSize = (partitionId: number): bigint =>
      sliceStart(length, partitionId + 1, numSlices) - sliceStart(length, partitionId, numSlices);
    const outputBigInt = typeof start === 'bigint';

    return this._createRDD(
      INTERNAL_FACTORY_TOKEN,
      'ParallelRangeRDD',
      numSlices,
      [],
      (partitionId, evaluation) => new RowStream<number | bigint>(rangeRows(
        first + sliceStart(length, partitionId, numSlices) * increment,
        increment, sliceSize(partitionId), outputBigInt, evaluation.signal,
      )),
      createRangePlan({
        kind: 'range',
        start: first,
        step: increment,
        length,
        outputBigInt,
        numPartitions: numSlices,
      }),
      sliceSize,
      length,
    );
  }

  /** @internal */
  _workerCheckpointPlan(directory: string, partitionId: number, count: number): RemoteRDDPlan | undefined {
    if (!this.isRemote || !this.#workerReads.has(parseLocation(directory).key!)) return undefined;
    const uri = directory + '/' + checkpointPartitionName(partitionId, count);
    return { source: { kind: 'files', format: 'checkpoint', uris: [uri], outputPartitionId: partitionId },
      operations: [] };
  }

  #workerFilePlan(
    source: RemotePath, count: number, format: 'lines' | 'whole' | 'binary',
  ): RemoteRDDPlanProvider | undefined {
    if (!this.isRemote || !this.#workerReads.has(parseLocation(source.root).key!)) return undefined;
    const key = Symbol('workerFiles');
    const sizeKey = Symbol('workerFileSize');
    return async (partitionId, evaluation) => {
      const files = await evaluation.getOrCreate(key, async () => {
        const paths = (await source.fs.list(source.path, evaluation.signal)).sort();
        if (format !== 'lines' || count < 2 || paths.length !== 1 ||
          !/\.(gz|deflate|zst)$/i.test(paths[0]!) || !source.fs.size || !source.fs.readRange) return paths;
        const path = paths[0]!;
        if (/\.zst$/i.test(path)) {
          const bytes = await source.fs.size(path, evaluation.signal);
          const table = await seekTable(source.fs, path, bytes, evaluation.signal);
          if (table) return { path, table };
        }
        if (!this._usesWorkerWrites(source.root) || !source.fs.openStage || !source.fs.discardParts) return paths;

        // Ordinary compressed streams have no safe arbitrary restart points.
        // Decode once per evaluation and share that attempt across range tasks.
        const draft = path.slice(0, path.lastIndexOf('/') + 1) + '.spark-tasks-' + randomUUID();
        const cleanup = source.fs.discardParts.bind(source.fs);
        evaluation.registerCleanup(draft, () => cleanup(draft));
        const [attempt] = await this._runRemotePartition<string>(INTERNAL_FACTORY_TOKEN, {
          source: { kind: 'files', format: 'decoded', uris: [source.root + path], outputPartitionId: 0 },
          operations: [], output: { uri: source.root + draft, checkpoint: false },
        }, {
          jobId: evaluation.jobId, partitionId: 0, stageId: 0, attemptNumber: 0, signal: evaluation.signal,
        });
        if (!attempt || !/^[a-f0-9-]{36}$/.test(attempt)) throw invalidArgument('Invalid decoded file receipt');
        const staged = draft + '/' + attempt;
        const bytes = await source.fs.size(staged, evaluation.signal);
        const table = await seekTable(source.fs, staged, bytes, evaluation.signal);
        if (!table) throw invalidArgument('Missing staged Zstandard seek table');
        return { path: staged, table };
      });
      if (!Array.isArray(files) || (format === 'lines' && count > 1 && files.length === 1 &&
        source.fs.size && source.fs.readRange && !/\.(gz|deflate|zst|bz2|lz4|snappy)$/i.test(files[0]!))) {
        const path = Array.isArray(files) ? files[0]! : files.path;
        const table = Array.isArray(files) ? undefined : files.table;
        const size = table?.size ?? await evaluation.getOrCreate(sizeKey, () => source.fs.size!(path, evaluation.signal));
        if (!Number.isSafeInteger(size) || size < 0) throw invalidArgument('Invalid remote file size');
        const boundary = (i: number) => Number(BigInt(i) * BigInt(size) / BigInt(count));
        const start = boundary(partitionId);
        const end = boundary(partitionId + 1);
        return { source: { kind: 'files', format, outputPartitionId: partitionId,
          uris: start === end ? [] : [source.root + path],
          ...(start < end && { range: { start, end, size, ...(table && { frame: table.range(start, end) }) } }) }, operations: [] };
      }
      const start = Math.floor(partitionId * files.length / count);
      const end = Math.floor((partitionId + 1) * files.length / count);
      return {
        source: { kind: 'files', format, outputPartitionId: partitionId,
          uris: files.slice(start, end).map(path => source.root + path) },
        operations: [],
      };
    };
  }

  readonly #icebergCatalogs = new Map<string, IcebergCatalog>();

  registerIcebergCatalog(name: string, catalog: IcebergCatalog): this {
    this.#assertActive();
    if (!name.trim() || typeof catalog?.loadTable !== 'function') throw invalidArgument('Invalid Iceberg catalog');
    if (this.#icebergCatalogs.has(name)) throw invalidArgument('Iceberg catalog already registered: ' + name);
    this.#icebergCatalogs.set(name, catalog);
    return this;
  }

  /** @internal */
  async _loadIcebergTable(identifier: string, signal?: AbortSignal): Promise<object> {
    this.#assertActive();
    const active = this._outputSignal(signal);
    active.throwIfAborted();
    const { catalog, id } = catalogIdentifier(identifier);
    const loader = this.#icebergCatalogs.get(catalog);
    if (!loader) throw invalidArgument('Unknown Iceberg catalog: ' + catalog);
    const table = await loader.loadTable(id, { signal: active });
    active.throwIfAborted();
    return table;
  }

  readonly read = {
    iceberg: <Task = unknown, Row = Record<string, unknown>, Options extends object = Record<string, unknown>>(
      table: string | IcebergRowTable<Task, Row, Options>,
      options: Omit<NoInfer<Options>, 'signal' | 'limit'> = {} as Omit<Options, 'signal' | 'limit'>,
      partitions = this.defaultParallelism,
    ): RDD<Row> => {
      this.#assertActive();
      validatePartitionCount(partitions);
      if (this.isRemote && typeof table !== 'string') {
        throw invalidArgument('Use a catalog-qualified Iceberg table name on a remote SparkContext');
      }
      if ('limit' in options || 'signal' in options) {
        throw invalidArgument('Use RDD.take for a global limit and Spark job cancellation for Iceberg reads');
      }
      const key = Symbol('iceberg');
      const settings = { ...options } as Options;
      const remotePlan: RemoteRDDPlanProvider | undefined = this.isRemote && typeof table === 'string'
        ? async (partitionId, evaluation) => {
            const plans = await evaluation.getOrCreate(key, async () => planIcebergPartitions(
              table, await this._loadIcebergTable(table, evaluation.signal), settings, partitions,
            ));
            return { source: plans[partitionId]!, operations: [] };
          }
        : undefined;
      return this._createRDD(
        INTERNAL_FACTORY_TOKEN,
        'IcebergRDD',
        partitions,
        [],
        (partitionId, evaluation) => new RowStream(deferredRows(async () => {
          const { handle, files } = await evaluation.getOrCreate(key, async () => {
            const handle = typeof table === 'string'
              ? rowTable<Task, Row, Options>(await this._loadIcebergTable(table, evaluation.signal))
              : table;
            return { handle, files: await handle.planFiles?.(settings) };
          });
          const request = { ...settings, signal: evaluation.signal };
          if (files === undefined) {
            // A catalog-managed scan owns its file planning. Open that stream exactly once.
            return partitionId === 0 ? rowsOf(handle.scan(request)) : arrayRows<Row>([], evaluation.signal);
          }
          const start = Math.floor(partitionId * files.length / partitions);
          const end = Math.floor((partitionId + 1) * files.length / partitions);
          if (start === end) return arrayRows<Row>([], evaluation.signal);
          return rowsOf(handle.scan(request, files.slice(start, end)));
        })),
        remotePlan,
      );
    },
  };

  textFile(path: string, minPartitions = this.defaultParallelism): RDD<string> {
    this.#assertActive();
    validateInputPath(path);
    validatePartitionCount(minPartitions);
    const location = this._location(path);
    const source = typeof location === 'string' ? resolveInputPaths(location) : location;
    const scratch = this.conf.get('spark.local.dir');
    const key = Symbol('textFile');
    return this._createRDD(
      INTERNAL_FACTORY_TOKEN,
      'TextFileRDD',
      minPartitions,
      [],
      (partitionId, evaluation) => new RowStream(deferredRows(async () => {
        const partitions = await evaluation.getOrCreate(key, async () => {
          const paths = 'fs' in source
            ? (await stageInputs(source, evaluation, scratch)).map(input => input.file)
            : source;
          return buildTextFilePartitions(paths, minPartitions, evaluation.signal);
        });
        const splits = partitions[partitionId] ?? [];
        return concatenatedRows(splits.length, (index) =>
          rowsOf(readTextSplit(splits[index]!, evaluation.signal)));
      })),
      'fs' in source ? this.#workerFilePlan(source, minPartitions, 'lines') : undefined,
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
      readTextFile,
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
    const location = this._location(path);
    const source = typeof location === 'string' ? resolveInputPaths(location) : location;
    const scratch = this.conf.get('spark.local.dir');
    const key = Symbol(name);
    const remotePlan = 'fs' in source
      ? this.#workerFilePlan(source, minPartitions, name === 'BinaryFilesRDD' ? 'binary' : 'whole')
      : undefined;
    return this._createPairRDD(INTERNAL_FACTORY_TOKEN, {
      name,
      ...(remotePlan && { remotePlan }),
      numPartitions: minPartitions,
      dependencies: [],
      computePartition: async function* (partitionId, evaluation) {
        const files = await evaluation.getOrCreate(key, async () => 'fs' in source
          ? stageInputs(source, evaluation, scratch)
          : (await listInputFiles(source)).map(file => ({ file, uri: file })),
        );
        const start = Math.floor(partitionId * files.length / minPartitions);
        const end = Math.floor((partitionId + 1) * files.length / minPartitions);
        for (let index = start; index < end; index += 1) {
          evaluation.signal.throwIfAborted();
          const { file, uri } = files[index]!;
          yield [uri, await read(file, evaluation.signal)] as const;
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
    return this.#trackJob(this.#runJob(rdd, process, partitions, options, true));
  }

  /** @internal */
  async _runJobWithResults<T, U>(
    rdd: RDD<T>,
    process: (task: TaskContext, values: AsyncIterable<T>) => MaybePromise<U>,
    onResult: (partitionId: number, result: U) => void,
    options: RunJobOptions,
  ): Promise<void> {
    await this.#trackJob(this.#runJob(rdd, process, undefined, options, true, onResult));
  }

  #trackJob<T>(job: Promise<T>): Promise<T> {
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
    onResult?: (partitionId: number, result: U) => void,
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
    const jobMetrics = checkpointAfterJob ? this.#startJobMetrics(jobId) : undefined;
    try {
      const plan = buildJobPlan(rdd as RDD<unknown>);
      const stageForRDD = createStageResolver(plan);
      const signal = options.signal === undefined
        ? this.#stopController.signal
        : AbortSignal.any([options.signal, this.#stopController.signal]);
      const run = (): Promise<U[]> => runTasks({
        sparkContext: this,
        jobId,
        parallelism: this.#maxTaskConcurrency,
        maxFailures: this.#maxTaskFailures,
        ...(this.isRemote ? {} : { taskTimeoutMs: this.#taskTimeoutMs }),
        scheduler: this.#taskScheduler,
        stageId: plan.resultStageId,
        stageForRDD,
        signal,
        ...(onResult === undefined ? {} : { onResult }),
        tasks: selected.map((partitionId) => ({
          partitionId,
          stageId: plan.resultStageId,
          run: async (taskContext, evaluation) => {
            const rows = throwOnAbort(rdd.computePartition(partitionId, evaluation), evaluation.signal);
            try {
              return await process(taskContext, rows);
            } finally {
              await rows.release();
            }
          },
        })),
      });
      const results = jobMetrics === undefined
        ? await run()
        : await withTaskAttemptObserver(this.#createTaskAttemptObserver(jobMetrics), run);
      if (checkpointAfterJob) {
        await this._checkpointMarkedRdds(rdd as RDD<unknown>, signal);
      }
      if (jobMetrics !== undefined) this.#finishJobMetrics(jobMetrics, 'succeeded');
      return results;
    } catch (error) {
      if (jobMetrics !== undefined) {
        const status = options.signal?.aborted || this.#stopController.signal.aborted
          ? 'cancelled'
          : 'failed';
        this.#finishJobMetrics(jobMetrics, status, error);
      }
      throw error;
    }
  }

  #startJobMetrics(jobId: number): MutableSparkJobMetrics {
    const metrics: MutableSparkJobMetrics = {
      jobId,
      startedAt: new Date().toISOString(),
      startedAtMs: performance.now(),
      stageIds: new Set(),
      taskKeys: new Set(),
      completedTaskKeys: new Set(),
      failedTaskKeys: new Set(),
      retriedTaskKeys: new Set(),
      status: 'running',
      durationMs: 0,
      recentTaskAttempts: [],
      taskAttempts: 0,
      failedTaskAttempts: 0,
    };
    this.#jobMetrics.set(jobId, metrics);
    this.#jobCapture.getStore()?.push(jobId);
    while (this.#jobMetrics.size > maxRecentJobMetrics) {
      const oldestJobId = this.#jobMetrics.keys().next().value;
      if (oldestJobId === undefined) break;
      this.#jobMetrics.delete(oldestJobId);
    }
    return metrics;
  }

  #createTaskAttemptObserver(metrics: MutableSparkJobMetrics): TaskAttemptObserver {
    const finish = (task: TaskContext, status: SparkTaskMetrics['status']): void => {
      const recent = metrics.recentTaskAttempts;
      if (recent.length === 100) recent.shift();
      recent.push(finishAttempt(task, status));
    };
    const taskKey = (taskContext: TaskContext): string =>
      `${taskContext.stageId}:${taskContext.partitionId}`;
    return {
      started: (taskContext) => {
        const key = taskKey(taskContext);
        metrics.stageIds.add(taskContext.stageId);
        metrics.taskKeys.add(key);
        startAttempt(taskContext);
        metrics.taskAttempts += 1;
        if (taskContext.attemptNumber > 0) metrics.retriedTaskKeys.add(key);
      },
      completed: (taskContext) => {
        finish(taskContext, 'succeeded');
        metrics.completedTaskKeys.add(taskKey(taskContext));
      },
      failed: (taskContext, willRetry) => {
        finish(taskContext, 'failed');
        metrics.failedTaskAttempts += 1;
        if (!willRetry) metrics.failedTaskKeys.add(taskKey(taskContext));
      },
    };
  }

  #finishJobMetrics(
    metrics: MutableSparkJobMetrics,
    status: Exclude<SparkJobStatus, 'running'>,
    error?: unknown,
  ): void {
    metrics.status = status;
    metrics.completedAt = new Date().toISOString();
    metrics.durationMs = Math.max(0, performance.now() - metrics.startedAtMs);
    if (status === 'failed' && error !== undefined) {
      metrics.errorMessage = error instanceof Error ? error.message : String(error);
    }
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
    if (!Array.isArray(result.blockCounts) || result.blockCounts.length !== shuffleOutput.numPartitions ||
      result.blockCounts.some((count) => !Number.isSafeInteger(count) || count < 0)) {
      throw new SparkError('TASK_FAILED', 'Executor returned invalid shuffle block counts');
    }
    const output = {
      endpoint: result.endpoint,
      mapPartitionId: task.partitionId,
      attemptNumber: task.attemptNumber,
      blockCounts: result.blockCounts,
      ...(shuffleOutput.partitionMode === 'roundRobin' ? { recordCount: recordCount as number } : {}),
    };
    if (shuffleOutput.measureBytes && result.blockBytes !== undefined) {
      const bytes = result.blockBytes;
      if (!Array.isArray(bytes) || bytes.length !== shuffleOutput.numPartitions ||
          output.blockCounts.some((count, i) => !Number.isSafeInteger(bytes[i]) || bytes[i]! < 0 ||
            Boolean(bytes[i]) !== Boolean(count))) {
        throw new SparkError('TASK_FAILED', 'Executor returned invalid shuffle byte counts');
      }
      shuffleBytes.set(output, bytes);
    }
    return output;
  }

  async #runRemoteTask<T>(
    token: symbol,
    plan: RemoteRDDPlan,
    task: RemoteTaskAttempt,
    shuffleOutput?: RemoteShuffleOutputDescriptor,
    excludedEndpoint?: string,
  ): Promise<{
    readonly endpoint: string;
    readonly result: T[];
    readonly blockCounts?: readonly number[];
    readonly blockBytes?: readonly number[];
  }> {
    if (!isInternalFactoryToken(token)) {
      throw invalidArgument('Remote tasks are created by SparkContext');
    }
    this.#assertActive();
    if (!this.isRemote || this.#executorToken === undefined) {
      throw invalidArgument('Remote task execution requires spark.master=remote');
    }
    // Attempts of a task rotate through the executors.
    const preferred = (task.jobId + task.stageId + task.partitionId + task.attemptNumber) %
      this.#executorUrls.length;
    let endpoint = this.#executors.select(preferred, excludedEndpoint);
    const refused = new Set<string>();
    let broadcastRepairs = 0;
    const remotePlan = selectRemotePartition(plan, task.partitionId);
    const captures = getRemoteBroadcastCaptures(remotePlan, [
      shuffleOutput?.partitioner,
      shuffleOutput?.mapSideCombine?.createCombiner,
      shuffleOutput?.mapSideCombine?.mergeValue,
    ].filter((descriptor) => descriptor !== undefined));
    if (task.attemptNumber > 0 && this.#executors.isLost(endpoint)) {
      // Every executor is unreachable. One of them may be restarting.
      await delay(Math.min(2_000, 125 * 2 ** task.attemptNumber), undefined, {
        signal: task.signal,
      });
    }
    for (;;) {
      task.signal.throwIfAborted();
      const release = this.#retainRemoteBroadcasts(endpoint, captures);
      const target = endpoint;
      const deadline = new TaskDeadline(this.#taskTimeoutMs, () => new SparkError('TASK_FAILED',
        `Executor ${target} exceeded the ${this.#taskTimeoutMs}ms deadline for task ${task.partitionId}`));
      deadline.start();
      const lost = this.#executors.lostSignal(endpoint);
      let failure: unknown;
      try {
        return await this.#sendRemoteTask<T>(endpoint, {
          ...task,
          signal: AbortSignal.any([task.signal, deadline.signal, lost]),
        }, remotePlan, shuffleOutput, captures, deadline);
      } catch (error) {
        failure = error;
        if (!task.signal.aborted) {
          if (lost.aborted) failure = lost.reason;
          else if (deadline.signal.aborted) failure = deadline.signal.reason;
        }
      } finally {
        deadline.stop();
        release();
      }
      // An executor that stopped working should not receive the next attempt.
      if (deadline.signal.aborted) this.#checkExecutor(endpoint, true);
      if (failure instanceof ExecutorConnectionError) {
        this.#checkExecutor(endpoint, failure.refused);
        if (failure.refused) {
          // The task never started, so another executor can run this attempt.
          this.#executors.avoid(endpoint);
          refused.add(endpoint);
          const next = this.#executors.select(preferred, ...refused);
          if (!refused.has(next) && !this.#executors.isLost(next)) {
            endpoint = next;
            continue;
          }
        }
      }
      if (failure instanceof MissingBroadcastError && broadcastRepairs < 3) {
        // The executor restarted or dropped this context's data.
        broadcastRepairs += 1;
        for (const id of failure.ids) this.#broadcastUploads.delete(`${endpoint}\0${id}`);
        continue;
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
    deadline: TaskDeadline,
  ): Promise<{
    readonly endpoint: string;
    readonly result: T[];
    readonly blockCounts?: readonly number[];
    readonly blockBytes?: readonly number[];
  }> {
    const url = new URL('v1/tasks', `${endpoint}/`).toString();
    this.#startHeartbeat(endpoint);
    await Promise.all(
      captures.map((capture) =>
        this.#ensureRemoteBroadcast(endpoint, capture, task.signal)),
    );
    const body = serialize({
      contextId: this.#remoteContextId,
      jobId: task.jobId,
      stageId: task.stageId,
      partitionId: task.partitionId,
      attemptNumber: task.attemptNumber,
      plan: remotePlan,
      ...(shuffleOutput === undefined ? {} : { shuffleOutput }),
    });
    let response: Response;
    let received: Buffer;
    try {
      response = await fetch(url, {
        method: 'POST',
        headers: {
          authorization: `Bearer ${this.#executorToken}`,
          'content-type': taskContentType,
          [taskContextHeader]: this.#remoteContextId,
          ...(shuffleOutput === undefined ? {} : { [taskShuffleHeader]: shuffleOutput.shuffleId }),
        },
        body,
        signal: task.signal,
      });
      received = response.headers.has(taskQueuedHeader)
        ? await receiveQueuedTask(response, deadline)
        : Buffer.from(await response.arrayBuffer());
    } catch (error) {
      task.signal.throwIfAborted();
      throw new ExecutorConnectionError(endpoint, error);
    }
    const contentType = response.headers.get('content-type') ?? '';
    if (!contentType.startsWith(taskContentType)) {
      throw executorResponseError(endpoint, response.status, received, response.status === 413
        ? { advice: `. Partition ${task.partitionId} may need to be split into more partitions` }
        : {});
    }
    // Tasks that wait or run for long send padding to keep the connection open.
    const start = received.findIndex((byte) => byte !== runningPadding && byte !== queuedPadding);
    const payload = deserialize(start > 0 ? received.subarray(start) : received) as {
      readonly ok?: boolean;
      readonly result?: T[];
      readonly blockCounts?: readonly number[];
      readonly blockBytes?: readonly number[];
      readonly error?: Partial<RemoteTaskFailure>;
      readonly accumulatorUpdates?: readonly RemoteAccumulatorUpdate[];
    };
    if (!response.ok || payload.ok !== true || !Array.isArray(payload.result)) {
      if (isShuffleFetchFailure(payload.error?.shuffleFetch)) {
        throw new ShuffleFetchError(
          payload.error.shuffleFetch,
          payload.error?.message ?? 'Shuffle block is unavailable',
        );
      }
      const { error: details } = payload;
      const message = `Executor ${endpoint} failed: ${details?.message ?? `HTTP ${response.status}`}`;
      if (Array.isArray(details?.missingBroadcasts)) {
        throw new MissingBroadcastError(message, details.missingBroadcasts);
      }
      throw new SparkError(
        isSparkErrorCode(details?.code) ? details.code : 'TASK_FAILED',
        message,
        { cause: remoteCause(details) },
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
        (update.count !== undefined && (typeof update.count !== 'bigint' || update.count < 1n)) ||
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
      taskContext._recordAccumulatorUpdate(accumulator, update.value, update.count ?? 1n);
    }
    if (payload.blockCounts !== undefined && (!Array.isArray(payload.blockCounts) ||
      payload.blockCounts.some((count) => !Number.isSafeInteger(count) || count < 0))) {
      throw invalidArgument(`Executor ${endpoint} returned invalid shuffle block counts`);
    }
    return {
      endpoint,
      result: payload.result,
      ...(payload.blockBytes === undefined ? {} : { blockBytes: payload.blockBytes }),
      ...(payload.blockCounts === undefined ? {} : { blockCounts: payload.blockCounts }),
    };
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
    /** How many partitions may be computed at once. The number grows with each one read. */
    maxConcurrent = 1,
    planReads?: (plan: RemoteRDDPlan) => ((id: number) => RemoteRDDPlan)[] | undefined,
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
    const jobMetrics = this.#startJobMetrics(jobId);
    const evaluation = new EvaluationContext(this, jobId, signal, {
      parallelism: this.#maxTaskConcurrency,
      maxFailures: this.#maxTaskFailures,
      hasRecordLimit: maxRecords !== undefined,
      ...(this.isRemote ? {} : { taskTimeoutMs: this.#taskTimeoutMs }),
      scheduler: this.#taskScheduler,
      stageForRDD: createStageResolver(plan),
      onTaskFailure: (error) => iteratorController.abort(error),
    });
    this.#activeIterators.add(evaluation);
    const ahead: Promise<readonly T[]>[] = [];
    let completed = false;
    let failure: { readonly error: unknown } | undefined;
    let emitted = 0;
    try {
      signal.throwIfAborted();
      if (maxRecords !== undefined) {
        let nextPartition = 0;
        let batchSize = 1;
        while (nextPartition < rdd.numPartitions && emitted < maxRecords) {
          const limit = maxRecords - emitted;
          const count = Math.min(batchSize, rdd.numPartitions - nextPartition);
          const ids = Array.from({ length: count }, (_, index) => nextPartition + index);
          let partitionRdd = rdd;
          if (this.isRemote) {
            const takePartition = this.task(async function* (values: AsyncIterable<T>) {
              let taken = 0;
              for await (const value of values) {
                TaskContext.get().signal.throwIfAborted();
                yield value;
                if (++taken >= limit) return;
              }
            }, { limit });
            partitionRdd = rdd.mapPartitions(takePartition);
          }
          const batches = await withTaskAttemptObserver(
            this.#createTaskAttemptObserver(jobMetrics),
            () => evaluation.runTasks(
              ids,
              (partitionId) => collectUpTo(
                partitionRdd.computePartition(partitionId, evaluation), limit, signal,
              ),
              plan.resultStageId,
            ),
          );
          nextPartition += count;
          for (const rows of batches) {
            const selected = rows.slice(0, maxRecords - emitted);
            emitted += selected.length;
            if (emitted >= maxRecords || nextPartition === rdd.numPartitions) completed = true;
            yield selected;
            if (emitted >= maxRecords) return;
          }
          batchSize = emitted === 0
            ? Math.min(rdd.numPartitions, batchSize * 4)
            : Math.max(1, Math.ceil((maxRecords - emitted) * nextPartition / emitted * 1.5));
        }
        completed = true;
        return;
      }
      let reads: ((id: number) => RemoteRDDPlan)[] | undefined;
      if (planReads && this.isRemote && rdd.numPartitions) {
        this.#measuredJobs.add(jobId);
        const remote = await withTaskAttemptObserver(
          this.#createTaskAttemptObserver(jobMetrics),
          () => rdd._remotePlanFor(0, evaluation),
        );
        if (remote) reads = planReads(remote);
      }
      const count = reads?.length ?? rdd.numPartitions;
      const compute = (partitionId: number): Promise<readonly T[]> => withTaskAttemptObserver(
        this.#createTaskAttemptObserver(jobMetrics),
        () => runTaskWithRetries({
          task: {
            partitionId,
            stageId: plan.resultStageId,
            run: async (taskContext, taskEvaluation) => {
              if (reads) {
                return this._runRemotePartition<T>(
                  INTERNAL_FACTORY_TOKEN, reads[partitionId]!(partitionId), taskContext,
                );
              }
              const values = rdd.computePartition(partitionId, taskEvaluation);
              return collectAsync(values, signal);
            },
          },
          jobId,
          stageId: plan.resultStageId,
          maxFailures: this.#maxTaskFailures,
          signal,
          evaluation,
        }),
      );
      let started = 0;
      for (let partitionId = 0; partitionId < count; partitionId += 1) {
        signal.throwIfAborted();
        const limit = Math.min(maxConcurrent, partitionId + 1);
        while (started < count && ahead.length < limit) {
          const pending = compute(started);
          // A failure is reported when its partition is reached.
          pending.catch(() => undefined);
          ahead.push(pending);
          started += 1;
        }
        yield await ahead.shift()!;
      }
      completed = true;
    } catch (error) {
      failure = { error };
      throw error;
    } finally {
      try {
        if (completed) {
          await this._checkpointMarkedRdds(rdd as RDD<unknown>, signal);
        }
      } finally {
        try {
          if (ahead.length > 0) {
            iteratorController.abort();
            await Promise.allSettled(ahead);
          }
          await evaluation.cleanup();
        } finally {
          this.#measuredJobs.delete(jobId);
          this.#activeIterators.delete(evaluation);
          iteratorController.abort();
          const status = failure !== undefined
            ? parentSignal.aborted ? 'cancelled' : 'failed'
            : completed ? 'succeeded' : 'cancelled';
          this.#finishJobMetrics(jobMetrics, status, failure?.error);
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
    const pending = [{ rdd: root, expanded: false }];
    while (pending.length > 0) {
      const { rdd, expanded } = pending.pop()!;
      if (expanded) {
        if (rdd._checkpointIsRequested()) candidates.push(rdd);
        continue;
      }
      if (visited.has(rdd.id)) continue;
      visited.add(rdd.id);
      pending.push({ rdd, expanded: true });
      for (let index = rdd.dependencies.length - 1; index >= 0; index -= 1) {
        pending.push({ rdd: rdd.dependencies[index]!.rdd, expanded: false });
      }
    }

    for (const rdd of candidates) {
      while (rdd._checkpointIsRequested()) {
        signal.throwIfAborted();
        const existing = this.#checkpointing.get(rdd.id);
        if (existing !== undefined) {
          try {
            await this.#taskScheduler.wait(waitWithSignal(existing, signal));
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
        const pending: Promise<void> = this.#taskScheduler
          .detach(() => this.#writeCheckpoint(rdd, base, signal))
          .finally(() => {
            if (this.#checkpointing.get(rdd.id) === pending) {
              this.#checkpointing.delete(rdd.id);
            }
          });
        this.#checkpointing.set(rdd.id, pending);
        await this.#taskScheduler.wait(pending);
      }
    }
  }

  /** @internal */
  async _writeWorkerOutput(input: RDD<unknown>, location: RemotePath, signal: AbortSignal, checkpoint: boolean) {
    const { root, path: target, fs } = location;
    if (target === '/' || !fs.commitParts || !fs.discardParts) {
      throw invalidArgument('Worker writes require a supported output directory');
    }
    const draft = target.slice(0, target.lastIndexOf('/') + 1) + '.spark-tasks-' + randomUUID();
    const sink = this._createRDD<string>(INTERNAL_FACTORY_TOKEN, 'WorkerOutput', input.numPartitions,
      [{ rdd: input, kind: 'narrow' }],
      () => { throw invalidArgument('Worker output requires a remote task'); },
      async (id, evaluation) => {
        const plan = await input._remotePlanFor(id, evaluation);
        if (!plan) throw invalidArgument('Worker output requires a remote plan');
        return { ...selectRemotePartition(plan, id), output: { uri: root + draft, checkpoint } };
      });
    try {
      const attempts = await this.#runJob(sink, (_task, values) => collectAsync(values, signal),
        undefined, { signal }, !checkpoint);
      const parts = attempts.map((result, id) => {
        if (result.length !== 1 || typeof result[0] !== 'string' || !/^[a-f0-9-]{36}$/.test(result[0])) {
          throw new SparkError('TASK_FAILED', 'Invalid worker output receipt');
        }
        return { name: checkpointPartitionName(id, input.numPartitions), stagedPath: draft + '/' + result[0] };
      });
      signal.throwIfAborted();
      await fs.commitParts(target, parts, signal, checkpoint ? 'SPARKTS2 ' + input.numPartitions : '');
    } finally {
      await fs.discardParts(draft).catch(error => process.emitWarning('Worker staging cleanup failed: ' + error));
    }
  }

  async #writeCheckpoint(rdd: RDD<unknown>, base: string, signal: AbortSignal): Promise<void> {
    const location = this._location(base);
    const name = `rdd-${rdd.id}-${randomUUID()}`;
    if (typeof location === 'string') {
      await this.#writeCheckpointFiles(rdd, location, join(location, name), signal);
      return;
    }
    const path = (location.path === '/' ? '' : location.path) + '/' + name;
    if (this._usesWorkerWrites(location.root)) {
      await this._writeWorkerOutput(rdd, { ...location, path }, signal, true);
      rdd._markCheckpointed(location.root + path);
      return;
    }
    const stage = await createOwnedTemporaryDirectory(this.conf.get('spark.local.dir'), 'spark-checkpoint-');
    try {
      const directory = join(stage, name);
      await this.#writeCheckpointFiles(rdd, stage, directory, signal, { ...location, path });
    } finally { await rm(stage, { recursive: true, force: true }); }
  }

  async #writeCheckpointFiles(rdd: RDD<unknown>, base: string, directory: string, signal: AbortSignal,
    remote?: RemotePath): Promise<void> {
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
      await writeFile(join(directory, '_SUCCESS'), 'SPARKTS2 ' + rdd.numPartitions, { flag: 'wx' });
      signal.throwIfAborted();
      if (remote) await publishDirectory(remote, directory, signal);
      rdd._markCheckpointed(remote ? remote.root + remote.path : directory);
    } catch (error) {
      // A cancelled writer can still rename its temporary file while cleanup runs.
      // Serialize the two removals and preserve the original task error.
      const writers = [...pendingWrites];
      const discard = () => rm(directory, { recursive: true, force: true, maxRetries: 3, retryDelay: 10 });
      const removed = await discard().then(() => true, () => false);
      if (!removed || writers.length > 0) {
        const cleanup = Promise.allSettled(writers).then(discard);
        this.#checkpointCleanups.add(cleanup);
        void cleanup.catch(reason => process.emitWarning('Checkpoint cleanup failed: ' + reason))
          .finally(() => this.#checkpointCleanups.delete(cleanup));
      }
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

  /** Calls `stop()` at the end of an `await using` scope. */
  [Symbol.asyncDispose](): Promise<void> {
    return this.stop();
  }

  stop(): Promise<void> {
    // A task may request shutdown itself. Waiting for its own slot would deadlock.
    const calledFromTask = this.#taskScheduler.isRunningTask();
    if (this.#stopPromise !== undefined) {
      return calledFromTask ? Promise.resolve() : this.#stopPromise;
    }
    this.#stopped = true;
    this.#stopPromise = Promise.resolve().then(() => this.#finishStop());
    this.#stopController.abort(
      new SparkError('CONTEXT_STOPPED', 'SparkContext has been stopped'),
    );
    for (const timer of this.#heartbeatTimers.values()) clearTimeout(timer);
    this.#heartbeatTimers.clear();
    for (const broadcast of this.#broadcasts) {
      broadcast._destroyFromContext();
    }
    this.#broadcasts.clear();
    return calledFromTask ? Promise.resolve() : this.#stopPromise;
  }

  async #finishStop(): Promise<void> {
    await Promise.allSettled([
      ...this.#activeJobs,
      ...this.#checkpointing.values(),
      ...Array.from(this.#activeIterators, (evaluation) => evaluation.cleanup()),
    ]);
    await this.#taskScheduler.whenIdle();
    await this.#localThreads?.close();
    for (const cache of this.#partitionCaches) this._releasePartitionCache(cache);
    await Promise.allSettled(this.#partitionCacheCleanups);
    await Promise.allSettled(this.#checkpointCleanups);
    this.#activeIterators.clear();
    await Promise.allSettled([...this.#broadcastCleanup]);
    await Promise.allSettled([...this.#broadcastUploads.values()]);
    await Promise.all(this.#executorUrls
      .filter((endpoint) => !this.#executors.isLost(endpoint))
      .flatMap((endpoint) => [
        this.#deleteRemoteBroadcasts(endpoint),
        ...(this.#missedHeartbeats.has(endpoint) ? [this.#deleteRemoteContext(endpoint)] : []),
      ]));
    this.#missedHeartbeats.clear();
    this.#remoteBroadcastValues.clear();
    this.#broadcastUploads.clear();
    this.#broadcastUses.clear();
    this.#broadcastDeletes.clear();
    this.#accumulators.clear();
    this.#accumulatorKinds.clear();
  }

  #startHeartbeat(endpoint: string): void {
    if (this.#stopped || this.#missedHeartbeats.has(endpoint)) return;
    this.#missedHeartbeats.set(endpoint, 0);
    this.#scheduleHeartbeat(endpoint, this.#heartbeatIntervalMs);
  }

  /** Contacts an executor right away after a request to it failed. */
  #checkExecutor(endpoint: string, suspicious: boolean): void {
    if (suspicious) {
      this.#missedHeartbeats.set(endpoint,
        Math.max(this.#missedHeartbeats.get(endpoint) ?? 0, maxMissedHeartbeats - 1));
    }
    this.#scheduleHeartbeat(endpoint, 0);
  }

  #scheduleHeartbeat(endpoint: string, delayMs: number): void {
    if (this.#stopped) return;
    clearTimeout(this.#heartbeatTimers.get(endpoint));
    const timer = setTimeout(() => { void this.#sendHeartbeat(endpoint); }, delayMs);
    timer.unref();
    this.#heartbeatTimers.set(endpoint, timer);
  }

  async #sendHeartbeat(endpoint: string): Promise<void> {
    const url = new URL(`v1/contexts/${this.#remoteContextId}`, `${endpoint}/`).toString();
    let next = this.#heartbeatIntervalMs;
    // Keep the deadline alive for the full request, including a stalled response.
    const deadline = new AbortController();
    const timer = setTimeout(() => deadline.abort(),
      Math.min(remoteCleanupTimeoutMs, Math.max(1_000, this.#heartbeatIntervalMs)));
    timer.unref();
    try {
      const response = await fetch(url, {
        method: 'PUT',
        headers: { authorization: `Bearer ${this.#executorToken}` },
        signal: AbortSignal.any([this.#stopController.signal, deadline.signal]),
      });
      await response.body?.cancel();
      this.#missedHeartbeats.set(endpoint, 0);
      this.#executors.recover(endpoint);
      const stale = this.#staleShuffles.get(endpoint) ?? [];
      this.#staleShuffles.delete(endpoint);
      for (const shuffleId of stale) void this.#deleteRemoteShuffle(endpoint, shuffleId);
    } catch (error) {
      const missed = (this.#missedHeartbeats.get(endpoint) ?? 0) + 1;
      this.#missedHeartbeats.set(endpoint, missed);
      if (missed >= maxMissedHeartbeats && !this.#stopped) {
        this.#executors.lose(endpoint, new ExecutorConnectionError(endpoint, error));
      }
      // Look again soon, so that a frozen executor does not hold its tasks for long.
      next = Math.min(next, 1_000);
    } finally {
      clearTimeout(timer);
    }
    this.#scheduleHeartbeat(endpoint, next);
  }

  async #deleteRemoteContext(endpoint: string): Promise<void> {
    const url = new URL(`v1/contexts/${this.#remoteContextId}`, `${endpoint}/`).toString();
    await fetch(url, {
      method: 'DELETE',
      headers: { authorization: `Bearer ${this.#executorToken}` },
      signal: AbortSignal.timeout(remoteCleanupTimeoutMs),
    }).catch(() => undefined);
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
    const configuredMemoryLimit = parseMemoryLimitBytes(this.conf.get('spark.memory.limit'));
    const maxBufferedBytes = configuredMemoryLimit === undefined
      ? 8 * 1024 * 1024
      : Math.max(1, Math.floor(configuredMemoryLimit / this.defaultParallelism));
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
          return Promise.all([...this.#missedHeartbeats.keys()].map((endpoint) => {
            if (!this.#executors.isLost(endpoint)) {
              return this.#deleteRemoteShuffle(endpoint, shuffleId);
            }
            // The files are deleted when the executor answers again. Otherwise
            // it drops them itself once the context's lease ends.
            const stale = this.#staleShuffles.get(endpoint) ?? [];
            this.#staleShuffles.set(endpoint, [...stale, shuffleId]);
            return undefined;
          })).then(() => undefined);
        });
        const stageId = evaluation.stageIdFor(source.id) ??
          TaskContext.getOptional()?.stageId ?? 0;
        const output = {
          contextId: this.#remoteContextId,
          shuffleId,
          numPartitions,
          partitionMode,
          ...(this.#measuredJobs.has(evaluation.jobId) && { measureBytes: true }),
          maxBufferedBytes,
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
            const aligned = { ...mapOutput, roundRobinOffset: offset };
            const bytes = shuffleBytes.get(mapOutput);
            if (bytes) shuffleBytes.set(aligned, bytes);
            mapOutputs[index] = aligned;
            nextPartition = (nextPartition + mapOutput.recordCount! % numPartitions) % numPartitions;
          }
        }
        const repairs = new Map<number, Promise<boolean>>();
        const repairCounts = new Map<number, number>();
        const repairErrors = new Map<number, SparkError>();
        const failedMapsByEndpoint = new Map<string, Set<number>>();
        const repairedMaps = new Set<number>();
        const repair = async (id: number, lostEndpoint: string): Promise<boolean> => {
          const current = mapOutputs[id]!;
          const [replacement] = await evaluation.runTasks(
            [id],
            () => runMap(id, current.attemptNumber + 1, lostEndpoint),
            stageId,
          );
          if (replacement === undefined) return false;
          if (partitionMode === 'roundRobin' && replacement.recordCount !== current.recordCount) {
            const error = new SparkError(
              'TASK_FAILED',
              `Recomputed shuffle partition ${id} changed its row count`,
            );
            repairErrors.set(id, error);
            throw error;
          }
          const repaired = {
            ...replacement,
            ...(current.roundRobinOffset === undefined
              ? {}
              : { roundRobinOffset: current.roundRobinOffset }),
          };
          const bytes = shuffleBytes.get(replacement);
          if (bytes) shuffleBytes.set(repaired, bytes);
          mapOutputs[id] = repaired;
          repairedMaps.add(id);
          return true;
        };
        const startRepair = (id: number, lostEndpoint: string): Promise<boolean> => {
          const existing = repairs.get(id);
          if (existing !== undefined) return existing;
          const count = repairCounts.get(id) ?? 0;
          if (count >= this.#maxTaskFailures) return Promise.resolve(false);
          repairCounts.set(id, count + 1);
          const pending = evaluation.detach(() => repair(id, lostEndpoint))
            .finally(() => { repairs.delete(id); });
          repairs.set(id, pending);
          return pending;
        };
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
          // One missing block can be isolated. Failures from distinct maps
          // provide evidence that the executor has lost its shuffle outputs.
          const failedMaps = failedMapsByEndpoint.get(failure.endpoint) ?? new Set<number>();
          failedMaps.add(id);
          failedMapsByEndpoint.set(failure.endpoint, failedMaps);
          const lostIds = this.#executors.isLost(failure.endpoint) || failedMaps.size >= 2
            ? mapOutputs.flatMap(({ endpoint, mapPartitionId }) =>
                endpoint === failure.endpoint && mapPartitionId !== id && !repairedMaps.has(mapPartitionId)
                  ? [mapPartitionId] : [])
            : [];
          const primary = startRepair(id, failure.endpoint);
          const others = lostIds.map((lostId) => startRepair(lostId, failure.endpoint));
          // A failed repair of another map must not fail this reducer's repair.
          const results = await evaluation.waitFor(Promise.allSettled([primary, ...others]));
          const repaired = results[0]!;
          if (repaired.status === 'rejected') throw repaired.reason;
          return repaired.value;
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
          fetchTimeoutMs: this.#taskTimeoutMs === 0
            ? maxFetchTimeoutMs
            : Math.max(50, Math.min(maxFetchTimeoutMs, Math.floor(this.#taskTimeoutMs / 4))),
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
    knownPartitionSize?: (partitionId: number) => bigint,
    knownRowCount?: bigint,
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
      ...(knownPartitionSize === undefined ? {} : { knownPartitionSize }),
      ...(knownRowCount === undefined ? {} : { knownRowCount }),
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
      computePartition: (partitionId, evaluation) =>
        new RowStream(mapRows(parent._rows(partitionId, evaluation), mapper)),
    });
  }

  /** @internal */
  _createPairRDD<K, V>(token: symbol, options: {
    readonly name: string;
    readonly numPartitions: number;
    readonly dependencies: readonly RDDDependency[];
    readonly computePartition: PartitionCompute<readonly [K, V]>;
    readonly partitioner?: Partitioner<K>;
    readonly partitionCounts?: () => RDD<bigint>;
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
      let response: Response;
      try {
        response = await fetch(url, {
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
      } catch (error) {
        this.#stopController.signal.throwIfAborted();
        throw new ExecutorConnectionError(endpoint, error);
      }
      if (response.status === 204) return;
      throw executorResponseError(endpoint, response.status,
        Buffer.from(await response.arrayBuffer()), { subject: ` for broadcast ${capture.id}` });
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

function createStageResolver(
  plan: SparkJobPlan,
): (rddId: number) => number | undefined {
  const stageIds = new Map(
    plan.stages.map(({ rootRDDId, stageId }) => [rootRDDId, stageId]),
  );
  return (rddId) => stageIds.get(rddId);
}

function snapshotSparkJobMetrics(metrics: MutableSparkJobMetrics): SparkJobMetrics {
  return Object.freeze({
    jobId: metrics.jobId,
    status: metrics.status,
    startedAt: metrics.startedAt,
    ...(metrics.completedAt === undefined ? {} : { completedAt: metrics.completedAt }),
    durationMs: metrics.status === 'running'
      ? Math.max(0, performance.now() - metrics.startedAtMs)
      : metrics.durationMs,
    stageCount: metrics.stageIds.size,
    taskCount: metrics.taskKeys.size,
    recentTaskAttempts: Object.freeze([...metrics.recentTaskAttempts]),
    taskAttempts: metrics.taskAttempts,
    completedTasks: metrics.completedTaskKeys.size,
    failedTasks: metrics.failedTaskKeys.size,
    failedTaskAttempts: metrics.failedTaskAttempts,
    retriedTasks: metrics.retriedTaskKeys.size,
    ...(metrics.errorMessage === undefined ? {} : { errorMessage: metrics.errorMessage }),
  });
}
