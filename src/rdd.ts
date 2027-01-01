import { writeTextRows } from './text-output.js';
import { publishDirectory } from './file-system.js';
import { createOwnedTemporaryDirectory } from './temp-directory.js';
import { randomUUID } from 'node:crypto';
import { mkdir, rename, rm, writeFile } from 'node:fs/promises';
import { basename, dirname, join, resolve } from 'node:path';
import {
  invalidArgument,
  SparkError,
} from './errors.js';
import { readCheckpointPartition, writeCheckpointPartition } from './checkpoint.js';
import {
  callbackRows,
  collectAsync,
  EvaluationContext,
  TaskContext,
  waitWithSignal,
} from './execution.js';
import {
  arrayRows,
  cartesianRows,
  concatenatedRows,
  deferredRows,
  detachedRows,
  drainRows,
  emptyRows,
  filterRows,
  flatMapRows,
  generatedRows,
  isPromiseLike,
  mapRows,
  repeatedRows,
  rowsOf,
  RowStream,
  taskCheckpoint,
  type MaybePromise,
  type PartitionVisitor,
  type RowIterator,
  type SyncOrAsyncIterable,
  zipRows,
} from './rows.js';
import { pipeCommandArguments, pipePartition } from './pipe.js';
import { collectKeySet } from './key-membership.js';
import { keyStructure, SparkKeyMap } from './key-map.js';
import { compareValues } from './ordering.js';
import { orderedCandidates, orderedComparator, orderedPartition } from './ordered-actions.js';
import { numericSummary, StatCounter } from './statistics.js';
import { copiedRows, copyCachedRow, copyLocalAccumulator, copyShuffleValue } from './shuffle-value.js';
import { parseMemoryLimitBytes } from './memory.js';
import { PartitionCache } from './partition-cache.js';
import { StorageLevel } from './storage-level.js';
import { structuralKey } from './structural-key.js';
import { formatTextRow } from './text-lines.js';
import { boundedCount, partialResult, type BoundedDouble, type PartialResult } from './partial-result.js';
import { sliceStart } from './context-config.js';
import type { PipeOptions } from './pipe.js';
import type { SparkContext } from './context.js';
import type { PairRDD } from './pair-rdd.js';
import { INTERNAL_FACTORY_TOKEN, isInternalFactoryToken } from './internal.js';
import {
  createCoordinatorPlanProvider,
  defineRemoteTask,
  extendRemotePlan,
  getRemoteTaskDescriptor,
  isRemoteTask,
  remoteFunctionCapture,
  createUnionPlan,
  selectRemotePartition,
} from './remote.js';
import type {
  RemoteFunctionDescriptor,
  RemoteOperationKind,
  RemotePipeDescriptor,
  RemoteRDDPlan,
  RemoteRDDPlanProvider,
} from './remote.js';
import {
  poissonSample,
  randomBelow,
  replacementCounts,
  samplePositions,
  seededRandom,
  shuffleSample,
  validateSampleFraction,
} from './sampling.js';

export type DependencyKind = 'narrow' | 'shuffle';

/** @internal */
export interface RDDDependency {
  readonly rdd: RDD<unknown>;
  readonly kind: DependencyKind;
}

type PartitionReduction<T> = {
  readonly hasValue: boolean;
  readonly value?: T;
};

// Normally emit one exact count per partition. A nested cartesian may need
// the first contribution separately before it can decide to read the rest.
type PartitionCountPlan = (splitFirst: boolean) => RDD<bigint>;

/** @internal */
export type PartitionCompute<T> = (
  partitionId: number,
  evaluation: EvaluationContext,
) => AsyncIterable<T>;

/** @internal */
export interface RDDOptions<T> {
  readonly context: SparkContext;
  readonly id: number;
  readonly name: string;
  readonly numPartitions: number;
  readonly dependencies: readonly RDDDependency[];
  readonly computePartition: PartitionCompute<T>;
  readonly remotePlan?: RemoteRDDPlan | RemoteRDDPlanProvider;
  readonly knownPartitionSize?: (partitionId: number) => bigint;
  readonly knownRowCount?: bigint;
  readonly partitionCounts?: PartitionCountPlan;
}

export interface SaveAsTextFileOptions<T> {
  readonly signal?: AbortSignal;
  readonly stringify?: (value: T) => string;
}

/**
 * A lazily evaluated, partitioned collection.
 *
 * Transformations create new RDDs. An action such as `collect()` or `count()`
 * runs the lineage needed to produce its result.
 */
export class RDD<T> {
  readonly context: SparkContext;
  readonly id: number;
  readonly numPartitions: number;
  #name: string;
  readonly #dependencies: readonly RDDDependency[];
  readonly #compute: PartitionCompute<T>;
  readonly #remotePlan: RemoteRDDPlan | RemoteRDDPlanProvider | undefined;
  readonly #lineageDepth: number;
  readonly #knownPartitionSize: ((partitionId: number) => bigint) | undefined;
  readonly #knownRowCount: bigint | undefined;
  readonly #countPlan: PartitionCountPlan | undefined;
  readonly #cachedPartitions = new Map<number, {
    readonly result: Promise<readonly T[]>;
    readonly signal: AbortSignal;
    rows?: readonly T[];
  }>();
  #checkpointRequested = false;
  #checkpointDirectory: string | undefined;
  #hasBeenEvaluated = false;
  #shouldCache = false;
  #storageLevel = StorageLevel.NONE;
  #diskCache: PartitionCache<T> | undefined;

  /** @internal */
  static _create<T>(token: symbol, options: RDDOptions<T>): RDD<T> {
    if (!isInternalFactoryToken(token)) {
      throw invalidArgument('RDD instances must be created by SparkContext');
    }
    return new RDD(token, options);
  }

  protected constructor(token: symbol, options: unknown) {
    if (!isInternalFactoryToken(token)) {
      throw invalidArgument('RDD instances must be created by SparkContext');
    }
    const rddOptions = options as RDDOptions<T>;
    this.context = rddOptions.context;
    this.id = rddOptions.id;
    this.#name = rddOptions.name;
    this.numPartitions = rddOptions.numPartitions;
    this.#dependencies = rddOptions.dependencies;
    this.#compute = rddOptions.computePartition;
    this.#remotePlan = rddOptions.remotePlan;
    this.#knownPartitionSize = rddOptions.knownPartitionSize;
    this.#knownRowCount = rddOptions.knownRowCount;
    this.#countPlan = rddOptions.partitionCounts;
    this.#lineageDepth = this.#dependencies.reduce(
      (depth, { rdd }) => Math.max(depth, rdd.#lineageDepth + 1), 0,
    );
    if (!Number.isSafeInteger(this.numPartitions) || this.numPartitions < 0) {
      throw invalidArgument('An RDD must have a non-negative partition count');
    }
  }

  get name(): string {
    return this.#name;
  }

  setName(name: string): this {
    this.#name = name;
    return this;
  }

  checkpoint(): void {
    this.context._assertActive();
    if (this.#checkpointDirectory !== undefined) return;
    if (this.#hasBeenEvaluated) {
      throw invalidArgument('checkpoint() must be called before an RDD is evaluated');
    }
    this.#checkpointRequested = true;
  }

  isCheckpointed(): boolean {
    return this.#checkpointDirectory !== undefined;
  }

  getCheckpointFile(): string | null {
    return this.#checkpointDirectory ?? null;
  }

  map<U>(mapper: (value: T) => MaybePromise<U>): RDD<U> {
    const parent = this;
    return this.derive('MapPartitionsRDD', this.numPartitions, [this],
      (partitionId, evaluation) =>
        new RowStream(mapRows(parent._rows(partitionId, evaluation), mapper)),
      undefined,
      this.withRemoteOperation('map', mapper),
      this.#knownRowCount,
    );
  }

  /** Maps partitions on a bounded pool of local worker threads. */
  mapInWorkers<U>(
    mapper: (value: T) => MaybePromise<U>,
    captures: Readonly<Record<string, unknown>> = {},
  ): RDD<U> {
    if (this.context.isRemote) return this.map(this.context.task(mapper, captures));
    defineRemoteTask(mapper, copyShuffleValue(captures));
    const descriptor = getRemoteTaskDescriptor(mapper)!;
    const parent = this;
    const context = this.context;
    return this.derive('ThreadMapPartitionsRDD', this.numPartitions, [this],
      async function* (partitionId, evaluation) {
        let batch: T[] = [];
        for await (const value of parent.computePartition(partitionId, evaluation)) {
          evaluation.signal.throwIfAborted();
          batch.push(value);
          if (batch.length >= 1024) {
            yield* await context._mapInLocalThreads<T, U>(descriptor, batch, evaluation.signal);
            batch = [];
          }
        }
        if (batch.length > 0) {
          yield* await context._mapInLocalThreads<T, U>(descriptor, batch, evaluation.signal);
        }
      }, undefined, undefined, this.#knownRowCount);
  }

  flatMap<U>(
    mapper: (value: T) => MaybePromise<SyncOrAsyncIterable<U>>,
  ): RDD<U> {
    const parent = this;
    return this.derive('MapPartitionsRDD', this.numPartitions, [this],
      (partitionId, evaluation) => new RowStream(
        flatMapRows(parent._rows(partitionId, evaluation), mapper, evaluation.signal),
      ),
      undefined,
      this.withRemoteOperation('flatMap', mapper),
    );
  }

  filter<S extends T>(predicate: (value: T) => value is S): RDD<S>;
  filter(predicate: (value: T) => MaybePromise<boolean>): RDD<T>;
  filter(predicate: (value: T) => MaybePromise<boolean>): RDD<T> {
    const parent = this;
    return this.derive('MapPartitionsRDD', this.numPartitions, [this],
      (partitionId, evaluation) =>
        new RowStream(filterRows(parent._rows(partitionId, evaluation), predicate, evaluation.signal)),
      undefined,
      this.withRemoteOperation('filter', predicate),
    );
  }

  mapPartitions<U>(
    mapper: (values: AsyncIterable<T>) =>
      MaybePromise<SyncOrAsyncIterable<U>>,
  ): RDD<U> {
    const parent = this;
    return this.derive('MapPartitionsRDD', this.numPartitions, [this],
      (partitionId, evaluation) => new RowStream(callbackRows(
        [parent._rows(partitionId, evaluation)],
        (values: AsyncIterable<T>) => mapper(values),
        evaluation.signal,
      )),
      undefined,
      this.withRemoteOperation('mapPartitions', mapper),
    );
  }

  mapPartitionsWithIndex<U>(
    mapper: (
      partitionId: number,
      values: AsyncIterable<T>,
    ) => MaybePromise<SyncOrAsyncIterable<U>>,
  ): RDD<U> {
    const parent = this;
    return this.derive('MapPartitionsRDD', this.numPartitions, [this],
      (partitionId, evaluation) => new RowStream(callbackRows(
        [parent._rows(partitionId, evaluation)],
        (values: AsyncIterable<T>) => mapper(partitionId, values),
        evaluation.signal,
      )),
      undefined,
      this.withRemoteOperation('mapPartitionsWithIndex', mapper),
    );
  }

  pipe(
    command: string | readonly string[],
    options: PipeOptions<T> = {},
  ): RDD<string> {
    const argumentsList = pipeCommandArguments(command);
    const parent = this;
    const remotePrintPipeContext = this.context.isRemote &&
      options.printPipeContext !== undefined
      ? getRemoteTaskDescriptor(options.printPipeContext)
      : undefined;
    const remotePrintRDDElement = this.context.isRemote &&
      options.printRDDElement !== undefined
      ? getRemoteTaskDescriptor(options.printRDDElement)
      : undefined;
    if (this.context.isRemote && options.printPipeContext !== undefined &&
      remotePrintPipeContext === undefined) {
      throw invalidArgument(
        'Wrap remote pipe callbacks with SparkContext.task() and provide explicit captures',
      );
    }
    if (this.context.isRemote && options.printRDDElement !== undefined &&
      remotePrintRDDElement === undefined) {
      throw invalidArgument(
        'Wrap remote pipe callbacks with SparkContext.task() and provide explicit captures',
      );
    }
    const remotePipe: RemotePipeDescriptor = {
      command: argumentsList,
      ...(options.env === undefined ? {} : { env: options.env }),
      ...(options.separateWorkingDir === undefined
        ? {}
        : { separateWorkingDir: options.separateWorkingDir }),
      ...(options.bufferSize === undefined ? {} : { bufferSize: options.bufferSize }),
      ...(options.encoding === undefined ? {} : { encoding: options.encoding }),
      ...(remotePrintPipeContext === undefined
        ? {}
        : { printPipeContext: remotePrintPipeContext }),
      ...(remotePrintRDDElement === undefined
        ? {}
        : { printRDDElement: remotePrintRDDElement }),
    };
    const remotePlan: RemoteRDDPlanProvider | undefined = this.context.isRemote
      ? async (partitionId, evaluation) => {
          const plan = await parent._remotePlanFor(partitionId, evaluation);
          if (plan === undefined) {
            throw new SparkError('UNSUPPORTED_OPERATION', 'Remote pipe input has no worker plan');
          }
          return {
            ...plan,
            operations: [...plan.operations, { kind: 'pipe', pipe: remotePipe }],
          };
        }
      : undefined;
    return this.derive(
      'PipedRDD',
      this.numPartitions,
      [this],
      (partitionId, evaluation) => pipePartition(
        parent.computePartition(partitionId, evaluation),
        argumentsList,
        options,
        evaluation.signal,
      ),
      undefined,
      remotePlan,
    );
  }

  mapToPair<K, V>(
    mapper: (value: T) => MaybePromise<readonly [K, V]>,
  ): PairRDD<K, V> {
    return this.context._mapToPair(
      INTERNAL_FACTORY_TOKEN,
      this,
      mapper,
      this.withRemoteOperation('mapToPair', mapper),
    );
  }

  keyBy<K>(keyOf: (value: T) => MaybePromise<K>): PairRDD<K, T> {
    return this.context._mapToPair(
      INTERNAL_FACTORY_TOKEN,
      this,
      (value) => {
        const key = keyOf(value);
        return isPromiseLike(key)
          ? Promise.resolve(key).then((resolved) => [resolved, value] as const)
          : [key, value] as const;
      },
      this.withRemoteOperation('keyBy', keyOf),
    );
  }

  distinct(numPartitions = Math.max(1, this.numPartitions)): RDD<T> {
    const keyValue = this.context.task((value: T) => [value, true] as const);
    const keepOne = this.context.isRemote
      ? this.context.task((): true => true)
      : (): true => true;
    return this.mapToPair(keyValue)
      .reduceByKey(keepOne, numPartitions)
      .keys();
  }

  coalesce(numPartitions: number): RDD<T> {
    if (!Number.isSafeInteger(numPartitions) || numPartitions < 1) {
      throw invalidArgument('coalesce() requires a positive safe integer');
    }
    const parent = this;
    const targetPartitions = Math.min(numPartitions, this.numPartitions);
    const parentPartitions = (partitionId: number): number[] => {
      const count = BigInt(parent.numPartitions);
      const start = Number(sliceStart(count, partitionId, targetPartitions));
      const end = Number(sliceStart(count, partitionId + 1, targetPartitions));
      return Array.from({ length: end - start }, (_, index) => start + index);
    };
    const remotePlan: RemoteRDDPlanProvider | undefined = this.context.isRemote
      ? async (partitionId, evaluation) => {
          const parentPartitionIds = parentPartitions(partitionId);
          const parents = await Promise.all(parentPartitionIds.map(async (parentPartitionId) => {
            const plan = await parent._remotePlanFor(parentPartitionId, evaluation);
            if (plan === undefined) {
              throw new SparkError(
                'UNSUPPORTED_OPERATION',
                'Remote coalesce input has no worker plan',
              );
            }
            return selectRemotePartition(plan, parentPartitionId);
          }));
          return {
            source: {
              kind: 'coalesce',
              parents,
              parentPartitionIds,
              outputPartitionId: partitionId,
            },
            operations: [],
          };
        }
      : undefined;
    return this.derive(
      'CoalescedRDD',
      targetPartitions,
      [this],
      (partitionId, evaluation) => {
        const selected = parentPartitions(partitionId);
        return new RowStream(concatenatedRows(selected.length, (index) =>
          parent._rows(selected[index]!, evaluation)));
      },
      undefined,
      remotePlan,
      this.#knownRowCount,
    );
  }

  repartition(numPartitions: number): RDD<T> {
    if (!Number.isSafeInteger(numPartitions) || numPartitions < 1) {
      throw invalidArgument('repartition() requires a positive safe integer');
    }
    const parent = this;
    const shuffleKey = Symbol('repartition');
    const remotePlan = this.context.isRemote
      ? this.context._remoteShufflePlanProvider(
        this as RDD<unknown>,
        numPartitions,
        undefined,
        'roundRobin',
      )
      : undefined;
    return this.derive(
      'ShuffledRDD',
      numPartitions,
      [this],
      (partitionId, evaluation) => new RowStream(deferredRows(async () => {
        const buckets = await evaluation.getOrCreate(shuffleKey, async () => {
          const output = Array.from({ length: numPartitions }, () => [] as T[]);
          let nextPartition = 0;
          const input = await evaluation.collectPartitions(parent);
          for (const partition of input) {
            await drainRows(new RowStream(arrayRows(partition)), evaluation.signal, (value) => {
              output[nextPartition]!.push(value);
              nextPartition += 1;
              if (nextPartition === numPartitions) nextPartition = 0;
            });
          }
          return output;
        });
        return copiedRows(buckets[partitionId] ?? [], evaluation.signal);
      })),
      ['shuffle'],
      remotePlan,
      this.#knownRowCount,
    );
  }

  sortBy<K>(
    keyOf: (value: T) => MaybePromise<K>,
    ascending = true,
    numPartitions = Math.max(1, this.numPartitions),
    compare: (left: K, right: K) => number = compareValues,
  ): RDD<T> {
    if (!Number.isSafeInteger(numPartitions) || numPartitions < 1) {
      throw invalidArgument('sortBy() requires a positive safe integer');
    }
    const keyed = this.keyBy(keyOf);
    const sorted = compare === compareValues
      ? keyed.sortByKey(ascending, numPartitions)
      : keyed.sortByKey(ascending, numPartitions, compare);
    return sorted.values();
  }

  groupBy<K>(
    keyOf: (value: T) => MaybePromise<K>,
    numPartitions = Math.max(1, this.numPartitions),
  ): PairRDD<K, readonly T[]> {
    return this.keyBy(keyOf).groupByKey(numPartitions);
  }

  union(other: RDD<T>): RDD<T> {
    this.#assertSameContext(other);
    const left = this;
    const right = other;
    const leftPartitions = this.numPartitions;
    const remotePlan: RemoteRDDPlanProvider | undefined = this.context.isRemote
      ? async (partitionId, evaluation) => {
          const parent = partitionId < leftPartitions ? left : right;
          const parentPartitionId = partitionId < leftPartitions
            ? partitionId
            : partitionId - leftPartitions;
          const plan = await parent._remotePlanFor(parentPartitionId, evaluation);
          if (plan === undefined) {
            throw new SparkError(
              'UNSUPPORTED_OPERATION',
              'Remote union input has no worker plan',
            );
          }
          return createUnionPlan(plan, parentPartitionId, partitionId);
        }
      : undefined;
    return this.derive(
      'UnionRDD',
      leftPartitions + other.numPartitions,
      [this, other],
      (partitionId, evaluation) => partitionId < leftPartitions
        ? left.computePartition(partitionId, evaluation)
        : right.computePartition(partitionId - leftPartitions, evaluation),
      undefined,
      remotePlan,
      this.#knownRowCount === undefined || other.#knownRowCount === undefined
        ? undefined : this.#knownRowCount + other.#knownRowCount,
    );
  }

  zip<U>(other: RDD<U>): RDD<readonly [T, U]> {
    this.#assertSameContext(other);
    if (this.numPartitions !== other.numPartitions) {
      throw invalidArgument('zip() requires RDDs with the same partition count');
    }
    const left = this;
    const right = other;
    const remotePlan = createRemotePairInputPlanProvider(left, right, 'zip');
    return this.derive(
      'ZippedPartitionsRDD',
      this.numPartitions,
      [this, other],
      (partitionId, evaluation) => new RowStream(deferredRows(() => zipRows(
        left._rows(partitionId, evaluation),
        right._rows(partitionId, evaluation),
        evaluation.signal,
        partitionId,
      ))),
      undefined,
      remotePlan,
    );
  }

  cartesian<U>(other: RDD<U>): RDD<readonly [T, U]> {
    this.#assertSameContext(other);
    const numPartitions = this.numPartitions * other.numPartitions;
    if (!Number.isSafeInteger(numPartitions)) {
      throw invalidArgument('cartesian() would create too many partitions');
    }
    const left = this;
    const right = other;
    const rightPartitionKeys = Array.from(
      { length: other.numPartitions },
      () => Symbol('cartesian-right-partition'),
    );
    const remotePlan = this.context.isRemote
      ? async (partitionId: number, evaluation: EvaluationContext) => {
          const leftPartitionId = Math.floor(partitionId / right.numPartitions);
          const rightPartitionId = partitionId % right.numPartitions;
          const [leftPlan, rightPlan] = await Promise.all([
            left._remotePlanFor(leftPartitionId, evaluation),
            right._remotePlanFor(rightPartitionId, evaluation),
          ]);
          if (leftPlan === undefined || rightPlan === undefined) {
            throw new SparkError(
              'UNSUPPORTED_OPERATION',
              'Remote cartesian inputs have no worker plan',
            );
          }
          return {
            source: {
              kind: 'cartesian' as const,
              left: selectRemotePartition(leftPlan, leftPartitionId),
              right: selectRemotePartition(rightPlan, rightPartitionId),
              leftPartitionId,
              rightPartitionId,
              outputPartitionId: partitionId,
            },
            operations: [],
          };
        }
      : undefined;
    return this.derive(
      'CartesianRDD',
      numPartitions,
      [this, other],
      (partitionId, evaluation) => new RowStream(deferredRows(async () => {
        const leftPartition = Math.floor(partitionId / right.numPartitions);
        const rightPartition = partitionId % right.numPartitions;
        // Full reads share one in-flight scan. For take(), pull only the rows
        // needed and share the right partition once a group finishes.
        const shared: { rows?: readonly U[] } = left.numPartitions === 1 ? {} :
          await evaluation.getOrCreate(rightPartitionKeys[rightPartition], async () =>
            evaluation.hasRecordLimit ? {} : {
              rows: await collectAsync(right.computePartition(rightPartition, evaluation), evaluation.signal),
            });
        const rightRows = shared.rows;
        if (!rightRows) {
          return cartesianRows(left._rows(leftPartition, evaluation),
            deferredRows(() => right._rows(rightPartition, evaluation)), evaluation.signal,
            rows => { shared.rows = rows; });
        }
        if (rightRows.length === 0) { return emptyRows(); }
        return flatMapRows(
          left._rows(leftPartition, evaluation),
          (leftValue) => new RowStream(generatedRows(
            rightRows.length,
            evaluation.signal,
            (index) => [leftValue, rightRows[index]!] as const,
          )),
          evaluation.signal,
        );
      })),
      undefined,
      remotePlan,
      left.#knownRowCount === undefined || right.#knownRowCount === undefined
        ? undefined : left.#knownRowCount * right.#knownRowCount,
      splitFirst => left.#cartesianCounts(right, splitFirst),
    );
  }

  #cartesianCounts<U>(other: RDD<U>, splitFirst: boolean): RDD<bigint> {
    // Keep the original partition grid. Filtering zero weights lets an empty
    // partition stop the other input just as it does when producing pairs.
    const nonempty = this.context.task((count: bigint) => count > 0n);
    const streamLeft = this.numPartitions === 1 || this.context.isRemote;
    const left = this.#partitionCounts(undefined, streamLeft).filter(nonempty);
    const right = other.#partitionCounts(undefined, splitFirst).filter(nonempty);
    return left.cartesian(right).mapPartitions(this.context.task(async function* (
      sizes: AsyncIterable<readonly [bigint, bigint]>,
    ) {
      let first = splitFirst;
      let count = 0n;
      for await (const [a, b] of sizes) {
        if (first) {
          first = false;
          yield a * b;
        } else {
          count += a * b;
        }
      }
      yield count;
    }, { splitFirst }));
  }

  zipPartitions<U, V>(
    other: RDD<U>,
    mapper: (
      left: AsyncIterable<T>,
      right: AsyncIterable<U>,
    ) => MaybePromise<SyncOrAsyncIterable<V>>,
  ): RDD<V> {
    this.#assertSameContext(other);
    if (this.numPartitions !== other.numPartitions) {
      throw invalidArgument(
        'zipPartitions() requires RDDs with the same partition count',
      );
    }
    const left = this;
    const right = other;
    const mapperDescriptor = this.context.isRemote
      ? getRemoteTaskDescriptor(mapper)
      : undefined;
    if (this.context.isRemote && mapperDescriptor === undefined) {
      throw invalidArgument(
        'Wrap remote task callbacks with SparkContext.task() and provide explicit captures',
      );
    }
    const remotePlan = createRemotePairInputPlanProvider(
      left,
      right,
      'zipPartitions',
      mapperDescriptor,
    );
    return this.derive(
      'ZippedPartitionsRDD',
      this.numPartitions,
      [this, other],
      (partitionId, evaluation) => new RowStream(callbackRows(
        [left._rows(partitionId, evaluation), right._rows(partitionId, evaluation)],
        (leftValues: AsyncIterable<T>, rightValues: AsyncIterable<U>) =>
          mapper(leftValues, rightValues),
        evaluation.signal,
      )),
      undefined,
      remotePlan,
    );
  }

  zipWithIndex(): RDD<readonly [T, bigint]> {
    const parent = this;
    const offsetsKey = Symbol('zipWithIndex-offsets');
    const startIndex = async (partitionId: number, evaluation: EvaluationContext): Promise<bigint> => {
      if (partitionId === 0) return 0n;
      const offsets = await evaluation.getOrCreate(offsetsKey, async () => {
        // The final partition's size never contributes to an index.
        const ids = Array.from({ length: parent.numPartitions - 1 }, (_, id) => id);
        const knownSize = parent.#knownPartitionSize;
        const counts = knownSize !== undefined && !parent.isCheckpointed()
          ? ids.map(knownSize)
          : parent.context.isRemote || parent.#canUseCountPlan()
            ? await evaluation.runPartitions(parent.#partitionCounts(),
              (_id, values) => readPartitionCount(values), ids)
            : await evaluation.runPartitions(parent,
              (_id, values) => countRows(values, evaluation.signal), ids);
        const starts = [0n];
        for (const count of counts) starts.push(starts.at(-1)! + count);
        return starts;
      });
      return offsets[partitionId]!;
    };
    const remotePlan: RemoteRDDPlanProvider | undefined = !this.context.isRemote
      ? undefined
      : async (partitionId, evaluation) => {
          const start = await startIndex(partitionId, evaluation);
          const plan = await parent._remotePlanFor(partitionId, evaluation);
          if (plan === undefined) {
            throw new SparkError(
              'UNSUPPORTED_OPERATION',
              'Remote zipWithIndex input has no worker plan',
            );
          }
          return {
            ...plan,
            operations: [
              ...plan.operations,
              { kind: 'zipWithIndex', start },
            ],
          };
        };
    return this.derive(
      'ZippedWithIndexRDD',
      this.numPartitions,
      [this],
      (partitionId, evaluation) => new RowStream(deferredRows(async () => {
        let index = await startIndex(partitionId, evaluation);
        return mapRows(parent._rows(partitionId, evaluation), (value) => [value, index++] as const);
      })),
      undefined,
      remotePlan,
      this.#knownRowCount,
    );
  }

  zipWithUniqueId(): RDD<readonly [T, bigint]> {
    const parent = this;
    const remotePlan: RemoteRDDPlanProvider | undefined = this.context.isRemote
      ? async (partitionId, evaluation) => {
          const plan = await parent._remotePlanFor(partitionId, evaluation);
          if (plan === undefined) {
            throw new SparkError(
              'UNSUPPORTED_OPERATION',
              'Remote zipWithUniqueId input has no worker plan',
            );
          }
          return {
            ...plan,
            operations: [
              ...plan.operations,
              { kind: 'zipWithUniqueId', numPartitions: parent.numPartitions },
            ],
          };
        }
      : undefined;
    return this.derive(
      'ZippedWithUniqueIdRDD',
      this.numPartitions,
      [this],
      (partitionId, evaluation) => {
        const stride = BigInt(parent.numPartitions);
        let uniqueId = BigInt(partitionId) - stride;
        return new RowStream(mapRows(parent._rows(partitionId, evaluation), (value) => {
          uniqueId += stride;
          return [value, uniqueId] as const;
        }));
      },
      undefined,
      remotePlan,
      this.#knownRowCount,
    );
  }

  subtract(other: RDD<T>, numPartitions = Math.max(1, this.numPartitions)): RDD<T> {
    this.#assertSameContext(other);
    validatePartitionCount(numPartitions);
    // Shuffle each left row once, even when the row is a wide string.
    const asKey = this.context.task((value: T) => [value, true] as const);
    return this.mapToPair(asKey)._subtractKeys(other.distinct(numPartitions)).keys();
  }

  intersection(other: RDD<T>, numPartitions = Math.max(1, this.numPartitions)): RDD<T> {
    this.#assertSameContext(other);
    validatePartitionCount(numPartitions);
    // Combine duplicates before shuffling. Separate map stages preserve each
    // parent's task partition IDs even when the two inputs have different sizes.
    const left = this.distinct(numPartitions);
    const right = other.distinct(numPartitions);
    return this.derive(
      'IntersectionRDD',
      numPartitions,
      [left, right],
      (partitionId, evaluation) => new RowStream(deferredRows(async () => {
        const { signal } = evaluation;
        const keys = await collectKeySet(right.computePartition(partitionId, evaluation), signal);
        return filterRows(left._rows(partitionId, evaluation), key => keys.has(key), signal);
      })),
      undefined,
      createRemotePairInputPlanProvider(left, right, 'intersection'),
    );
  }

  sample(
    withReplacement: boolean,
    fraction: number,
    seed = Date.now(),
  ): RDD<T> {
    validateSampleFraction(withReplacement, fraction);
    if (!Number.isSafeInteger(seed)) {
      throw invalidArgument('sample() seed must be a finite safe integer');
    }
    const parent = this;
    const remotePlan: RemoteRDDPlanProvider | undefined = this.context.isRemote
      ? async (partitionId, evaluation) => {
          const plan = await parent._remotePlanFor(partitionId, evaluation);
          if (plan === undefined) {
            throw new SparkError(
              'UNSUPPORTED_OPERATION',
              'Remote sample input has no worker plan',
            );
          }
          return {
            ...plan,
            operations: [
              ...plan.operations,
              { kind: 'sample', withReplacement, fraction, seed },
            ],
          };
        }
      : undefined;
    return this.derive(
      'MapPartitionsRDD',
      this.numPartitions,
      [this],
      (partitionId, evaluation) => {
        const random = seededRandom(seed, partitionId);
        const rows = parent._rows(partitionId, evaluation);
        return new RowStream(withReplacement
          ? flatMapRows(rows, (value) => repeatedRows(value, poissonSample(fraction, random)),
            evaluation.signal)
          : filterRows(rows, () => random() < fraction, evaluation.signal));
      },
      undefined,
      remotePlan,
    );
  }

  async takeSample(
    withReplacement: boolean,
    count: number,
    seed = Date.now(),
    options: { readonly signal?: AbortSignal } = {},
  ): Promise<T[]> {
    if (!Number.isSafeInteger(count) || count < 0) {
      throw invalidArgument('takeSample() requires a non-negative safe integer');
    }
    if (!Number.isSafeInteger(seed)) {
      throw invalidArgument('takeSample() seed must be a finite safe integer');
    }
    if (count === 0) {
      this.context._assertActive();
      options.signal?.throwIfAborted();
      return [];
    }

    const signal = this.context._outputSignal(options.signal);
    const range = this.#rangeSource();
    if (range) {
      const total = await this.count(options);
      const positions = await samplePositions(total, withReplacement, count, seed, signal);
      return positions.map(position => {
        const value = range.start + position * range.step;
        return (range.outputBigInt ? value : Number(value)) as T;
      });
    }
    if (this.context.isRemote) {
      const counts = await this.#collectPartitionCounts(options);
      const total = counts.reduce((sum, size) => sum + size, 0n);
      const positions = await samplePositions(total, withReplacement, count, seed, signal);
      return this.#takeSampleRemote(counts, positions, options);
    }

    const random = seededRandom(seed, 0);
    if (withReplacement) {
      const total = await this.count(options);
      if (total === 0n) return [];
      const selectedPositions = await replacementCounts(total, count, random, signal);
      const samples: T[] = [];
      let position = 0n;
      await drainRows(this.toLocalIterator(options), signal, (value) => {
        const copies = selectedPositions.get(position) ?? 0;
        for (let copy = 0; copy < copies; copy += 1) samples.push(value);
        position += 1n;
      });
      return shuffleSample(samples, random, signal);
    }

    const reservoir: T[] = [];
    let seen = 0n;
    await drainRows(this.toLocalIterator(options), signal, (value) => {
      seen += 1n;
      if (reservoir.length < count) {
        reservoir.push(value);
      } else {
        const target = randomBelow(random, seen);
        if (target < BigInt(count)) reservoir[Number(target)] = value;
      }
    });
    return shuffleSample(reservoir, random, signal);
  }

  async #takeSampleRemote(
    counts: readonly bigint[],
    positions: readonly bigint[],
    options: { readonly signal?: AbortSignal },
  ): Promise<T[]> {
    const selectionsByPartition = createTakeSampleSelections(counts, positions);
    const selectPartition = this.context.task(async function* (
      partitionId: number,
      values: AsyncIterable<T>,
    ) {
      const selections = selectionsByPartition[partitionId] ?? [];
      let selectionIndex = 0;
      let localIndex = 0n;
      for await (const value of values) {
        while (selectionIndex < selections.length &&
          selections[selectionIndex]![0] === localIndex) {
          yield [selections[selectionIndex]![1], value] as const;
          selectionIndex += 1;
        }
        localIndex += 1n;
      }
    }, { selectionsByPartition });
    const selected = await this.mapPartitionsWithIndex(selectPartition).collect(options);
    selected.sort((left, right) => left[0] - right[0]);
    return selected.map(([, value]) => value);
  }

  randomSplit(weights: readonly number[], seed = Date.now()): readonly RDD<T>[] {
    if (weights.length === 0 || weights.some((weight) =>
      !Number.isFinite(weight) || weight < 0) || weights.every((weight) => weight === 0)) {
      throw invalidArgument('randomSplit() requires non-negative weights with a positive sum');
    }
    if (!Number.isSafeInteger(seed)) {
      throw invalidArgument('randomSplit() seed must be a finite safe integer');
    }
    const maximum = weights.reduce((largest, weight) => Math.max(largest, weight), 0);
    const normalizedWeights = weights.map((weight) => weight / maximum);
    const total = normalizedWeights.reduce((sum, weight) => sum + weight, 0);
    const boundaries: number[] = [];
    let cumulative = 0;
    for (const weight of normalizedWeights) {
      cumulative += weight / total;
      boundaries.push(cumulative);
    }
    boundaries[boundaries.length - 1] = 1;
    return weights.map((_, splitIndex) => {
      const lower = splitIndex === 0 ? 0 : boundaries[splitIndex - 1]!;
      const upper = boundaries[splitIndex]!;
      const parent = this;
      const remotePlan: RemoteRDDPlanProvider | undefined = this.context.isRemote
        ? async (partitionId, evaluation) => {
            const plan = await parent._remotePlanFor(partitionId, evaluation);
            if (plan === undefined) {
              throw new SparkError(
                'UNSUPPORTED_OPERATION',
                'Remote randomSplit input has no worker plan',
              );
            }
            return {
              ...plan,
              operations: [
                ...plan.operations,
                {
                  kind: 'randomSplit',
                  seed,
                  lowerBound: lower,
                  upperBound: upper,
                },
              ],
            };
          }
        : undefined;
      return this.derive(
        'MapPartitionsRDD',
        this.numPartitions,
        [this],
        (partitionId, evaluation) => {
          const random = seededRandom(seed, partitionId);
          return new RowStream(filterRows(parent._rows(partitionId, evaluation), () => {
            const selected = random();
            return selected >= lower && selected < upper;
          }, evaluation.signal));
        },
        undefined,
        remotePlan,
      );
    });
  }

  glom(): RDD<readonly T[]> {
    const parent = this;
    const remotePlan = this.withRemoteOperation('glom');
    return this.derive('MapPartitionsRDD', this.numPartitions, [this],
      (partitionId, evaluation) => new RowStream(deferredRows(async () => arrayRows([
        await collectAsync(parent.computePartition(partitionId, evaluation), evaluation.signal),
      ]))),
      undefined,
      remotePlan,
    );
  }

  cache(): this {
    return this.persist();
  }

  /** Persists partitions at the selected storage level. */
  persist(level: StorageLevel = StorageLevel.MEMORY_ONLY): this {
    this.context._assertActive();
    if (!StorageLevel._isSupported(level)) throw invalidArgument('Unsupported storage level');
    if (this.#storageLevel === level) return this;
    if (this.#storageLevel !== StorageLevel.NONE) {
      throw invalidArgument('Call unpersist() before changing the storage level');
    }
    if (level === StorageLevel.NONE) return this;
    if (level.useDisk) {
      const memoryLimit = level.useMemory
        ? parseMemoryLimitBytes(this.context.conf.get('spark.storage.memoryLimit')) ?? 64 * 1024 ** 2
        : 0;
      const cache = new PartitionCache<T>(this.context.conf.get('spark.local.dir'), memoryLimit);
      this.context._registerPartitionCache(cache);
      this.#diskCache = cache;
    }
    this.#storageLevel = level;
    this.#shouldCache = true;
    return this;
  }

  getStorageLevel(): StorageLevel {
    return this.#storageLevel;
  }

  unpersist(): this {
    this.#shouldCache = false;
    this.#storageLevel = StorageLevel.NONE;
    this.#cachedPartitions.clear();
    if (this.#diskCache !== undefined) {
      this.context._releasePartitionCache(this.#diskCache);
      this.#diskCache = undefined;
    }
    return this;
  }

  async collect(options: { readonly signal?: AbortSignal } = {}): Promise<T[]> {
    const partitions = await this.context.runJob(
      this,
      async (_task, values) => collectAsync(values, options.signal),
      undefined,
      options,
    );
    return this._separateFromCache(partitions.flat());
  }

  async collectPartitions(
    options: { readonly signal?: AbortSignal } = {},
  ): Promise<T[][]> {
    const partitions = await this.context.runJob(
      this,
      (_task, values) => collectAsync(values, options.signal),
      undefined,
      options,
    );
    return partitions.map((rows) => this._separateFromCache(rows));
  }

  /**
   * Copies the rows of an action if a cache holds the same objects.
   * @internal
   */
  _separateFromCache<U>(rows: U[]): U[] {
    return this.#readsCache() ? rows.map((row) => copyCachedRow(row)) : rows;
  }

  #readsCache(): boolean {
    const visited = new Set<RDD<unknown>>();
    const pending: RDD<unknown>[] = [this];
    while (pending.length > 0) {
      const rdd = pending.pop()!;
      if (visited.has(rdd)) continue;
      visited.add(rdd);
      if (rdd.#shouldCache) return true;
      // Rows that pass through a shuffle are copies already.
      for (const { kind, rdd: parent } of rdd.dependencies) {
        if (kind === 'narrow') pending.push(parent);
      }
    }
    return false;
  }

  toLocalIterator(
    options: { readonly signal?: AbortSignal } = {},
  ): AsyncIterable<T> {
    const rows = this.context.iteratePartitions(this, options);
    return this.#readsCache() ? new RowStream(mapRows(rowsOf(rows), copyCachedRow<T>)) : rows;
  }

  async count(options: { readonly signal?: AbortSignal } = {}): Promise<bigint> {
    if (this.context.isRemote || this.#canUseCountPlan()) {
      const counts = await this.#collectPartitionCounts(options);
      return counts.reduce((total, count) => total + count, 0n);
    }
    const knownSize = this.#knownPartitionSize;
    const counts = await this.context.runJob(
      this,
      async (task, values) => {
        if (knownSize !== undefined && !this.#shouldCache && this.#checkpointDirectory === undefined) {
          task.signal.throwIfAborted();
          this.#hasBeenEvaluated = true;
          return knownSize(task.partitionId);
        }
        return countRows(values, task.signal);
      },
      undefined,
      options,
    );
    return counts.reduce((total, count) => total + count, 0n);
  }

  /** @internal Run the same summary on local rows and on the worker that owns a partition. */
  protected _summarizePartitions<U>(
    summarize: (visit: PartitionVisitor<T>) => Promise<U>,
    captures: Readonly<Record<string, unknown>> = {},
  ): RDD<U> {
    const descriptor = this.context.isRemote
      ? getRemoteTaskDescriptor(this.context.task(summarize, captures))
      : undefined;
    return this.mapPartitions(this.context.task(async (values: AsyncIterable<T>) => {
      const task = TaskContext.get();
      const result = await summarize(async (add) => {
        if (task._drainRows) return task._drainRows(values, add);
        // Older workers only expose the async iterator.
        for await (const value of values) add(value);
      });
      return [result];
    }, descriptor ? { summarize: remoteFunctionCapture(descriptor) } : {}));
  }

  #untransformedRange() {
    const plan = this.#remotePlan;
    return plan && typeof plan !== 'function' && plan.source.kind === 'range' &&
      plan.operations.length === 0 && this.#dependencies.length === 0
      ? plan.source : undefined;
  }

  /** Only skip reading the source when persistence has no work to do. */
  #rangeSource() {
    return this.#shouldCache || this.#checkpointRequested || this.isCheckpointed()
      ? undefined : this.#untransformedRange();
  }

  #canUseCountPlan(): boolean {
    return !!this.#countPlan && !this.#shouldCache && !this.#checkpointRequested && !this.isCheckpointed();
  }

  #partitionCounts(signal?: AbortSignal, splitFirst = false): RDD<bigint> {
    if (this.#canUseCountPlan()) {
      signal?.throwIfAborted();
      // The summary reads the parent directly, bypassing this.computePartition().
      this.#hasBeenEvaluated = true;
      return this.#countPlan!(splitFirst);
    }
    const range = this.#rangeSource();
    if (range) {
      const { length, numPartitions } = range;
      // Use the same bigint boundaries as rangeRows, including for very wide ranges.
      return this.mapPartitionsWithIndex(this.context.task((id: number) => {
        const start = length * BigInt(id) / BigInt(numPartitions);
        return [length * BigInt(id + 1) / BigInt(numPartitions) - start];
      }, { length, numPartitions }));
    }
    if (splitFirst) { return this.mapPartitions(this.context.task(streamPartitionCounts)); }
    return this._summarizePartitions(async (visit) => {
      let count = 0n;
      await visit(() => { count += 1n; });
      return count;
    });
  }

  #collectPartitionCounts(options: { readonly signal?: AbortSignal }): Promise<bigint[]> {
    return this.context.runJob(this.#partitionCounts(options.signal),
      (_task, rows) => readPartitionCount(rows), undefined, options);
  }

  #collectSummaries(options: { readonly signal?: AbortSignal }): Promise<T[]> {
    return this.context.runJob(this, (_task, rows) => readSummary(rows), undefined, options);
  }

  /** Returns an estimate after the timeout and an exact result when the job finishes. */
  countApprox(
    timeoutMs: number,
    confidence = 0.95,
    options: { readonly signal?: AbortSignal } = {},
  ): Promise<PartialResult<BoundedDouble>> {
    let completed = 0;
    let observed = 0n;
    return partialResult(timeoutMs, confidence, () => this.context._runJobWithResults(
      this.#partitionCounts(options.signal),
      (_task, values) => readPartitionCount(values),
      (_partitionId, count) => {
        completed++;
        observed += count;
      },
      options,
    ), () => boundedCount(observed, completed, this.numPartitions, confidence));
  }

  /** Estimates counts for observed values and provides the final exact counts. */
  countByValueApprox(
    timeoutMs: number,
    confidence = 0.95,
    options: { readonly signal?: AbortSignal } = {},
  ): Promise<PartialResult<ReadonlyMap<T, BoundedDouble>>> {
    const counts = new SparkKeyMap<T, bigint>();
    let completed = 0;
    const keyDescriptor = this.context.isRemote
      ? getRemoteTaskDescriptor(this.context.task(structuralKey))
      : undefined;
    const summaries = this._summarizePartitions(async (visit) => {
      const identities = new Map<unknown, [T, bigint]>();
      const structures = new Map<unknown, [T, bigint]>();
      const entries: [T, bigint][] = [];
      await visit((value) => {
        const structure = value !== null && typeof value === 'object' ? structuralKey(value) : undefined;
        const groups = structure === undefined ? identities : structures;
        const key = structure ?? value;
        const entry = groups.get(key);
        if (entry === undefined) {
          const first: [T, bigint] = [value, 1n];
          groups.set(key, first);
          entries.push(first);
        } else entry[1] += 1n;
      });
      return entries;
    }, keyDescriptor === undefined ? {} : { structuralKey: remoteFunctionCapture(keyDescriptor) });
    return partialResult(timeoutMs, confidence, () => this.context._runJobWithResults(
      summaries,
      (_task, values) => readSummary(values),
      (_partitionId, groups) => {
        if (!Array.isArray(groups)) throw new SparkError('TASK_FAILED', 'Invalid partition counts');
        completed += 1;
        for (const pair of groups) {
          if (!Array.isArray(pair) || pair.length !== 2 || typeof pair[1] !== 'bigint' || pair[1] <= 0n) {
            throw new SparkError('TASK_FAILED', 'Invalid partition count entry');
          }
          const [value, count] = pair;
          const structure = keyStructure(value);
          const entry = counts.find(value, structure);
          if (entry === undefined) counts.add(value, count, structure);
          else entry.value += count;
        }
      },
      options,
    ), (complete) => {
      // An early result must not expose keys still used by the running job.
      const copyKeys = !complete || this.#readsCache();
      return new Map(Array.from(counts, ([value, count]) => [
        copyKeys ? copyCachedRow(value) : value,
        boundedCount(count, completed, this.numPartitions, confidence),
      ] as const));
    });
  }

  #rangeStats(options: { readonly signal?: AbortSignal }): Promise<StatCounter> | undefined {
    const range = this.#untransformedRange();
    if (!range || range.outputBigInt) return;
    // count() still materializes caches and checkpoints. Their presence must
    // not change how the range is summed.
    return this.count(options).then(count => {
      this.context._outputSignal(options.signal).throwIfAborted();
      if (count !== range.length) throw new SparkError('TASK_FAILED', 'Invalid range row count');
      return StatCounter._fromRange(range.start, range.step, count);
    });
  }

  /** Summarizes numeric values in one pass, or directly from number range bounds. */
  async stats(this: RDD<number>, options: { readonly signal?: AbortSignal } = {}): Promise<StatCounter> {
    const range = this.#rangeStats(options);
    if (range) return range;
    const descriptor = this.context.isRemote
      ? getRemoteTaskDescriptor(this.context.task(numericSummary))
      : undefined;
    const partials = await this._summarizePartitions(async (visit) => {
      const summary = numericSummary();
      await visit(summary.add);
      return summary.state;
    }, descriptor ? { numericSummary: remoteFunctionCapture(descriptor) } : {}).#collectSummaries(options);
    const result = new StatCounter();
    for (const partial of partials) result._merge(partial);
    return result;
  }

  async sum(this: RDD<number>, options: { readonly signal?: AbortSignal } = {}): Promise<number> {
    const range = this.#rangeStats(options);
    if (range) return (await range).sum();
    const partials = await this._summarizePartitions(async (visit) => {
      let sum = 0;
      await visit((value) => {
        if (typeof value !== 'number') throw new TypeError('Numeric actions require number values');
        sum += value;
      });
      return sum;
    }).#collectSummaries(options);
    return partials.reduce((sum, partial) => {
      if (typeof partial !== 'number') throw new SparkError('TASK_FAILED', 'Invalid partition sum');
      return sum + partial;
    }, 0);
  }

  async mean(this: RDD<number>, options: { readonly signal?: AbortSignal } = {}): Promise<number> {
    return (await this.stats(options)).mean();
  }

  async variance(this: RDD<number>, options: { readonly signal?: AbortSignal } = {}): Promise<number> {
    return (await this.stats(options)).variance();
  }

  async sampleVariance(this: RDD<number>, options: { readonly signal?: AbortSignal } = {}): Promise<number> {
    return (await this.stats(options)).sampleVariance();
  }

  async stdev(this: RDD<number>, options: { readonly signal?: AbortSignal } = {}): Promise<number> {
    return (await this.stats(options)).stdev();
  }

  async sampleStdev(this: RDD<number>, options: { readonly signal?: AbortSignal } = {}): Promise<number> {
    return (await this.stats(options)).sampleStdev();
  }

  /** Counts values in half-open buckets, with the final upper bound included. */
  async histogram(
    this: RDD<number>,
    buckets: number | readonly number[],
    options: { readonly signal?: AbortSignal } = {},
  ): Promise<readonly [readonly number[], readonly bigint[]]> {
    if (typeof buckets === 'number') {
      if (!Number.isSafeInteger(buckets) || buckets < 1 || buckets > 1_000_000) {
        throw invalidArgument('histogram() bucket count must be between 1 and 1000000');
      }
    } else {
      buckets = [...buckets];
      validateHistogramBounds(buckets, false);
    }

    const range = this.#rangeSource();
    if (range && !range.outputBigInt) {
      // Run the normal count job for cancellation, tracking and worker execution.
      const total = await this.count(options);
      const signal = this.context._outputSignal(options.signal);
      signal.throwIfAborted();
      if (total === 0n) {
        return typeof buckets === 'number' ? [[], []] : [buckets, Array<bigint>(buckets.length - 1).fill(0n)];
      }
      const last = range.start + (total - 1n) * range.step;
      const min = range.step > 0n ? range.start : last;
      const max = range.step > 0n ? last : range.start;
      const step = range.step > 0n ? range.step : -range.step;
      if (typeof buckets === 'number' && total === 1n) return [[Number(min), Number(max)], [total]];
      const bounds = typeof buckets === 'number'
        ? histogramBounds(Number(min), Number(max), buckets) : buckets;
      return [bounds, await rangeBucketCounts(bounds, min, step, total, signal)];
    }

    let bounds: readonly number[];
    if (typeof buckets === 'number') {
      // Automatic bounds only need extrema and a count for constant inputs.
      const partials = await this._summarizePartitions(async visit => {
        let min = Infinity;
        let max = -Infinity;
        let count = 0n;
        await visit(value => {
          if (typeof value !== 'number') throw new TypeError('Numeric actions require number values');
          min = Math.min(min, value);
          max = Math.max(max, value);
          count++;
        });
        return { min, max, count };
      }).#collectSummaries(options);
      let min = Infinity;
      let max = -Infinity;
      let total = 0n;
      for (const partial of partials) {
        if (typeof partial?.count !== 'bigint' || partial.count < 0n ||
          typeof partial.min !== 'number' || typeof partial.max !== 'number') {
          throw new SparkError('TASK_FAILED', 'Invalid histogram partition bounds');
        }
        min = Math.min(min, partial.min);
        max = Math.max(max, partial.max);
        total += partial.count;
      }
      if (total === 0n) return [[], []];
      if (!Number.isFinite(min) || !Number.isFinite(max)) {
        throw invalidArgument('histogram() requires finite values to calculate bucket bounds');
      }
      if (min === max) return [[min, max], [total]];
      bounds = histogramBounds(min, max, buckets);
    } else {
      bounds = buckets;
    }
    const countBuckets = this._summarizePartitions(async (visit) => {
      const last = bounds.length - 1;
      const counts = Array<bigint>(last).fill(0n);
      const scale = last / (bounds[last]! - bounds[0]!);
      await visit((value) => {
        if (typeof value !== 'number') throw new TypeError('Numeric actions require number values');
        if (Number.isNaN(value) || value < bounds[0]! || value > bounds[last]!) return;
        // Check the estimate against the actual bounds. Rounding can collapse
        // adjacent bounds, and explicit buckets need not have equal widths.
        const bucket = Math.floor((value - bounds[0]!) * scale);
        if (bucket >= 0 && bucket < last && value >= bounds[bucket]! && value < bounds[bucket + 1]!) {
          counts[bucket] = counts[bucket]! + 1n;
          return;
        }
        let low = 0;
        let high = last;
        while (low + 1 < high) {
          const middle = Math.floor((low + high) / 2);
          if (value < bounds[middle]!) high = middle;
          else low = middle;
        }
        counts[low] = counts[low]! + 1n;
      });
      return counts;
    }, { bounds });
    const counts = Array<bigint>(bounds.length - 1).fill(0n);
    await this.context._runJobWithResults(
      countBuckets,
      (_task, rows) => readSummary(rows),
      (_id, partial) => {
        if (!Array.isArray(partial) || partial.length !== counts.length) {
          throw new SparkError('TASK_FAILED', 'Invalid histogram partition result');
        }
        for (let index = 0; index < counts.length; index++) {
          const count = partial[index];
          if (typeof count !== 'bigint' || count < 0n) {
            throw new SparkError('TASK_FAILED', 'Invalid histogram bucket count');
          }
          counts[index] = counts[index]! + count;
        }
      },
      options,
    );
    return [bounds, counts];
  }

  async first(options: { readonly signal?: AbortSignal } = {}): Promise<T> {
    const values = await this.take(1, options);
    const firstValue = values[0];
    if (firstValue === undefined && values.length === 0) {
      throw new SparkError('EMPTY_RDD', 'Cannot return the first item of an empty RDD');
    }
    return firstValue as T;
  }

  async take(
    count: number,
    options: { readonly signal?: AbortSignal } = {},
  ): Promise<T[]> {
    if (!Number.isSafeInteger(count) || count < 0) {
      throw invalidArgument('take() requires a non-negative safe integer');
    }
    this.context._assertActive();
    options.signal?.throwIfAborted();
    if (count === 0) {
      return [];
    }

    const result: T[] = [];
    for await (const rows of this.context.iteratePartitionBatches(this, options, count)) {
      for (const value of rows) result.push(value);
    }
    return this._separateFromCache(result);
  }

  async isEmpty(options: { readonly signal?: AbortSignal } = {}): Promise<boolean> {
    return (await this.take(1, options)).length === 0;
  }

  async takeOrdered(
    count: number,
    compare: (left: T, right: T) => number = compareValues,
    options: { readonly signal?: AbortSignal } = {},
  ): Promise<T[]> {
    return this.#takeOrdered(count, compare, true, options);
  }

  async #takeOrdered(
    count: number,
    compare: (left: T, right: T) => number,
    ascending: boolean,
    options: { readonly signal?: AbortSignal },
  ): Promise<T[]> {
    if (!Number.isSafeInteger(count) || count < 0) {
      throw invalidArgument('takeOrdered() requires a non-negative safe integer');
    }
    if (count === 0) {
      this.context._assertActive();
      options.signal?.throwIfAborted();
      return [];
    }
    const range = compare === compareValues ? this.#rangeSource() : undefined;
    if (range) {
      const { start, step, length, outputBigInt, numPartitions } = range;
      const size = length < BigInt(count) ? length : BigInt(count);
      const forward = (step > 0n) === ascending;
      const first = forward ? start : start + (length - 1n) * step;
      const stride = forward ? step : -step;
      // Assign each requested position to one task, including for descending ranges.
      return this.mapPartitionsWithIndex(this.context.task(function* (id: number) {
        const from = size * BigInt(id) / BigInt(numPartitions);
        const to = size * BigInt(id + 1) / BigInt(numPartitions);
        let value = first + from * stride;
        for (let i = from; i < to; i++, value += stride) {
          yield (outputBigInt ? value : Number(value)) as T;
        }
      }, { size, first, stride, numPartitions, outputBigInt })).collect(options);
    }
    const orderedCompare = orderedComparator(compare, ascending);
    let source: RDD<T> = this;
    const comparatorDescriptor = compare === compareValues
      ? undefined
      : getRemoteTaskDescriptor(compare);
    if (this.context.isRemote &&
      (compare === compareValues || comparatorDescriptor !== undefined)) {
      const parent = this;
      const remotePlan: RemoteRDDPlanProvider = async (partitionId, evaluation) => {
        const plan = await parent._remotePlanFor(partitionId, evaluation);
        if (plan === undefined) {
          throw new SparkError(
            'UNSUPPORTED_OPERATION',
            'Remote takeOrdered input has no worker plan',
          );
        }
        return {
          ...plan,
          operations: [
            ...plan.operations,
            {
              kind: 'takeOrdered',
              limit: count,
              ascending,
              ...(comparatorDescriptor === undefined
                ? {}
                : { fn: comparatorDescriptor }),
            },
          ],
        };
      };
      source = this.derive(
        'MapPartitionsRDD',
        this.numPartitions,
        [this],
        (partitionId, evaluation) => new RowStream(deferredRows(async () => arrayRows(
          await orderedPartition(parent.computePartition(partitionId, evaluation),
            count, orderedCompare, evaluation.signal),
        ))),
        undefined,
        remotePlan,
      );
    }
    const result = orderedCandidates(count, orderedCompare);
    await this.context._runJobWithResults(
      source,
      (task, rows) => source === this
        ? orderedPartition(rows, count, orderedCompare, task.signal)
        : collectAsync(rows, task.signal),
      (partition, rows) => {
        // Each partition is sorted. Once a row misses the cutoff, so do the rest.
        for (let index = 0; index < rows.length; index++) {
          if (!result.add(rows[index]!, partition, index)) break;
        }
      },
      options,
    );
    return this._separateFromCache(await result.sorted(options.signal));
  }

  async top(
    count: number,
    compare: (left: T, right: T) => number = compareValues,
    options: { readonly signal?: AbortSignal } = {},
  ): Promise<T[]> {
    return this.#takeOrdered(count, compare, false, options);
  }

  async min(
    compare: (left: T, right: T) => number = compareValues,
    options: { readonly signal?: AbortSignal } = {},
  ): Promise<T> {
    const values = await this.takeOrdered(1, compare, options);
    if (values.length === 0) throw new SparkError('EMPTY_RDD', 'Cannot find the minimum of an empty RDD');
    return values[0] as T;
  }

  async max(
    compare: (left: T, right: T) => number = compareValues,
    options: { readonly signal?: AbortSignal } = {},
  ): Promise<T> {
    const values = await this.top(1, compare, options);
    if (values.length === 0) throw new SparkError('EMPTY_RDD', 'Cannot find the maximum of an empty RDD');
    return values[0] as T;
  }

  async countByValue(options: { readonly signal?: AbortSignal } = {}): Promise<Map<T, bigint>> {
    if (this.context.isRemote) {
      const toPair = this.context.task((value: T) => [value, 1n as bigint] as const);
      const addCounts = this.context.task((left: bigint, right: bigint) => left + right);
      return new Map(await this.mapToPair(toPair).reduceByKey(addCounts).collect(options));
    }
    const partialCounts = await this.context.runJob(
      this,
      async (task, values) => {
        const counts = new SparkKeyMap<T, number>();
        await drainRows(values, task.signal, (value) => {
          const structure = keyStructure(value);
          const entry = counts.find(value, structure);
          if (entry === undefined) counts.add(value, 1, structure);
          else entry.value += 1;
        });
        return counts;
      },
      undefined,
      options,
    );
    const counts = new SparkKeyMap<T, bigint>();
    for (const partitionCounts of partialCounts) {
      for (const [value, count] of partitionCounts) {
        counts.set(value, (counts.get(value) ?? 0n) + BigInt(count));
      }
    }
    return new Map(this._separateFromCache([...counts]));
  }

  async reduce(
    reducer: (left: T, right: T) => MaybePromise<T>,
    options: { readonly signal?: AbortSignal } = {},
  ): Promise<T> {
    const reducerDescriptor = this.context.isRemote
      ? getRemoteTaskDescriptor(reducer)
      : undefined;
    const partials = reducerDescriptor === undefined
      ? await this.context.runJob(
        this,
        (task, values) => reducePartition(values, reducer, task.signal),
        undefined,
        options,
      )
      : await this.#remoteReducePartitions(reducer, reducerDescriptor, options);
    let result: T | undefined;
    let hasResult = false;
    for (const partial of partials) {
      if (!partial.hasValue) continue;
      result = hasResult
        ? await reducer(result as T, partial.value as T)
        : partial.value as T;
      hasResult = true;
    }
    if (!hasResult) throw new SparkError('EMPTY_RDD', 'Cannot reduce an empty RDD');
    return this._separateFromCache([result as T])[0]!;
  }

  async fold(
    zeroValue: T,
    reducer: (left: T, right: T) => MaybePromise<T>,
    options: { readonly signal?: AbortSignal } = {},
  ): Promise<T> {
    return this.aggregate(
      zeroValue,
      reducer,
      reducer,
      options,
    );
  }

  async aggregate<U>(
    zeroValue: U,
    sequence: (accumulator: U, value: T) => MaybePromise<U>,
    combine: (left: U, right: U) => MaybePromise<U>,
    options: { readonly signal?: AbortSignal } = {},
  ): Promise<U> {
    const sequenceDescriptor = this.context.isRemote
      ? getRemoteTaskDescriptor(sequence)
      : undefined;
    const partials = sequenceDescriptor === undefined
      ? await this.context.runJob(
        this,
        (task, values) => foldPartition(values, cloneSeed(zeroValue), sequence, task.signal),
        undefined,
        options,
      )
      : await this.#remoteAggregatePartitions(
        zeroValue,
        sequence,
        sequenceDescriptor,
        options,
      );
    let result = cloneSeed(zeroValue);
    for (const partial of partials) result = await combine(result, partial);
    return this._separateFromCache([result])[0]!;
  }

  async treeAggregate<U>(
    zeroValue: U,
    sequence: (accumulator: U, value: T) => MaybePromise<U>,
    combine: (left: U, right: U) => MaybePromise<U>,
    depth = 2,
    options: { readonly signal?: AbortSignal } = {},
  ): Promise<U> {
    validateTreeDepth(depth);
    const sequenceDescriptor = this.context.isRemote
      ? getRemoteTaskDescriptor(sequence)
      : undefined;
    const partials = sequenceDescriptor === undefined
      ? await this.context.runJob(
        this,
        (task, values) => foldPartition(values, cloneSeed(zeroValue), sequence, task.signal),
        undefined,
        options,
      )
      : await this.#remoteAggregatePartitions(
        zeroValue,
        sequence,
        sequenceDescriptor,
        options,
      );
    const result = await combineTree([cloneSeed(zeroValue), ...partials], combine, depth);
    return this._separateFromCache([result])[0]!;
  }

  async treeReduce(
    reducer: (left: T, right: T) => MaybePromise<T>,
    depth = 2,
    options: { readonly signal?: AbortSignal } = {},
  ): Promise<T> {
    validateTreeDepth(depth);
    const reducerDescriptor = this.context.isRemote
      ? getRemoteTaskDescriptor(reducer)
      : undefined;
    const partials = reducerDescriptor === undefined
      ? await this.context.runJob(
        this,
        (task, values) => reducePartition(values, reducer, task.signal),
        undefined,
        options,
      )
      : await this.#remoteReducePartitions(reducer, reducerDescriptor, options);
    const values: T[] = [];
    for (const partial of partials) {
      if (partial.hasValue) values.push(partial.value as T);
    }
    if (values.length === 0) {
      throw new SparkError('EMPTY_RDD', 'Cannot reduce an empty RDD');
    }
    return this._separateFromCache([await combineTree(values, reducer, depth)])[0]!;
  }

  async foreach(
    action: (value: T) => MaybePromise<void>,
    options: { readonly signal?: AbortSignal } = {},
  ): Promise<void> {
    if (this.context.isRemote) {
      const parent = this;
      const remotePlan = this.withRemoteOperation('foreach', action);
      const sink = this.derive<never>(
        'MapPartitionsRDD',
        this.numPartitions,
        [this],
        async function* (partitionId, evaluation) {
          for await (const value of parent.computePartition(partitionId, evaluation)) {
            evaluation.signal.throwIfAborted();
            await action(value);
          }
        },
        undefined,
        remotePlan,
      );
      await sink.count(options);
      return;
    }
    await this.context.runJob(
      this,
      (task, values) => drainRows(values, task.signal, action),
      undefined,
      options,
    );
  }

  async foreachPartition(
    action: (values: AsyncIterable<T>) => MaybePromise<void>,
    options: { readonly signal?: AbortSignal } = {},
  ): Promise<void> {
    if (this.context.isRemote) {
      const parent = this;
      const remotePlan = this.withRemoteOperation('foreachPartition', action);
      const sink = this.derive<never>(
        'MapPartitionsRDD',
        this.numPartitions,
        [this],
        async function* (partitionId, evaluation) {
          await action(parent.computePartition(partitionId, evaluation));
        },
        undefined,
        remotePlan,
      );
      await sink.count(options);
      return;
    }
    await this.context.runJob(
      this,
      async (_task, values) => action(values),
      undefined,
      options,
    );
  }

  async saveAsTextFile(
    path: string,
    options: SaveAsTextFileOptions<T> = {},
  ): Promise<void> {
    if (path.trim().length === 0) throw invalidArgument('Output path must not be empty');
    this.context._assertActive();
    const location = this.context._location(path);
    if (typeof location === 'string') return this.#saveText(resolve(location), options);
    const signal = this.context._outputSignal(options.signal);
    signal.throwIfAborted();
    if (this.context._usesWorkerWrites(location.root)) {
      const input = options.stringify ? this.map(options.stringify) : this;
      return this.context._writeWorkerOutput(input, location, signal, false);
    }
    const stage = await createOwnedTemporaryDirectory(this.context.conf.get('spark.local.dir'), 'spark-output-');
    try {
      const directory = join(stage, 'output');
      await this.#saveText(directory, options);
      await publishDirectory(location, directory, signal);
    } finally { await removeDirectory(stage); }
  }

  async #saveText(target: string, options: SaveAsTextFileOptions<T>): Promise<void> {
    await mkdir(dirname(target), { recursive: true });
    await mkdir(target);
    try {
      // Tasks write to a separate directory. Only the results of this job are moved
      // into place, so an attempt that is still running cannot change the output.
      const temporary = join(target, '_temporary');
      await mkdir(temporary);
      const files = await this.context.runJob(
        this,
        async (taskContext, values) => {
          const file = join(
            temporary, `${taskContext.partitionId}-${taskContext.attemptNumber}-${randomUUID()}`,
          );
          await writeTextRows(file, values, options.stringify ?? formatTextRow, taskContext.signal);
          return file;
        },
        undefined,
        options,
      );
      const width = Math.max(5, String(this.numPartitions - 1).length);
      for (const [partitionId, file] of files.entries()) {
        options.signal?.throwIfAborted();
        await rename(file, join(target, `part-${String(partitionId).padStart(width, '0')}`));
      }
      await removeDirectory(temporary);
      await writeFile(join(target, '_SUCCESS'), '', { flag: 'wx' });
    } catch (error) {
      await removeDirectory(target).catch((cleanupError: unknown) => {
        process.emitWarning(`Could not remove the failed output ${target}: ${String(cleanupError)}`);
      });
      throw error;
    }
  }

  toDebugString(): string {
    const lines: string[] = [];
    const visited = new Set<number>();
    const pending: { rdd: RDD<unknown>; depth: number }[] = [{ rdd: this, depth: 0 }];
    while (pending.length > 0) {
      const { rdd, depth } = pending.pop()!;
      const prefix = `${'  '.repeat(depth)}+-`;
      const cached = rdd.#shouldCache ? ' (cached)' : '';
      const checkpointed = rdd.#checkpointDirectory === undefined
        ? ''
        : ` (checkpointed: ${rdd.#checkpointDirectory})`;
      lines.push(
        `${prefix}(${rdd.numPartitions}) ${rdd.name} [${rdd.id}]${cached}${checkpointed}`,
      );
      if (visited.has(rdd.id)) continue;
      visited.add(rdd.id);
      for (let index = rdd.dependencies.length - 1; index >= 0; index -= 1) {
        pending.push({ rdd: rdd.dependencies[index]!.rdd, depth: depth + 1 });
      }
    }
    return lines.join('\n');
  }

  /** @internal Read existing driver data without evaluating lineage during join selection. */
  _residentPartitions(token: symbol): readonly (readonly T[])[] | undefined {
    if (!isInternalFactoryToken(token) || this.#checkpointRequested ||
        this.#checkpointDirectory !== undefined || this.#diskCache) return;
    if (this.#shouldCache) {
      if (this.#cachedPartitions.size !== this.numPartitions) return;
      const partitions: (readonly T[])[] = [];
      for (let id = 0; id < this.numPartitions; id++) {
        const rows = this.#cachedPartitions.get(id)?.rows;
        if (!rows) return;
        partitions.push(rows);
      }
      return partitions;
    }
    const plan = this.#remotePlan;
    if (!plan || typeof plan === 'function' ||
        plan.operations.length || plan.source.kind !== 'parallelized' ||
        plan.source.selectedPartitionId !== undefined || this.#dependencies.length) return;
    return plan.source.partitions as readonly (readonly T[])[];
  }

  /** @internal Exact cardinality when the source can provide it without a job. */
  _knownRowCount(token: symbol): number | undefined {
    if (!isInternalFactoryToken(token) || this.#knownRowCount === undefined ||
        this.#knownRowCount > BigInt(Number.MAX_SAFE_INTEGER)) return;
    return Number(this.#knownRowCount);
  }

  /** @internal */
  _markResidentRead(token: symbol): void {
    if (isInternalFactoryToken(token)) this.#hasBeenEvaluated = true;
  }

  /** @internal */
  async _remotePlanFor(
    partitionId: number,
    evaluation: EvaluationContext,
    useMaterializedData = true,
  ): Promise<RemoteRDDPlan | undefined> {
    // Fused worker operations evaluate their parents without calling computePartition.
    this.#hasBeenEvaluated = true;
    if (this.#checkpointDirectory !== undefined && (!useMaterializedData || !this.#shouldCache)) {
      const plan = this.context._workerCheckpointPlan(this.#checkpointDirectory, partitionId, this.numPartitions);
      if (plan) return plan;
    }
    if (useMaterializedData && this.context.isRemote &&
      (this.#shouldCache || this.#checkpointDirectory !== undefined)) {
      const [rows] = await evaluation.collectPartitions(this, [partitionId]);
      return {
        source: {
          kind: 'parallelized',
          partitions: [rows ?? []],
          selectedPartitionId: partitionId,
        },
        operations: [],
      };
    }
    const remotePlan = this.#remotePlan;
    if (remotePlan === undefined) return undefined;
    return typeof remotePlan === 'function'
      ? remotePlan(partitionId, evaluation)
      : remotePlan;
  }

  /** @internal */
  computePartition(partitionId: number, evaluation: EvaluationContext): RowStream<T> {
    if (!Number.isSafeInteger(partitionId) ||
      partitionId < 0 || partitionId >= this.numPartitions) {
      return failedStream(invalidArgument(`Partition ${partitionId} is outside RDD ${this.id}`));
    }
    if (evaluation.signal.aborted) return failedStream(evaluation.signal.reason);
    this.#hasBeenEvaluated = true;
    return new RowStream(this.#shouldCache
      ? deferredRows(() => this.#cachedRows(partitionId, evaluation))
      : this.#computedRows(partitionId, evaluation));
  }

  /** @internal */
  _rows(partitionId: number, evaluation: EvaluationContext): RowIterator<T> {
    return this.computePartition(partitionId, evaluation).detach();
  }

  #computedRows(partitionId: number, evaluation: EvaluationContext): RowIterator<T> {
    const checkpointDirectory = this.#checkpointDirectory;
    const compute = (): RowIterator<T> => rowsOf(checkpointDirectory !== undefined &&
      !this.context._workerCheckpointPlan(checkpointDirectory, partitionId, this.numPartitions)
      ? readCheckpointPartition<T>(
        this.context._location(checkpointDirectory),
        this.numPartitions,
        partitionId,
        evaluation.signal,
      )
      : this.#remotePlan !== undefined && this.context.isRemote
        ? new RowStream(deferredRows(() => this.#remoteRows(partitionId, evaluation)))
        : this.#compute(partitionId, evaluation));
    return this.#lineageDepth > 0 && this.#lineageDepth % 256 === 0
      ? detachedRows(compute)
      : compute();
  }

  async #remoteRows(partitionId: number, evaluation: EvaluationContext): Promise<RowIterator<T>> {
    const plan = await this._remotePlanFor(partitionId, evaluation, false);
    if (plan === undefined) {
      throw new SparkError('UNSUPPORTED_OPERATION', 'Remote task source is unavailable');
    }
    const taskContext = TaskContext.getOptional();
    return arrayRows(await this.context._runRemotePartition<T>(
      INTERNAL_FACTORY_TOKEN,
      plan,
      {
        jobId: evaluation.jobId,
        stageId: taskContext?.stageId ?? 0,
        partitionId,
        attemptNumber: taskContext?.attemptNumber ?? 0,
        signal: evaluation.signal,
      },
    ));
  }

  async #cachedRows(partitionId: number, evaluation: EvaluationContext): Promise<RowIterator<T>> {
    const compute = (): RowStream<T> => new RowStream(this.#computedRows(partitionId, evaluation));
    if (this.#diskCache !== undefined) {
      return arrayRows(
        await this.#diskCache.get(partitionId, evaluation, compute), evaluation.signal,
      );
    }

    for (;;) {
      evaluation.signal.throwIfAborted();
      if (!this.#shouldCache) return this.#computedRows(partitionId, evaluation);
      let cached = this.#cachedPartitions.get(partitionId);
      if (cached === undefined) {
        const result = evaluation.runInOwnSlot(() => waitWithSignal(
          collectAsync(compute(), evaluation.signal),
          evaluation.signal,
        ));
        cached = { result, signal: evaluation.signal };
        this.#cachedPartitions.set(partitionId, cached);
        const entry = cached;
        void result.then((rows) => {
          if (this.#cachedPartitions.get(partitionId) === entry) entry.rows = rows;
        }, () => {
          if (this.#cachedPartitions.get(partitionId) === entry) {
            this.#cachedPartitions.delete(partitionId);
          }
        });
      }
      let rows: readonly T[];
      try {
        const pending = waitWithSignal(cached.result, evaluation.signal);
        rows = await evaluation.waitFor(pending);
      } catch (error) {
        evaluation.signal.throwIfAborted();
        if (cached.signal === evaluation.signal) throw error;
        if (this.#cachedPartitions.get(partitionId) === cached) {
          this.#cachedPartitions.delete(partitionId);
        }
        continue;
      }
      evaluation.signal.throwIfAborted();
      return arrayRows(rows, evaluation.signal);
    }
  }

  /** @internal */
  get dependencies(): readonly RDDDependency[] {
    return this.#checkpointDirectory === undefined ? this.#dependencies : [];
  }

  /** @internal */
  _checkpointIsRequested(): boolean {
    return this.#checkpointRequested && this.#checkpointDirectory === undefined;
  }

  /** @internal */
  _checkpointFilePath(): string | undefined {
    return this.#checkpointDirectory;
  }

  /** @internal */
  _writeCheckpointPartition(
    directory: string,
    taskContext: import('./execution.js').TaskContext,
    values: AsyncIterable<T>,
  ): Promise<void> {
    return writeCheckpointPartition(directory, this.numPartitions, taskContext, values);
  }

  /** @internal */
  _markCheckpointed(directory: string): void {
    this.#checkpointDirectory = directory;
    this.#checkpointRequested = false;
  }

  async #remoteReducePartitions(
    reducer: (left: T, right: T) => MaybePromise<T>,
    descriptor: RemoteFunctionDescriptor,
    options: { readonly signal?: AbortSignal },
  ): Promise<PartitionReduction<T>[]> {
    const reducePartition = this.context.task(async (values: AsyncIterable<T>) => {
      let hasValue = false;
      let accumulator: T | undefined;
      for await (const value of values) {
        TaskContext.get().signal.throwIfAborted();
        accumulator = hasValue
          ? await reducer(accumulator as T, value)
          : value;
        hasValue = true;
      }
      return hasValue
        ? [{ hasValue, value: accumulator as T }]
        : [{ hasValue }];
    }, { reducer: remoteFunctionCapture(descriptor) });
    return this.mapPartitions(reducePartition).collect(options);
  }

  async #remoteAggregatePartitions<U>(
    zeroValue: U,
    sequence: (accumulator: U, value: T) => MaybePromise<U>,
    descriptor: RemoteFunctionDescriptor,
    options: { readonly signal?: AbortSignal },
  ): Promise<U[]> {
    copyShuffleValue(zeroValue);
    const aggregatePartition = this.context.task(async (values: AsyncIterable<T>) => {
      let accumulator = zeroValue;
      for await (const value of values) {
        TaskContext.get().signal.throwIfAborted();
        accumulator = await sequence(accumulator, value);
      }
      return [accumulator];
    }, {
      zeroValue,
      sequence: remoteFunctionCapture(descriptor),
    });
    return this.mapPartitions(aggregatePartition).collect(options);
  }

  /** @internal */
  protected derive<U>(
    name: string,
    numPartitions: number,
    parents: readonly RDD<unknown>[],
    computePartition: PartitionCompute<U>,
    kinds?: readonly DependencyKind[],
    remotePlan?: RemoteRDDPlan | RemoteRDDPlanProvider,
    knownRowCount?: bigint,
    partitionCounts?: PartitionCountPlan,
  ): RDD<U> {
    const resolvedRemotePlan = this.context.isRemote && remotePlan === undefined
      ? createCoordinatorPlanProvider(numPartitions, computePartition)
      : remotePlan;
    return RDD._create<U>(INTERNAL_FACTORY_TOKEN, {
      context: this.context,
      id: this.context._nextRddId(),
      name,
      numPartitions,
      dependencies: parents.map((rdd, index) => ({
        rdd,
        kind: kinds?.[index] ?? 'narrow',
      })),
      computePartition,
      ...(resolvedRemotePlan === undefined ? {} : { remotePlan: resolvedRemotePlan }),
      ...(knownRowCount === undefined ? {} : { knownRowCount }),
      ...(partitionCounts && { partitionCounts }),
    });
  }

  /** @internal */
  protected withRemoteOperation(
    kind: RemoteOperationKind,
    fn?: Function,
  ): RemoteRDDPlan | RemoteRDDPlanProvider | undefined {
    if (!this.context.isRemote) {
      return typeof this.#remotePlan === 'function'
        ? undefined
        : extendRemotePlan(this.#remotePlan, kind, fn);
    }
    if (fn !== undefined && !isRemoteTask(fn)) {
      throw invalidArgument('Wrap remote task callbacks with SparkContext.task() and provide explicit captures');
    }
    const parent = this;
    return async (partitionId, evaluation) => {
      const plan = await parent._remotePlanFor(partitionId, evaluation);
      if (plan === undefined) {
        throw new SparkError(
          'UNSUPPORTED_OPERATION',
          'Remote task source is unavailable',
        );
      }
      const extended = extendRemotePlan(plan, kind, fn);
      if (extended === undefined) {
        throw new SparkError('UNSUPPORTED_OPERATION', 'Remote task source is unavailable');
      }
      return extended;
    };
  }

  #assertSameContext(other: RDD<unknown>): void {
    if (other.context !== this.context) {
      throw invalidArgument('RDDs in an operation must use the same SparkContext');
    }
  }
}

function createTakeSampleSelections(
  partitionCounts: readonly bigint[],
  selectedPositions: readonly bigint[],
): (readonly (readonly [bigint, number])[])[] {
  const selections = Array.from(
    { length: partitionCounts.length },
    () => [] as (readonly [bigint, number])[],
  );
  const partitionEnds: bigint[] = [];
  let end = 0n;
  for (const partitionCount of partitionCounts) {
    end += partitionCount;
    partitionEnds.push(end);
  }
  for (let outputIndex = 0; outputIndex < selectedPositions.length; outputIndex += 1) {
    const globalIndex = selectedPositions[outputIndex]!;
    let lower = 0;
    let upper = partitionEnds.length;
    while (lower < upper) {
      const middle = Math.floor((lower + upper) / 2);
      if (globalIndex < partitionEnds[middle]!) upper = middle;
      else lower = middle + 1;
    }
    const partitionId = lower;
    if (partitionId >= partitionCounts.length) {
      throw invalidArgument('takeSample() could not assign a selected row');
    }
    const partitionStart = partitionId === 0 ? 0n : partitionEnds[partitionId - 1]!;
    selections[partitionId]!.push([globalIndex - partitionStart, outputIndex]);
  }
  for (const partitionSelections of selections) {
    partitionSelections.sort(([leftIndex, leftOutput], [rightIndex, rightOutput]) =>
      leftIndex < rightIndex ? -1 : leftIndex > rightIndex ? 1 : leftOutput - rightOutput,
    );
  }
  return selections;
}

/** @internal */
export function createRemotePairInputPlanProvider(
  left: RDD<unknown>,
  right: RDD<unknown>,
  kind: 'zip' | 'zipPartitions' | 'intersection' | 'subtractByKey',
  mapper?: RemoteFunctionDescriptor,
): RemoteRDDPlanProvider | undefined {
  const context = left.context;
  if (!context.isRemote) return undefined;
  return async (partitionId, evaluation) => {
    const [leftPlan, rightPlan] = await Promise.all([
      left._remotePlanFor(partitionId, evaluation),
      right._remotePlanFor(partitionId, evaluation),
    ]);
    if (leftPlan === undefined || rightPlan === undefined) {
      throw new SparkError(
        'UNSUPPORTED_OPERATION',
        'Remote partition-pair inputs have no worker plan',
      );
    }
    const sourceFields = {
      left: selectRemotePartition(leftPlan, partitionId),
      right: selectRemotePartition(rightPlan, partitionId),
      leftPartitionId: partitionId,
      rightPartitionId: partitionId,
      outputPartitionId: partitionId,
    };
    if (kind !== 'zipPartitions') {
      return {
        source: { kind, ...sourceFields },
        operations: [],
      };
    }
    if (mapper === undefined) {
      throw invalidArgument('Remote zipPartitions() requires a task-wrapped mapper');
    }
    return {
      source: { kind: 'zipPartitions', ...sourceFields, mapper },
      operations: [],
    };
  };
}

function failedStream<T>(error: unknown): RowStream<T> {
  return new RowStream<T>({ next() { throw error; } });
}

function validateHistogramBounds(bounds: readonly number[], generated: boolean): void {
  if (bounds.length < 2 || bounds.some((bound, index) =>
    typeof bound !== 'number' || Number.isNaN(bound) ||
    (index > 0 && (generated ? bound < bounds[index - 1]! : bound <= bounds[index - 1]!)))) {
    throw invalidArgument('histogram() bounds must be numbers and strictly increasing');
  }
}

function histogramBounds(min: number, max: number, buckets: number): number[] {
  const span = max - min;
  if (Number.isSafeInteger(min) && Number.isSafeInteger(max) &&
      span * buckets > Number.MAX_SAFE_INTEGER) {
    // Interpolate before rounding. Even a safe integer edge can move by one
    // if the span or its product with the bucket index is rounded first.
    const width = BigInt(max) - BigInt(min);
    const divisor = BigInt(buckets);
    let numerator = BigInt(min) * divisor;
    const bounds = [min];
    for (let i = 1; i < buckets; i++) {
      numerator += width;
      bounds.push(Number(numerator / divisor) + Number(numerator % divisor) / buckets);
    }
    bounds.push(max);
    return bounds;
  }
  const bounds = Array.from({ length: buckets + 1 }, (_, index) =>
    index === buckets ? max
      : Number.isFinite(span * buckets) ? min + index * span / buckets
        : min * (1 - index / buckets) + max * (index / buckets));
  validateHistogramBounds(bounds, true);
  return bounds;
}

async function rangeBucketCounts(
  bounds: readonly number[], min: bigint, step: bigint, total: bigint, signal: AbortSignal,
): Promise<bigint[]> {
  // Count positions below each edge. Round before subtracting so even a
  // distance wider than Number.MAX_SAFE_INTEGER stays exact.
  function prefix(edge: number, inclusive: boolean): bigint {
    if (edge === -Infinity) return 0n;
    if (edge === Infinity) return total;
    const limit = inclusive ? BigInt(Math.floor(edge)) + 1n : BigInt(Math.ceil(edge));
    if (limit <= min) return 0n;
    const count = (limit - min + step - 1n) / step;
    return count < total ? count : total;
  }

  const counts: bigint[] = [];
  let previous = prefix(bounds[0]!, false);
  for (let i = 1; i < bounds.length; i++) {
    const checkpoint = taskCheckpoint(signal, i - 1);
    if (checkpoint) await checkpoint;
    const next = prefix(bounds[i]!, i === bounds.length - 1);
    counts.push(next - previous);
    previous = next;
  }
  return counts;
}

async function readSummary<T>(rows: AsyncIterable<T>): Promise<T> {
  let found = false;
  let result: T | undefined;
  for await (const row of rows) {
    if (found) throw new SparkError('TASK_FAILED', 'Expected one summary per partition');
    found = true;
    result = row;
  }
  if (!found) throw new SparkError('TASK_FAILED', 'Expected one summary per partition');
  return result!;
}

async function readPartitionCount(rows: AsyncIterable<bigint>): Promise<bigint> {
  const count = await readSummary(rows);
  if (typeof count !== 'bigint' || count < 0n) {
    throw new SparkError('TASK_FAILED', 'Received an invalid partition row count');
  }
  return count;
}

// A streaming cartesian reads one left row before opening the right side.
// Yield its weight first so an empty right partition can skip the entire tail.
async function* streamPartitionCounts(values: AsyncIterable<unknown>): AsyncGenerator<bigint> {
  const iterator = values[Symbol.asyncIterator]();
  if ((await iterator.next()).done) { return; }
  yield 1n;
  const task = TaskContext.get();
  let rest = 0n;
  if (task._drainRows) {
    await task._drainRows(values, () => { rest++; });
  } else {
    while (!(await iterator.next()).done) { rest++; }
  }
  if (rest) { yield rest; }
}

async function countRows(values: AsyncIterable<unknown>, signal: AbortSignal): Promise<bigint> {
  let count = 0;
  await drainRows(values, signal, () => { count += 1; });
  return BigInt(count);
}

async function reducePartition<T>(
  values: AsyncIterable<T>,
  reducer: (left: T, right: T) => MaybePromise<T>,
  signal: AbortSignal,
): Promise<PartitionReduction<T>> {
  let hasValue = false;
  let accumulator: T | undefined;
  await drainRows(values, signal, (value) => {
    if (!hasValue) {
      hasValue = true;
      accumulator = value;
      return undefined;
    }
    const reduced = reducer(accumulator as T, value);
    if (isPromiseLike(reduced)) {
      return Promise.resolve(reduced).then((result) => { accumulator = result; });
    }
    accumulator = reduced;
    return undefined;
  });
  return hasValue ? { hasValue, value: accumulator as T } : { hasValue };
}

async function foldPartition<T, U>(
  values: AsyncIterable<T>,
  initial: U,
  sequence: (accumulator: U, value: T) => MaybePromise<U>,
  signal: AbortSignal,
): Promise<U> {
  let accumulator = initial;
  await drainRows(values, signal, (value) => {
    const next = sequence(accumulator, value);
    if (isPromiseLike(next)) {
      return Promise.resolve(next).then((result) => { accumulator = result; });
    }
    accumulator = next;
    return undefined;
  });
  return accumulator;
}

function cloneSeed<T>(seed: T): T {
  if (seed === undefined || seed === null || typeof seed !== 'object') return seed;
  return copyLocalAccumulator(seed);
}

/** Removes a directory to which cancelled tasks may still be writing. */
async function removeDirectory(path: string): Promise<void> {
  const discarded = join(dirname(path), `.${basename(path)}.${randomUUID()}.discarded`);
  try {
    // Tasks cannot add files under the old name once the directory has moved.
    await rename(path, discarded);
  } catch {
    await rm(path, { recursive: true, force: true, maxRetries: 10, retryDelay: 50 });
    return;
  }
  await rm(discarded, { recursive: true, force: true, maxRetries: 10, retryDelay: 50 });
}

function validatePartitionCount(count: number): void {
  if (!Number.isSafeInteger(count) || count < 1) {
    throw invalidArgument('Partition count must be a positive safe integer');
  }
}

function validateTreeDepth(depth: number): void {
  if (!Number.isSafeInteger(depth) || depth < 1) {
    throw invalidArgument('tree aggregation depth must be a positive safe integer');
  }
}

async function combineTree<T>(
  values: readonly T[],
  combine: (left: T, right: T) => MaybePromise<T>,
  depth: number,
): Promise<T> {
  let level = [...values];
  while (level.length > 1) {
    const fanout = Math.max(2, Math.ceil(level.length ** (1 / depth)));
    const next: T[] = [];
    for (let start = 0; start < level.length; start += fanout) {
      let result = level[start] as T;
      const end = Math.min(level.length, start + fanout);
      for (let index = start + 1; index < end; index += 1) {
        result = await combine(result, level[index] as T);
      }
      next.push(result);
    }
    level = next;
  }
  return level[0] as T;
}
