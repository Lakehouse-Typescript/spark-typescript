import { mkdir, open, rename, rm, writeFile } from 'node:fs/promises';
import { dirname, join, resolve } from 'node:path';
import {
  invalidArgument,
  SparkError,
} from './errors.js';
import { readCheckpointPartition, writeCheckpointPartition } from './checkpoint.js';
import {
  collectAsync,
  EvaluationContext,
  iterate,
  TaskContext,
  taskCheckpoint,
  waitWithSignal,
  type MaybePromise,
  type SyncOrAsyncIterable,
} from './execution.js';
import { pipeCommandArguments, pipePartition } from './pipe.js';
import { SparkKeyMap } from './key-map.js';
import { compareValues, sortValues } from './ordering.js';
import { numericPartitionStats, StatCounter } from './statistics.js';
import { copyLocalAccumulator, copyShuffleValue } from './shuffle-value.js';
import { parseMemoryLimitBytes } from './memory.js';
import { PartitionCache } from './partition-cache.js';
import { StorageLevel } from './storage-level.js';
import { structuralKey } from './structural-key.js';
import { boundedCount, partialResult, type BoundedDouble, type PartialResult } from './partial-result.js';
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
  randomIndex,
  seededRandom,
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
  readonly #cachedPartitions = new Map<number, {
    readonly result: Promise<readonly T[]>;
    readonly signal: AbortSignal;
    readonly owner: symbol | undefined;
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
      async function* (partitionId, evaluation) {
        let rows = 0;
        for await (const value of parent.computePartition(partitionId, evaluation)) {
          const checkpoint = taskCheckpoint(evaluation.signal, rows++);
          if (checkpoint !== undefined) await checkpoint;
          yield await mapper(value);
        }
      },
      undefined,
      this.withRemoteOperation('map', mapper),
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
      });
  }

  flatMap<U>(
    mapper: (value: T) => MaybePromise<SyncOrAsyncIterable<U>>,
  ): RDD<U> {
    const parent = this;
    return this.derive('MapPartitionsRDD', this.numPartitions, [this],
      async function* (partitionId, evaluation) {
        let rows = 0;
        for await (const value of parent.computePartition(partitionId, evaluation)) {
          const checkpoint = taskCheckpoint(evaluation.signal, rows++);
          if (checkpoint !== undefined) await checkpoint;
          const mapped = await mapper(value);
          yield* iterate(mapped);
        }
      },
      undefined,
      this.withRemoteOperation('flatMap', mapper),
    );
  }

  filter(predicate: (value: T) => MaybePromise<boolean>): RDD<T> {
    const parent = this;
    return this.derive('MapPartitionsRDD', this.numPartitions, [this],
      async function* (partitionId, evaluation) {
        let rows = 0;
        for await (const value of parent.computePartition(partitionId, evaluation)) {
          const checkpoint = taskCheckpoint(evaluation.signal, rows++);
          if (checkpoint !== undefined) await checkpoint;
          if (await predicate(value)) yield value;
        }
      },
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
      async function* (partitionId, evaluation) {
        const mapped = await mapper(parent.computePartition(partitionId, evaluation));
        yield* iterate(mapped);
      },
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
      async function* (partitionId, evaluation) {
        const mapped = await mapper(
          partitionId,
          parent.computePartition(partitionId, evaluation),
        );
        yield* iterate(mapped);
      },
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
      async (value) => [await keyOf(value), value] as const,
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
    const remotePlan: RemoteRDDPlanProvider | undefined = this.context.isRemote
      ? async (partitionId, evaluation) => {
          const parentPartitionIds: number[] = [];
          for (let parentPartitionId = 0;
            parentPartitionId < parent.numPartitions;
            parentPartitionId += 1) {
            const target = Math.floor(
              parentPartitionId * targetPartitions / parent.numPartitions,
            );
            if (target === partitionId) parentPartitionIds.push(parentPartitionId);
          }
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
      async function* (partitionId, evaluation) {
        for (let parentPartition = 0;
          parentPartition < parent.numPartitions;
          parentPartition += 1) {
          const target = Math.floor(
            parentPartition * targetPartitions / parent.numPartitions,
          );
          if (target === partitionId) {
            yield* parent.computePartition(parentPartition, evaluation);
          }
        }
      },
      undefined,
      remotePlan,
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
      async function* (partitionId, evaluation) {
        const buckets = await evaluation.getOrCreate(shuffleKey, async () => {
          const output = Array.from({ length: numPartitions }, () => [] as T[]);
          let nextPartition = 0;
          const input = await evaluation.collectPartitions(parent);
          for (const partition of input) {
            for (const value of partition) {
              evaluation.signal.throwIfAborted();
              output[nextPartition]!.push(value);
              nextPartition = (nextPartition + 1) % numPartitions;
            }
          }
          return output;
        });
        for (const value of buckets[partitionId] ?? []) yield copyShuffleValue(value);
      },
      ['shuffle'],
      remotePlan,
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
          return {
            source: {
              kind: 'union',
              parent: selectRemotePartition(plan, parentPartitionId),
              parentPartitionId,
              outputPartitionId: partitionId,
            },
            operations: [],
          };
        }
      : undefined;
    return this.derive(
      'UnionRDD',
      leftPartitions + other.numPartitions,
      [this, other],
      async function* (partitionId, evaluation) {
        if (partitionId < leftPartitions) {
          yield* left.computePartition(partitionId, evaluation);
        } else {
          yield* right.computePartition(partitionId - leftPartitions, evaluation);
        }
      },
      undefined,
      remotePlan,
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
      async function* (partitionId, evaluation) {
        const leftIterator = left.computePartition(partitionId, evaluation)[
          Symbol.asyncIterator
        ]();
        const rightIterator = right.computePartition(partitionId, evaluation)[
          Symbol.asyncIterator
        ]();
        try {
          for (;;) {
            evaluation.signal.throwIfAborted();
            const leftValue = await leftIterator.next();
            const rightValue = await rightIterator.next();
            evaluation.signal.throwIfAborted();
            if (leftValue.done || rightValue.done) {
              if (leftValue.done !== rightValue.done) {
                throw invalidArgument(
                  `zip() partition ${partitionId} has unequal row counts`,
                );
              }
              return;
            }
            yield [leftValue.value, rightValue.value] as const;
          }
        } finally {
          await Promise.allSettled([
            leftIterator.return?.(),
            rightIterator.return?.(),
          ]);
        }
      },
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
      async function* (partitionId, evaluation) {
        const leftPartition = Math.floor(partitionId / right.numPartitions);
        const rightPartition = partitionId % right.numPartitions;
        const rightRows = await evaluation.getOrCreate(
          rightPartitionKeys[rightPartition],
          () => collectAsync(right.computePartition(rightPartition, evaluation), evaluation.signal),
        );
        for await (const leftValue of left.computePartition(leftPartition, evaluation)) {
          evaluation.signal.throwIfAborted();
          for (const rightValue of rightRows) {
            yield [leftValue, rightValue] as const;
          }
        }
      },
      undefined,
      remotePlan,
    );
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
      async function* (partitionId, evaluation) {
        const mapped = await mapper(
          left.computePartition(partitionId, evaluation),
          right.computePartition(partitionId, evaluation),
        );
        yield* iterate(mapped);
      },
      undefined,
      remotePlan,
    );
  }

  zipWithIndex(): RDD<readonly [T, bigint]> {
    const parent = this;
    const offsetsKey = Symbol('zipWithIndex-offsets');
    const countRows = this.context.task(async function* (values: AsyncIterable<T>) {
      let count = 0n;
      for await (const _value of values) count += 1n;
      yield count;
    });
    const remoteCounts = this.context.isRemote
      ? parent.mapPartitions(countRows)
      : undefined;
    const remotePlan: RemoteRDDPlanProvider | undefined = remoteCounts === undefined
      ? undefined
      : async (partitionId, evaluation) => {
          const offsets = await evaluation.getOrCreate(offsetsKey, async () => {
            if (parent.numPartitions <= 1) return [0n];
            const counts = await evaluation.collectPartitions(remoteCounts);
            if (counts.length !== parent.numPartitions) {
              throw new SparkError(
                'TASK_FAILED',
                'zipWithIndex did not receive a row count for every partition',
              );
            }
            const result: bigint[] = [];
            let offset = 0n;
            for (const partitionCounts of counts) {
              const count = partitionCounts[0];
              if (partitionCounts.length !== 1 || typeof count !== 'bigint' || count < 0n) {
                throw new SparkError(
                  'TASK_FAILED',
                  'zipWithIndex received an invalid partition row count',
                );
              }
              result.push(offset);
              offset += count;
            }
            return result;
          });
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
              { kind: 'zipWithIndex', start: offsets[partitionId] ?? 0n },
            ],
          };
        };
    return this.derive(
      'ZippedWithIndexRDD',
      this.numPartitions,
      [this],
      async function* (partitionId, evaluation) {
        const offsets = await evaluation.getOrCreate(offsetsKey, async () => {
          if (parent.numPartitions <= 1) return [0n];
          const result: bigint[] = [];
          let offset = 0n;
          const counts = await evaluation.runPartitions(parent, async (_partitionId, values) => {
            let count = 0n;
            for await (const _value of values) {
              evaluation.signal.throwIfAborted();
              count += 1n;
            }
            return count;
          });
          for (const count of counts) {
            result.push(offset);
            offset += count;
          }
          return result;
        });
        let index = offsets[partitionId] ?? 0n;
        for await (const value of parent.computePartition(partitionId, evaluation)) {
          yield [value, index] as const;
          index += 1n;
        }
      },
      undefined,
      remotePlan,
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
      async function* (partitionId, evaluation) {
        let rowIndex = 0n;
        for await (const value of parent.computePartition(partitionId, evaluation)) {
          yield [value, BigInt(partitionId) + rowIndex * BigInt(parent.numPartitions)] as const;
          rowIndex += 1n;
        }
      },
      undefined,
      remotePlan,
    );
  }

  subtract(other: RDD<T>, numPartitions = Math.max(1, this.numPartitions)): RDD<T> {
    this.#assertSameContext(other);
    validatePartitionCount(numPartitions);
    const leftPairs = this.context.task((value: T) => [value, value] as const);
    const rightPairs = this.context.task((value: T) => [value, true] as const);
    return this.mapToPair(leftPairs)
      .subtractByKey(other.mapToPair(rightPairs), numPartitions)
      .values();
  }

  intersection(other: RDD<T>, numPartitions = Math.max(1, this.numPartitions)): RDD<T> {
    this.#assertSameContext(other);
    validatePartitionCount(numPartitions);
    const pairValues = this.context.task((value: T) => [value, value] as const);
    const rightValues = this.context.task((value: T) => [value, true] as const);
    const hasRightValue = this.context.task(
      (values: readonly [readonly T[], readonly boolean[]]) =>
        values[0].length === 0 || values[1].length === 0 ? [] : [true],
    );
    return this.mapToPair(pairValues)
      .cogroup(other.mapToPair(rightValues), numPartitions)
      .flatMapValues(hasRightValue)
      .keys();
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
      async function* (partitionId, evaluation) {
        const random = seededRandom(seed, partitionId);
        for await (const value of parent.computePartition(partitionId, evaluation)) {
          evaluation.signal.throwIfAborted();
          const copies = withReplacement
            ? poissonSample(fraction, random)
            : random() < fraction ? 1 : 0;
          for (let copy = 0; copy < copies; copy += 1) yield value;
        }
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

    if (this.context.isRemote) {
      return this.#takeSampleRemote(withReplacement, count, seed, options);
    }

    const random = seededRandom(seed, 0);
    if (withReplacement) {
      const totalCount = await this.count(options);
      if (totalCount === 0n) return [];
      const selectedPositions = new Map<bigint, number>();
      for (let sample = 0; sample < count; sample += 1) {
        const position = randomBelow(random, totalCount);
        selectedPositions.set(
          position,
          (selectedPositions.get(position) ?? 0) + 1,
        );
      }

      const samples: T[] = [];
      let position = 0n;
      for await (const value of this.toLocalIterator(options)) {
        const copies = selectedPositions.get(position) ?? 0;
        for (let copy = 0; copy < copies; copy += 1) samples.push(value);
        position += 1n;
      }
      for (let index = samples.length - 1; index > 0; index -= 1) {
        const target = randomIndex(random, index + 1);
        [samples[index], samples[target]] = [samples[target]!, samples[index]!];
      }
      return samples;
    }

    const reservoir: T[] = [];
    let seen = 0n;
    for await (const value of this.toLocalIterator(options)) {
      seen += 1n;
      if (reservoir.length < count) {
        reservoir.push(value);
      } else {
        const target = randomBelow(random, seen);
        if (target < BigInt(count)) reservoir[Number(target)] = value;
      }
    }
    for (let index = reservoir.length - 1; index > 0; index -= 1) {
      const target = randomIndex(random, index + 1);
      [reservoir[index], reservoir[target]] = [reservoir[target]!, reservoir[index]!];
    }
    return reservoir;
  }

  async #takeSampleRemote(
    withReplacement: boolean,
    count: number,
    seed: number,
    options: { readonly signal?: AbortSignal },
  ): Promise<T[]> {
    const countPartition = this.context.task(async function* (
      values: AsyncIterable<T>,
    ) {
      let count = 0n;
      for await (const _value of values) count += 1n;
      yield count;
    });
    const partitionCounts = await this.mapPartitions(countPartition).collect(options);
    const selectionsByPartition = createTakeSampleSelections(
      partitionCounts,
      withReplacement,
      count,
      seed,
    );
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
        async function* (partitionId, evaluation) {
          const random = seededRandom(seed, partitionId);
          for await (const value of parent.computePartition(partitionId, evaluation)) {
            evaluation.signal.throwIfAborted();
            const selected = random();
            if (selected >= lower && selected < upper) yield value;
          }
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
      async function* (partitionId, evaluation) {
        yield await collectAsync(parent.computePartition(partitionId, evaluation), evaluation.signal);
      },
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
    return partitions.flat();
  }

  collectPartitions(
    options: { readonly signal?: AbortSignal } = {},
  ): Promise<T[][]> {
    return this.context.runJob(
      this,
      (_task, values) => collectAsync(values, options.signal),
      undefined,
      options,
    );
  }

  toLocalIterator(
    options: { readonly signal?: AbortSignal } = {},
  ): AsyncIterable<T> {
    return this.context.iteratePartitions(this, options);
  }

  async count(options: { readonly signal?: AbortSignal } = {}): Promise<bigint> {
    if (this.context.isRemote) {
      const countPartition = this.context.task(async (values: AsyncIterable<T>) => {
        let count = 0n;
        for await (const _value of values) {
          TaskContext.get().signal.throwIfAborted();
          count += 1n;
        }
        return [count];
      });
      const counts = await this.mapPartitions(countPartition).collect(options);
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
        let count = 0n;
        for await (const _value of values) {
          options.signal?.throwIfAborted();
          count += 1n;
        }
        return count;
      },
      undefined,
      options,
    );
    return counts.reduce((total, count) => total + count, 0n);
  }

  /** Returns an estimate after the timeout and an exact result when the job finishes. */
  countApprox(
    timeoutMs: number,
    confidence = 0.95,
    options: { readonly signal?: AbortSignal } = {},
  ): Promise<PartialResult<BoundedDouble>> {
    const counts = new Map<number, bigint>();
    let observed = 0n;
    const summarize = this.context.task(async function* (values: AsyncIterable<T>) {
      let count = 0n;
      for await (const _value of values) count += 1n;
      yield count;
    });
    return partialResult(timeoutMs, confidence, () => this.context._runJobWithResults(
      this.mapPartitions(summarize),
      async (_task, values) => {
        let count = 0n;
        for await (const value of values) count = value;
        return count;
      },
      (partitionId, count) => {
        counts.set(partitionId, count);
        observed += count;
      },
      options,
    ), () => boundedCount(observed, counts.size, this.numPartitions, confidence));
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
    const summarize = this.context.task(async function* (values: AsyncIterable<T>) {
      const groups = new Map<unknown, [T, bigint]>();
      for await (const value of values) {
        const key = structuralKey(value) ?? value;
        const entry = groups.get(key);
        if (entry === undefined) groups.set(key, [value, 1n]);
        else entry[1] += 1n;
      }
      yield [...groups.values()];
    }, keyDescriptor === undefined ? {} : { structuralKey: remoteFunctionCapture(keyDescriptor) });
    return partialResult(timeoutMs, confidence, () => this.context._runJobWithResults(
      this.mapPartitions(summarize),
      async (_task, values) => {
        let groups: [T, bigint][] = [];
        for await (const value of values) groups = value;
        return groups;
      },
      (_partitionId, groups) => {
        completed += 1;
        for (const [value, count] of groups) counts.set(value, (counts.get(value) ?? 0n) + count);
      },
      options,
    ), () => new Map(Array.from(counts, ([value, count]) =>
      [value, boundedCount(count, completed, this.numPartitions, confidence)] as const)));
  }

  /** Summarizes numeric values in one pass over the partitions. */
  async stats(this: RDD<number>, options: { readonly signal?: AbortSignal } = {}): Promise<StatCounter> {
    const summarize = this.context.task(numericPartitionStats);
    const partials = await this.mapPartitions(summarize).collect(options);
    const result = new StatCounter();
    for (const partial of partials) result._merge(partial);
    return result;
  }

  async sum(this: RDD<number>, options: { readonly signal?: AbortSignal } = {}): Promise<number> {
    return (await this.stats(options)).sum();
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
    let bounds: readonly number[];
    if (typeof buckets === 'number') {
      if (!Number.isSafeInteger(buckets) || buckets < 1 || buckets > 1_000_000) {
        throw invalidArgument('histogram() bucket count must be between 1 and 1000000');
      }
      const summary = await this.stats(options);
      if (summary.count() === 0n) return [[], []];
      const min = summary.min();
      const max = summary.max();
      if (!Number.isFinite(min) || !Number.isFinite(max)) {
        throw invalidArgument('histogram() requires finite values to calculate bucket bounds');
      }
      if (min === max) return [[min, max], [summary.count()]];
      bounds = Array.from({ length: buckets + 1 }, (_, index) =>
        index === buckets ? max : min * (1 - index / buckets) + max * (index / buckets));
    } else {
      bounds = [...buckets];
    }
    const generated = typeof buckets === 'number';
    if (bounds.length < 2 || bounds.some((bound, index) => !Number.isFinite(bound) ||
      (index > 0 && (generated ? bound < bounds[index - 1]! : bound <= bounds[index - 1]!)))) {
      throw invalidArgument('histogram() bounds must be finite and strictly increasing');
    }
    const countBuckets = this.context.task(async function* (values: AsyncIterable<number>) {
      const counts = Array<bigint>(bounds.length - 1).fill(0n);
      for await (const value of values) {
        if (typeof value !== 'number') throw new TypeError('Numeric actions require number values');
        if (Number.isNaN(value) || value < bounds[0]! || value > bounds[bounds.length - 1]!) continue;
        let low = 0;
        let high = bounds.length - 1;
        while (low + 1 < high) {
          const middle = Math.floor((low + high) / 2);
          if (value < bounds[middle]!) high = middle;
          else low = middle;
        }
        counts[low] = counts[low]! + 1n;
      }
      yield counts;
    }, { bounds });
    const partials = await this.mapPartitions(countBuckets).collect(options);
    const counts = Array<bigint>(bounds.length - 1).fill(0n);
    for (const partial of partials) {
      for (let index = 0; index < counts.length; index += 1) counts[index] = counts[index]! + partial[index]!;
    }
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
    return result;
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
    const orderedCompare = ascending
      ? compare
      : (left: T, right: T) => compare(right, left);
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
      const partialRDD = this.derive(
        'MapPartitionsRDD',
        this.numPartitions,
        [this],
        async function* (partitionId, evaluation) {
          const candidates: T[] = [];
          for await (const value of parent.computePartition(partitionId, evaluation)) {
            evaluation.signal.throwIfAborted();
            addOrderedCandidate(candidates, value, count, orderedCompare);
          }
          yield* sortValues(candidates, orderedCompare);
        },
        undefined,
        remotePlan,
      );
      const partials = await partialRDD.collect(options);
      const result: T[] = [];
      for (const partial of partials) {
        addOrderedCandidate(result, partial, count, orderedCompare);
      }
      return sortValues(result, orderedCompare);
    }
    const partials = await this.context.runJob(
      this,
      async (_task, values) => {
        const partitionRows: T[] = [];
        for await (const value of values) {
          options.signal?.throwIfAborted();
          addOrderedCandidate(partitionRows, value, count, orderedCompare);
        }
        return sortValues(partitionRows, orderedCompare);
      },
      undefined,
      options,
    );
    const result: T[] = [];
    for (const partial of partials) {
      for (const value of partial) {
        addOrderedCandidate(result, value, count, orderedCompare);
      }
    }
    return sortValues(result, orderedCompare);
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
      async (_task, values) => {
        const counts = new SparkKeyMap<T, bigint>();
        for await (const value of values) {
          options.signal?.throwIfAborted();
          counts.set(value, (counts.get(value) ?? 0n) + 1n);
        }
        return counts;
      },
      undefined,
      options,
    );
    const counts = new SparkKeyMap<T, bigint>();
    for (const partitionCounts of partialCounts) {
      for (const [value, count] of partitionCounts) {
        counts.set(value, (counts.get(value) ?? 0n) + count);
      }
    }
    return new Map(counts);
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
        async (_task, values) => {
          let hasValue = false;
          let accumulator: T | undefined;
          for await (const value of values) {
            options.signal?.throwIfAborted();
            accumulator = hasValue ? await reducer(accumulator as T, value) : value;
            hasValue = true;
          }
          return hasValue
            ? { hasValue, value: accumulator as T }
            : { hasValue };
        },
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
    return result as T;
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
        async (_task, values) => {
          let accumulator = cloneSeed(zeroValue);
          for await (const value of values) {
            options.signal?.throwIfAborted();
            accumulator = await sequence(accumulator, value);
          }
          return accumulator;
        },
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
    return result;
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
        async (_task, values) => {
          let accumulator = cloneSeed(zeroValue);
          for await (const value of values) {
            options.signal?.throwIfAborted();
            accumulator = await sequence(accumulator, value);
          }
          return accumulator;
        },
        undefined,
        options,
      )
      : await this.#remoteAggregatePartitions(
        zeroValue,
        sequence,
        sequenceDescriptor,
        options,
      );
    return combineTree([cloneSeed(zeroValue), ...partials], combine, depth);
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
        async (_task, values) => {
          let hasValue = false;
          let accumulator: T | undefined;
          for await (const value of values) {
            options.signal?.throwIfAborted();
            accumulator = hasValue
              ? await reducer(accumulator as T, value)
              : value;
            hasValue = true;
          }
          return hasValue
            ? { hasValue, value: accumulator as T }
            : { hasValue };
        },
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
    return combineTree(values, reducer, depth);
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
      async (_task, values) => {
        for await (const value of values) {
          options.signal?.throwIfAborted();
          await action(value);
        }
      },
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
    const target = resolve(path);
    await mkdir(dirname(target), { recursive: true });
    await mkdir(target);
    try {
      await this.context.runJob(
        this,
        async (taskContext, values) => {
          const width = Math.max(5, String(this.numPartitions - 1).length);
          const fileName = `part-${String(taskContext.partitionId).padStart(width, '0')}`;
          const outputPath = join(target, fileName);
          const temporaryPath = join(
            target,
            `.${fileName}.attempt-${taskContext.attemptNumber}.tmp`,
          );
          let output: Awaited<ReturnType<typeof open>> | undefined;
          try {
            output = await open(temporaryPath, 'wx');
            let lines: string[] = [];
            let bufferedBytes = 0;
            let rows = 0;
            const flush = async (): Promise<void> => {
              if (lines.length === 0) return;
              await output!.writeFile(lines.join(''), {
                encoding: 'utf8',
                signal: taskContext.signal,
              });
              lines = [];
              bufferedBytes = 0;
            };
            for await (const value of values) {
              if ((rows++ & 255) === 0) taskContext.signal.throwIfAborted();
              const line = options.stringify
                ? options.stringify(value)
                : formatTextValue(value);
              const text = `${line}\n`;
              lines.push(text);
              bufferedBytes += Buffer.byteLength(text);
              if (bufferedBytes >= 64 * 1024) await flush();
            }
            await flush();
            await output.close();
            output = undefined;
            await rm(outputPath, { force: true });
            await rename(temporaryPath, outputPath);
          } finally {
            try {
              await output?.close();
            } finally {
              await rm(temporaryPath, { force: true });
            }
          }
        },
        undefined,
        options,
      );
      await writeFile(join(target, '_SUCCESS'), '', { flag: 'wx' });
    } catch (error) {
      await rm(target, { recursive: true, force: true });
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

  /** @internal */
  async _remotePlanFor(
    partitionId: number,
    evaluation: EvaluationContext,
    useMaterializedData = true,
  ): Promise<RemoteRDDPlan | undefined> {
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
  async *computePartition(
    partitionId: number,
    evaluation: EvaluationContext,
  ): AsyncGenerator<T, void, unknown> {
    if (!Number.isSafeInteger(partitionId) ||
      partitionId < 0 || partitionId >= this.numPartitions) {
      throw invalidArgument(`Partition ${partitionId} is outside RDD ${this.id}`);
    }
    evaluation.signal.throwIfAborted();
    this.#hasBeenEvaluated = true;
    const rdd = this;
    const sparkContext = this.context;
    const remoteCompute: PartitionCompute<T> = async function* (index, context) {
      const plan = await rdd._remotePlanFor(index, context, false);
      if (plan === undefined) {
        throw new SparkError('UNSUPPORTED_OPERATION', 'Remote task source is unavailable');
      }
      const taskContext = TaskContext.getOptional();
      const rows = await sparkContext._runRemotePartition<T>(
        INTERNAL_FACTORY_TOKEN,
        plan,
        {
          jobId: context.jobId,
          stageId: taskContext?.stageId ?? 0,
          partitionId: index,
          attemptNumber: taskContext?.attemptNumber ?? 0,
          signal: context.signal,
        },
      );
      yield* rows;
    };
    const partitionCompute: PartitionCompute<T> = this.#checkpointDirectory !== undefined
      ? (index: number, context: EvaluationContext) =>
        readCheckpointPartition<T>(
          this.#checkpointDirectory!,
          this.numPartitions,
          index,
          context.signal,
        )
      : this.#remotePlan !== undefined && this.context.isRemote
        ? remoteCompute
        : this.#compute;
    const compute: PartitionCompute<T> = this.#lineageDepth > 0 && this.#lineageDepth % 64 === 0
      ? (index, context) => breakLineageStack(partitionCompute(index, context))
      : partitionCompute;
    if (!this.#shouldCache) {
      yield* compute(partitionId, evaluation);
      return;
    }
    if (this.#diskCache !== undefined) {
      yield* await this.#diskCache.get(partitionId, evaluation, () => compute(partitionId, evaluation));
      return;
    }

    for (;;) {
      evaluation.signal.throwIfAborted();
      if (!this.#shouldCache) {
        yield* compute(partitionId, evaluation);
        return;
      }
      let cached = this.#cachedPartitions.get(partitionId);
      if (cached === undefined) {
        const result = waitWithSignal(
          collectAsync(compute(partitionId, evaluation), evaluation.signal),
          evaluation.signal,
        );
        cached = {
          result,
          signal: evaluation.signal,
          owner: evaluation.currentTaskOwner(),
        };
        this.#cachedPartitions.set(partitionId, cached);
        const entry = cached;
        void result.catch(() => {
          if (this.#cachedPartitions.get(partitionId) === entry) {
            this.#cachedPartitions.delete(partitionId);
          }
        });
      }
      let rows: readonly T[];
      try {
        const pending = waitWithSignal(cached.result, evaluation.signal);
        rows = await evaluation.waitFor(pending, cached.owner);
      } catch (error) {
        evaluation.signal.throwIfAborted();
        if (cached.signal === evaluation.signal) throw error;
        if (this.#cachedPartitions.get(partitionId) === cached) {
          this.#cachedPartitions.delete(partitionId);
        }
        continue;
      }
      evaluation.signal.throwIfAborted();
      yield* rows;
      return;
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
  withReplacement: boolean,
  count: number,
  seed: number,
): (readonly (readonly [bigint, number])[])[] {
  const totalCount = partitionCounts.reduce((total, value) => total + value, 0n);
  const selections = Array.from(
    { length: partitionCounts.length },
    () => [] as (readonly [bigint, number])[],
  );
  if (totalCount === 0n) return selections;

  const random = seededRandom(seed, 0);
  let selectedPositions: bigint[];
  if (withReplacement) {
    const selectedCounts = new Map<bigint, number>();
    for (let sample = 0; sample < count; sample += 1) {
      const position = randomBelow(random, totalCount);
      selectedCounts.set(position, (selectedCounts.get(position) ?? 0) + 1);
    }
    selectedPositions = [];
    for (const [position, copies] of [...selectedCounts]
      .sort(([left], [right]) => left < right ? -1 : left > right ? 1 : 0)) {
      for (let copy = 0; copy < copies; copy += 1) selectedPositions.push(position);
    }
  } else {
    selectedPositions = [];
    let seen = 0n;
    for (let position = 0n; position < totalCount; position += 1n) {
      seen += 1n;
      if (selectedPositions.length < count) {
        selectedPositions.push(position);
      } else {
        const target = randomBelow(random, seen);
        if (target < BigInt(count)) selectedPositions[Number(target)] = position;
      }
    }
  }

  for (let index = selectedPositions.length - 1; index > 0; index -= 1) {
    const target = randomIndex(random, index + 1);
    [selectedPositions[index], selectedPositions[target]] = [
      selectedPositions[target]!,
      selectedPositions[index]!,
    ];
  }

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

function createRemotePairInputPlanProvider(
  left: RDD<unknown>,
  right: RDD<unknown>,
  kind: 'zip' | 'zipPartitions',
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
    if (kind === 'zip') {
      return {
        source: { kind: 'zip', ...sourceFields },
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

async function* breakLineageStack<T>(values: AsyncIterable<T>): AsyncGenerator<T, void, unknown> {
  const iterator = values[Symbol.asyncIterator]();
  let finished = false;
  try {
    for (;;) {
      // Bound synchronous iterator delegation in long chains of transformations.
      await Promise.resolve();
      const next = await iterator.next();
      if (next.done) {
        finished = true;
        return;
      }
      yield next.value;
    }
  } finally {
    if (!finished) {
      await Promise.resolve();
      await iterator.return?.();
    }
  }
}

function cloneSeed<T>(seed: T): T {
  if (seed === undefined || seed === null || typeof seed !== 'object') return seed;
  return copyLocalAccumulator(seed);
}

function addOrderedCandidate<T>(
  heap: T[],
  value: T,
  limit: number,
  compare: (left: T, right: T) => number,
): void {
  if (heap.length < limit) {
    heap.push(value);
    let index = heap.length - 1;
    while (index > 0) {
      const parent = Math.floor((index - 1) / 2);
      if (compare(heap[index] as T, heap[parent] as T) <= 0) break;
      [heap[parent], heap[index]] = [heap[index] as T, heap[parent] as T];
      index = parent;
    }
    return;
  }

  if (compare(value, heap[0] as T) >= 0) return;
  heap[0] = value;
  let parent = 0;
  for (;;) {
    const left = parent * 2 + 1;
    if (left >= heap.length) return;
    const right = left + 1;
    const worse = right < heap.length &&
        compare(heap[left] as T, heap[right] as T) < 0
      ? right
      : left;
    if (compare(heap[worse] as T, heap[parent] as T) <= 0) return;
    [heap[parent], heap[worse]] = [heap[worse] as T, heap[parent] as T];
    parent = worse;
  }
}

function formatTextValue(value: unknown): string {
  if (value === null || value === undefined) return 'null';
  if (typeof value === 'string') return value;
  return String(value);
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
