import { randomUUID } from 'node:crypto';
import { deserialize, serialize } from 'node:v8';
import { invalidArgument, SparkError } from './errors.js';
import { SparkKeyMap } from './key-map.js';
import { hashStructuralKey, structuralKey } from './structural-key.js';
import { compareValues as compareKeys } from './ordering.js';
import {
  iterate,
  isPromiseLike,
  TaskContext,
  taskCheckpoint,
  type MaybePromise,
  type SyncOrAsyncIterable,
} from './execution.js';
import {
  poissonSample,
  randomIndex,
  randomBelow,
  seededRandom,
  validateSampleFraction,
} from './sampling.js';
import { INTERNAL_FACTORY_TOKEN, isInternalFactoryToken } from './internal.js';
import { none } from './option.js';
import type { Option } from './option.js';
import {
  createRemoteFunction,
  getRemoteTaskDescriptor,
  remoteFunctionCapture,
} from './remote.js';
import type {
  RemoteCombineByKeyDescriptor,
  RemoteMapSideCombineDescriptor,
  RemoteSampleByKeyExactSelection,
  RemoteRDDPlanProvider,
} from './remote.js';
import type { SparkContext } from './context.js';
import {
  ShuffleBlockStore,
  type ShuffleBlockAddress,
  type ShuffleBlockSlice,
} from './shuffle-store.js';
import { RDD, type RDDOptions } from './rdd.js';
import { parseMemoryLimitBytes } from './memory.js';
import { copyLocalAccumulator, copyShuffleValue } from './shuffle-value.js';
import type { BoundedDouble, PartialResult } from './partial-result.js';

export type Pair<K, V> = readonly [K, V];
export type KeyPartitioner<K> = (key: K, numPartitions: number) => number;

/** Describes how keys are assigned to partitions. */
export interface Partitioner<K> {
  readonly numPartitions: number;
  getPartition(key: K): number;
  equals(other: Partitioner<K>): boolean;
}

/** Partitions keys using the runtime's structural hash. */
export class HashPartitioner<K = unknown> implements Partitioner<K> {
  constructor(readonly numPartitions: number) {
    validatePartitionCount(numPartitions);
  }

  getPartition(key: K): number { return defaultPartition(key, this.numPartitions); }

  equals(other: Partitioner<K>): boolean {
    return other instanceof HashPartitioner && other.numPartitions === this.numPartitions &&
      other.getPartition === this.getPartition;
  }
}

class FunctionPartitioner<K> implements Partitioner<K> {
  constructor(readonly numPartitions: number, readonly partition: KeyPartitioner<K>) {}

  getPartition(key: K): number {
    const target = this.partition(key, this.numPartitions);
    validateTargetPartition(target, this.numPartitions);
    return target;
  }

  equals(other: Partitioner<K>): boolean {
    return other instanceof FunctionPartitioner && other.numPartitions === this.numPartitions &&
      other.partition === this.partition;
  }
}

function keyPartitioner<K>(numPartitions: number, partition: KeyPartitioner<K>): Partitioner<K> {
  return partition === defaultPartition
    ? new HashPartitioner<K>(numPartitions)
    : new FunctionPartitioner(numPartitions, partition);
}

type PairRDDOptions<K, V> = RDDOptions<Pair<K, V>> & { readonly partitioner?: Partitioner<K> };

interface CombineByKeyMapOutput<K, C> {
  readonly maps: ReadonlyMap<number, SparkKeyMap<K, C>>;
  readonly spills: ReadonlyMap<number, readonly ShuffleBlockSlice[]>;
}

const spillBatchEntryLimit = 8_192;

/** A partitioned RDD of key-value pairs with shuffle-aware operations. */
export class PairRDD<K, V> extends RDD<Pair<K, V>> {
  readonly partitioner: Partitioner<K> | null;

  /** @internal */
  static _createPair<K, V>(
    token: symbol,
    options: PairRDDOptions<K, V>,
  ): PairRDD<K, V> {
    if (!isInternalFactoryToken(token)) {
      throw invalidArgument('Pair RDD instances must be created by SparkContext');
    }
    return new PairRDD(token, options);
  }

  protected constructor(token: symbol, options: unknown) {
    super(token, options);
    this.partitioner = (options as PairRDDOptions<K, V>).partitioner ?? null;
  }

  // Preserve pair operations for transformations that keep the element type.
  override filter(predicate: (value: Pair<K, V>) => MaybePromise<boolean>): PairRDD<K, V> {
    return this.#asPairs(super.filter(predicate), true);
  }

  override union(other: RDD<Pair<K, V>>): PairRDD<K, V> {
    return this.#asPairs(super.union(other));
  }

  override distinct(numPartitions = Math.max(1, this.numPartitions)): PairRDD<K, V> {
    return this.#asPairs(super.distinct(numPartitions));
  }

  override coalesce(numPartitions: number): PairRDD<K, V> {
    return this.#asPairs(super.coalesce(numPartitions), numPartitions >= this.numPartitions);
  }

  override repartition(numPartitions: number): PairRDD<K, V> {
    return this.#asPairs(super.repartition(numPartitions));
  }

  override sample(withReplacement: boolean, fraction: number, seed = Date.now()): PairRDD<K, V> {
    return this.#asPairs(super.sample(withReplacement, fraction, seed), true);
  }

  override randomSplit(weights: readonly number[], seed = Date.now()): readonly PairRDD<K, V>[] {
    return super.randomSplit(weights, seed).map((rdd) => this.#asPairs(rdd, true));
  }

  override subtract(
    other: RDD<Pair<K, V>>, numPartitions = Math.max(1, this.numPartitions),
  ): PairRDD<K, V> {
    return this.#asPairs(super.subtract(other, numPartitions));
  }

  override intersection(
    other: RDD<Pair<K, V>>, numPartitions = Math.max(1, this.numPartitions),
  ): PairRDD<K, V> {
    return this.#asPairs(super.intersection(other, numPartitions));
  }

  override sortBy<U>(
    keyOf: (value: Pair<K, V>) => MaybePromise<U>,
    ascending = true,
    numPartitions = Math.max(1, this.numPartitions),
    compare: (left: U, right: U) => number = compareKeys,
  ): PairRDD<K, V> {
    return this.#asPairs(super.sortBy(keyOf, ascending, numPartitions, compare));
  }

  #asPairs(rdd: RDD<Pair<K, V>>, preservePartitioner = false): PairRDD<K, V> {
    const remotePlan: RemoteRDDPlanProvider | undefined = this.context.isRemote
      ? async (partitionId, evaluation) => {
          const plan = await rdd._remotePlanFor(partitionId, evaluation);
          if (plan === undefined) {
            throw new SparkError('UNSUPPORTED_OPERATION', 'Remote pair input has no worker plan');
          }
          return plan;
        }
      : undefined;
    return this.context._createPairRDD(INTERNAL_FACTORY_TOKEN, {
      name: rdd.name,
      numPartitions: rdd.numPartitions,
      dependencies: [{ rdd: rdd as RDD<unknown>, kind: 'narrow' }],
      computePartition: (partitionId, evaluation) => rdd.computePartition(partitionId, evaluation),
      ...(preservePartitioner && this.partitioner !== null ? { partitioner: this.partitioner } : {}),
      ...(remotePlan === undefined ? {} : { remotePlan }),
    });
  }

  keys(): RDD<K> {
    const parent = this;
    const remotePlan = this.withRemoteOperation('keys');
    return this.context._createRDD(
      INTERNAL_FACTORY_TOKEN,
      'MapPartitionsRDD',
      this.numPartitions,
      [{ rdd: this as RDD<unknown>, kind: 'narrow' }],
      async function* (partitionId, evaluation) {
        for await (const [key] of parent.computePartition(partitionId, evaluation)) {
          yield key;
        }
      },
      remotePlan,
    );
  }

  values(): RDD<V> {
    const parent = this;
    const remotePlan = this.withRemoteOperation('values');
    return this.context._createRDD(
      INTERNAL_FACTORY_TOKEN,
      'MapPartitionsRDD',
      this.numPartitions,
      [{ rdd: this as RDD<unknown>, kind: 'narrow' }],
      async function* (partitionId, evaluation) {
        for await (const [, value] of parent.computePartition(partitionId, evaluation)) {
          yield value;
        }
      },
      remotePlan,
    );
  }

  /** Estimates counts for observed keys and provides the final exact counts. */
  countByKeyApprox(
    timeoutMs: number,
    confidence = 0.95,
    options: { readonly signal?: AbortSignal } = {},
  ): Promise<PartialResult<ReadonlyMap<K, BoundedDouble>>> {
    return this.keys().countByValueApprox(timeoutMs, confidence, options);
  }

  mapValues<U>(mapper: (value: V) => MaybePromise<U>): PairRDD<K, U> {
    const parent = this;
    const remotePlan = this.withRemoteOperation('mapValues', mapper);
    return this.context._createPairRDD(INTERNAL_FACTORY_TOKEN, {
      name: 'MapPartitionsRDD',
      numPartitions: this.numPartitions,
      ...(this.partitioner === null ? {} : { partitioner: this.partitioner }),
      dependencies: [{ rdd: this as RDD<unknown>, kind: 'narrow' }],
      computePartition: async function* (partitionId, evaluation) {
        let rows = 0;
        for await (const [key, value] of parent.computePartition(partitionId, evaluation)) {
          const checkpoint = taskCheckpoint(evaluation.signal, rows++);
          if (checkpoint !== undefined) await checkpoint;
          yield [key, await mapper(value)] as const;
        }
      },
      ...(remotePlan === undefined ? {} : { remotePlan }),
    });
  }

  flatMapValues<U>(
    mapper: (value: V) => MaybePromise<SyncOrAsyncIterable<U>>,
  ): PairRDD<K, U> {
    const parent = this;
    const remotePlan = this.withRemoteOperation('flatMapValues', mapper);
    return this.context._createPairRDD(INTERNAL_FACTORY_TOKEN, {
      name: 'MapPartitionsRDD',
      numPartitions: this.numPartitions,
      ...(this.partitioner === null ? {} : { partitioner: this.partitioner }),
      dependencies: [{ rdd: this as RDD<unknown>, kind: 'narrow' }],
      computePartition: async function* (partitionId, evaluation) {
        let rows = 0;
        for await (const [key, value] of parent.computePartition(partitionId, evaluation)) {
          const checkpoint = taskCheckpoint(evaluation.signal, rows++);
          if (checkpoint !== undefined) await checkpoint;
          for await (const mapped of iterate(await mapper(value))) {
            yield [key, mapped] as const;
          }
        }
      },
      ...(remotePlan === undefined ? {} : { remotePlan }),
    });
  }

  sampleByKey(
    withReplacement: boolean,
    fractions: ReadonlyMap<K, number>,
    seed = Date.now(),
  ): PairRDD<K, V> {
    validateSampleSeed(seed, 'sampleByKey()');
    const rates = copySampleFractions(withReplacement, fractions, 'sampleByKey()');

    const source = this;
    const remoteFractions = [...rates].map(([key, fraction]) => [key, fraction] as const);
    const remotePlan: RemoteRDDPlanProvider | undefined = this.context.isRemote
      ? async (partitionId, evaluation) => {
          const plan = await source._remotePlanFor(partitionId, evaluation);
          if (plan === undefined) {
            throw invalidArgument('Remote sampleByKey input has no worker plan');
          }
          return {
            ...plan,
            operations: [
              ...plan.operations,
              { kind: 'sampleByKey', withReplacement, seed, fractions: remoteFractions },
            ],
          };
        }
      : undefined;
    return this.context._createPairRDD(INTERNAL_FACTORY_TOKEN, {
      name: 'MapPartitionsRDD',
      numPartitions: this.numPartitions,
      ...(this.partitioner === null ? {} : { partitioner: this.partitioner }),
      dependencies: [{ rdd: this as RDD<unknown>, kind: 'narrow' }],
      computePartition: async function* (partitionId, evaluation) {
        const random = seededRandom(seed, partitionId);
        for await (const pair of source.computePartition(partitionId, evaluation)) {
          evaluation.signal.throwIfAborted();
          const fraction = rates.get(pair[0]) ?? 0;
          const copies = withReplacement
            ? poissonSample(fraction, random)
            : random() < fraction ? 1 : 0;
          for (let copy = 0; copy < copies; copy += 1) yield pair;
        }
      },
      ...(remotePlan === undefined ? {} : { remotePlan }),
    });
  }

  sampleByKeyExact(
    withReplacement: boolean,
    fractions: ReadonlyMap<K, number>,
    seed = Date.now(),
  ): PairRDD<K, V> {
    validateSampleSeed(seed, 'sampleByKeyExact()');
    const rates = copySampleFractions(withReplacement, fractions, 'sampleByKeyExact()');
    const source = this;
    const sampleKey = Symbol('sampleByKeyExact');
    let remotePlan: RemoteRDDPlanProvider | undefined;
    if (this.context.isRemote) {
      const countsPlan: RemoteRDDPlanProvider = async (partitionId, evaluation) => {
        const plan = await source._remotePlanFor(partitionId, evaluation);
        if (plan === undefined) {
          throw invalidArgument('Remote sampleByKeyExact input has no worker plan');
        }
        return {
          ...plan,
          operations: [...plan.operations, { kind: 'sampleByKeyExactCounts' }],
        };
      };
      const counts = this.context._createRDD<readonly Pair<K, bigint>[]>(
        INTERNAL_FACTORY_TOKEN,
        'SampleByKeyCountsRDD',
        source.numPartitions,
        [{ rdd: source as RDD<unknown>, kind: 'narrow' }],
        async function* (partitionId, evaluation) {
          const grouped = new SparkKeyMap<K, bigint>();
          for await (const [key] of source.computePartition(partitionId, evaluation)) {
            evaluation.signal.throwIfAborted();
            grouped.set(key, (grouped.get(key) ?? 0n) + 1n);
          }
          yield [...grouped];
        },
        countsPlan,
      );
      remotePlan = async (partitionId, evaluation) => {
        const selectionsByPartition = await evaluation.getOrCreate(sampleKey, async () => {
          const partitionCounts = await counts.collect({ signal: evaluation.signal });
          return createExactSampleSelections(
            partitionCounts,
            rates,
            withReplacement,
            seed,
            source.numPartitions,
          );
        });
        const plan = await source._remotePlanFor(partitionId, evaluation);
        if (plan === undefined) {
          throw invalidArgument('Remote sampleByKeyExact input has no worker plan');
        }
        return {
          ...plan,
          operations: [
            ...plan.operations,
            {
              kind: 'sampleByKeyExact',
              selections: selectionsByPartition[partitionId]!,
            },
          ],
        };
      };
    }
    return this.context._createPairRDD(INTERNAL_FACTORY_TOKEN, {
      name: 'ShuffledRDD',
      numPartitions: source.numPartitions,
      ...(this.partitioner === null ? {} : { partitioner: this.partitioner }),
      dependencies: [{ rdd: source as RDD<unknown>, kind: 'shuffle' }],
      ...(remotePlan === undefined ? {} : { remotePlan }),
      computePartition: async function* (partitionId, evaluation) {
        const output = await evaluation.getOrCreate(sampleKey, async () => {
          const buckets = Array.from(
            { length: source.numPartitions },
            () => [] as Pair<K, V>[],
          );
          const groups = new SparkKeyMap<
            K,
            { readonly pair: Pair<K, V>; readonly partitionId: number }[]
          >();
          const input = await evaluation.collectPartitions(source);
          for (let inputPartition = 0; inputPartition < input.length; inputPartition += 1) {
            for (const pair of input[inputPartition]!) {
              evaluation.signal.throwIfAborted();
              let group = groups.get(pair[0]);
              if (group === undefined) {
                group = [];
                groups.set(pair[0], group);
              }
              group.push({ pair, partitionId: inputPartition });
            }
          }

          let stratum = 0;
          for (const [key, values] of groups) {
            const fraction = rates.get(key) ?? 0;
            const sampleCount = Math.ceil(values.length * fraction);
            if (!Number.isSafeInteger(sampleCount)) {
              throw invalidArgument(
                'sampleByKeyExact() sample count exceeds the safe integer range',
              );
            }
            const random = seededRandom(seed, stratum);
            stratum += 1;
            if (withReplacement) {
              for (let index = 0; index < sampleCount; index += 1) {
                const selected = values[randomIndex(random, values.length)]!;
                buckets[selected.partitionId]!.push(selected.pair);
              }
            } else {
              for (let index = 0; index < sampleCount; index += 1) {
                const selected = index + randomIndex(random, values.length - index);
                [values[index], values[selected]] = [values[selected]!, values[index]!];
                const chosen = values[index]!;
                buckets[chosen.partitionId]!.push(chosen.pair);
              }
            }
          }
          return buckets;
        });
        for (const pair of output[partitionId] ?? []) yield copyShuffleValue(pair);
      },
    });
  }

  partitionBy(
    partitions: number | Partitioner<K>,
    partitioner: KeyPartitioner<K> = defaultPartition,
  ): PairRDD<K, V> {
    const supplied = typeof partitions === 'number' ? undefined : partitions;
    if (typeof partitions !== 'number' && (supplied === null || typeof supplied !== 'object' ||
      typeof supplied.getPartition !== 'function' || typeof supplied.equals !== 'function' ||
      partitioner !== defaultPartition)) {
      throw invalidArgument('partitionBy() requires a valid partitioner');
    }
    const numPartitions = typeof partitions === 'number' ? partitions : partitions.numPartitions;
    validatePartitionCount(numPartitions);
    const outputPartitioner = supplied ?? keyPartitioner(numPartitions, partitioner);
    const assign = supplied === undefined ? partitioner :
      (key: K): number => supplied.getPartition(key);
    if (this.partitioner?.equals(outputPartitioner)) return this;
    const source = this;
    const shuffleKey = Symbol('partitionBy');
    let remotePlan: RemoteRDDPlanProvider | undefined;
    if (this.context.isRemote) {
      const defaultHash = supplied instanceof HashPartitioner &&
        supplied.getPartition === HashPartitioner.prototype.getPartition;
      const remotePartitioner = supplied === undefined
        ? partitioner === defaultPartition ? undefined : getRemoteTaskDescriptor(partitioner)
        : defaultHash ? undefined : getRemoteTaskDescriptor(supplied.getPartition);
      if ((supplied === undefined ? partitioner !== defaultPartition : !defaultHash) &&
        remotePartitioner === undefined) {
        throw invalidArgument(
          'Wrap custom remote partitioners with SparkContext.task() and provide explicit captures',
        );
      }
      remotePlan = this.context._remoteShufflePlanProvider(
        this as RDD<unknown>,
        numPartitions,
        remotePartitioner,
      );
    }
    return this.context._createPairRDD(INTERNAL_FACTORY_TOKEN, {
      name: 'ShuffledRDD',
      numPartitions,
      partitioner: outputPartitioner,
      dependencies: [{ rdd: this as RDD<unknown>, kind: 'shuffle' }],
      computePartition: async function* (partitionId, evaluation) {
        const output = await evaluation.getOrCreate(shuffleKey, async () => {
          const localOutputs = await evaluation.runPartitions(
            source,
            async (_parentPartition, values) => {
              const local = emptyBuckets<K, V>(numPartitions);
              for await (const pair of values) {
                evaluation.signal.throwIfAborted();
                const target = assign(pair[0], numPartitions);
                validateTargetPartition(target, numPartitions);
                local[target]!.push(pair);
              }
              return local;
            },
          );
          const buckets = emptyBuckets<K, V>(numPartitions);
          for (const local of localOutputs) {
            for (let target = 0; target < numPartitions; target += 1) {
              for (const pair of local[target]!) buckets[target]!.push(pair);
            }
          }
          return buckets;
        });
        for (const pair of output[partitionId] ?? []) yield copyShuffleValue(pair);
      },
      ...(remotePlan === undefined ? {} : { remotePlan }),
    });
  }

  reduceByKey(
    reducer: (left: V, right: V) => MaybePromise<V>,
    numPartitions = Math.max(1, this.numPartitions),
  ): PairRDD<K, V> {
    const createCombiner = this.context.isRemote
      ? this.context.task((value: V) => value)
      : (value: V) => value;
    return this.combineByKey(
      createCombiner,
      reducer,
      reducer,
      numPartitions,
    );
  }

  groupByKey(numPartitions = Math.max(1, this.numPartitions)): PairRDD<K, readonly V[]> {
    const createCombiner = taskIfRemote(this.context, (value: V) => [value]);
    const mergeValue = taskIfRemote(this.context, (values: V[], value: V) => {
      values.push(value);
      return values;
    });
    const mergeCombiners = taskIfRemote(this.context, (left: V[], right: V[]) => {
      for (const value of right) left.push(value);
      return left;
    });
    return this.combineByKey(
      createCombiner,
      mergeValue,
      mergeCombiners,
      numPartitions,
    );
  }

  aggregateByKey<U>(
    zeroValue: U,
    sequence: (accumulator: U, value: V) => MaybePromise<U>,
    combine: (left: U, right: U) => MaybePromise<U>,
    numPartitions = Math.max(1, this.numPartitions),
    partitioner: KeyPartitioner<K> = defaultPartition,
  ): PairRDD<K, U> {
    if (this.context.isRemote) copyShuffleValue(zeroValue);
    const createCombiner = (value: V) => sequence(
      zeroValue === null || typeof zeroValue !== 'object'
        ? zeroValue
        : structuredClone(zeroValue),
      value,
    );
    const localCreateCombiner = (value: V) => sequence(copyLocalAccumulator(zeroValue), value);
    const sequenceDescriptor = this.context.isRemote
      ? getRemoteTaskDescriptor(sequence)
      : undefined;
    const remoteCreateCombiner = sequenceDescriptor === undefined
      ? this.context.isRemote ? createCombiner : localCreateCombiner
      : this.context.task(createCombiner, {
          zeroValue,
          sequence: remoteFunctionCapture(sequenceDescriptor),
        });
    return this.#combineByKey(
      remoteCreateCombiner,
      sequence,
      combine,
      numPartitions,
      partitioner,
      !this.context.isRemote,
    );
  }

  foldByKey(
    zeroValue: V,
    reducer: (left: V, right: V) => MaybePromise<V>,
    numPartitions = Math.max(1, this.numPartitions),
  ): PairRDD<K, V> {
    return this.aggregateByKey(zeroValue, reducer, reducer, numPartitions);
  }

  combineByKey<C>(
    createCombiner: (value: V) => MaybePromise<C>,
    mergeValue: (combiner: C, value: V) => MaybePromise<C>,
    mergeCombiners: (left: C, right: C) => MaybePromise<C>,
    numPartitions = Math.max(1, this.numPartitions),
    partitioner: KeyPartitioner<K> = defaultPartition,
  ): PairRDD<K, C> {
    return this.#combineByKey(createCombiner, mergeValue, mergeCombiners, numPartitions, partitioner, false);
  }

  #combineByKey<C>(
    createCombiner: (value: V) => MaybePromise<C>,
    mergeValue: (combiner: C, value: V) => MaybePromise<C>,
    mergeCombiners: (left: C, right: C) => MaybePromise<C>,
    numPartitions: number,
    partitioner: KeyPartitioner<K>,
    preserveLocalClasses: boolean,
  ): PairRDD<K, C> {
    validatePartitionCount(numPartitions);
    const source = this;
    const shuffleKey = Symbol('combineByKeyMapOutputs');
    const spillStoreKey = Symbol('combineByKeySpillStore');
    const context = this.context;
    let remotePlan: RemoteRDDPlanProvider | undefined;
    if (context.isRemote) {
      const createDescriptor = getRemoteTaskDescriptor(createCombiner);
      const mergeValueDescriptor = getRemoteTaskDescriptor(mergeValue);
      const mergeCombinersDescriptor = getRemoteTaskDescriptor(mergeCombiners);
      const partitionerDescriptor = partitioner === defaultPartition
        ? undefined
        : getRemoteTaskDescriptor(partitioner);
      if (createDescriptor !== undefined && mergeValueDescriptor !== undefined &&
        mergeCombinersDescriptor !== undefined &&
        (partitioner === defaultPartition || partitionerDescriptor !== undefined)) {
        const mapSideCombine: RemoteMapSideCombineDescriptor = {
          createCombiner: createDescriptor,
          mergeValue: mergeValueDescriptor,
        };
        const combineOperation: RemoteCombineByKeyDescriptor = {
          mergeCombiners: mergeCombinersDescriptor,
        };
        const shufflePlan = context._remoteShufflePlanProvider(
          this as RDD<unknown>,
          numPartitions,
          partitionerDescriptor,
          'pairs',
          mapSideCombine,
        );
        remotePlan = async (partitionId, evaluation) => {
          const plan = await shufflePlan(partitionId, evaluation);
          return {
            ...plan,
            operations: [
              ...plan.operations,
              { kind: 'combineByKey', combineByKey: combineOperation },
            ],
          };
        };
      }
    }
    return context._createPairRDD(INTERNAL_FACTORY_TOKEN, {
      name: 'ShuffledRDD',
      numPartitions,
      partitioner: keyPartitioner(numPartitions, partitioner),
      dependencies: [{ rdd: this as RDD<unknown>, kind: 'shuffle' }],
      computePartition: async function* (partitionId, evaluation) {
        const getSpillStore = async (): Promise<ShuffleBlockStore> =>
          evaluation.getOrCreate(spillStoreKey, async () => {
            const store = await ShuffleBlockStore.create(
              context.conf.get('spark.local.dir'),
            );
            evaluation.registerCleanup(store, () => store.close());
            return store;
          });
        const mapOutputs = await evaluation.getOrCreate(shuffleKey, async () => {
          const memoryLimitBytes = parseMemoryLimitBytes(
            context.conf.get('spark.memory.limit'),
          );
          const taskMemoryLimitBytes = memoryLimitBytes === undefined
            ? undefined
            : Math.max(1, Math.floor(memoryLimitBytes / context.defaultParallelism));
          const localMapsByPartition = await evaluation.runPartitions(
            source,
            async (inputPartition, values): Promise<CombineByKeyMapOutput<K, C>> => {
              let localMaps = new Map<number, SparkKeyMap<K, C>>();
              let localSizes = new Map<number, SparkKeyMap<K, number>>();
              const spills = new Map<number, ShuffleBlockSlice[]>();
              let spillNumber = 0;
              let currentBytes = 0;
              const flushMaps = async (): Promise<void> => {
                if (currentBytes === 0 || taskMemoryLimitBytes === undefined) return;
                const store = await getSpillStore();
                const address: ShuffleBlockAddress = {
                  contextId: String(evaluation.jobId),
                  shuffleId: String(source.id),
                  mapPartitionId: inputPartition,
                  attemptNumber: spillNumber,
                  reducePartitionId: 0,
                };
                const targetsBySlice: number[] = [];
                function* serializeLocalParts(): IterableIterator<Uint8Array> {
                  for (const [target, group] of localMaps) {
                    let batch: Pair<K, C>[] = [];
                    for (const [key, value] of group) {
                      batch.push([key, preserveLocalClasses ? copyShuffleValue(value) : value]);
                      if (batch.length >= spillBatchEntryLimit) {
                        evaluation.signal.throwIfAborted();
                        targetsBySlice.push(target);
                        yield serializeForSpill(batch);
                        batch = [];
                      }
                    }
                    if (batch.length > 0) {
                      evaluation.signal.throwIfAborted();
                      targetsBySlice.push(target);
                      yield serializeForSpill(batch);
                    }
                  }
                }
                const storeSlices = await store.writeParts(address, serializeLocalParts());
                for (let index = 0; index < targetsBySlice.length; index += 1) {
                  const target = targetsBySlice[index]!;
                  const blockSlice = storeSlices[index]!;
                  let targetSpills = spills.get(target);
                  if (targetSpills === undefined) {
                    targetSpills = [];
                    spills.set(target, targetSpills);
                  }
                  targetSpills.push({ address, ...blockSlice });
                }
                spillNumber += 1;
                currentBytes = 0;
                localMaps = new Map();
                localSizes = new Map();
              };
              for await (const [key, value] of values) {
                evaluation.signal.throwIfAborted();
                const target = partitioner(key, numPartitions);
                validateTargetPartition(target, numPartitions);
                let group = localMaps.get(target);
                if (group === undefined) {
                  group = new SparkKeyMap<K, C>();
                  localMaps.set(target, group);
                }
                let sizes = localSizes.get(target);
                if (taskMemoryLimitBytes !== undefined && sizes === undefined) {
                  sizes = new SparkKeyMap<K, number>();
                  localSizes.set(target, sizes);
                }
                const pending = group.has(key)
                  ? mergeValue(group.get(key) as C, value)
                  : createCombiner(value);
                const combiner = isPromiseLike(pending) ? await pending : pending;
                group.set(key, combiner);
                if (taskMemoryLimitBytes !== undefined) {
                  const previousBytes = sizes?.get(key) ?? 0;
                  const nextBytes = estimateSpillEntryBytes(key, combiner);
                  sizes!.set(key, nextBytes);
                  currentBytes += nextBytes - previousBytes;
                  if (currentBytes >= taskMemoryLimitBytes) await flushMaps();
                }
              }
              await flushMaps();
              return { maps: localMaps, spills };
            },
          );
          return localMapsByPartition;
        });
        const hasSpills = mapOutputs.some((local) => local.spills.has(partitionId));
        const spillStore = hasSpills ? await getSpillStore() : undefined;
        const merged = new SparkKeyMap<K, C>();
        const mergePair = async (key: K, value: C): Promise<void> => {
          const isolated = preserveLocalClasses ? copyLocalAccumulator(value) : copyShuffleValue(value);
          if (!merged.has(key)) {
            merged.set(key, isolated);
          } else {
            merged.set(key, await mergeCombiners(merged.get(key) as C, isolated));
          }
        };
        for (const local of mapOutputs) {
          for (const address of local.spills.get(partitionId) ?? []) {
            const bytes = await spillStore?.readPart(
              address.address,
              address.offset,
              address.length,
            );
            if (bytes === undefined) {
              throw new SparkError('TASK_FAILED', 'Combine shuffle spill block is missing');
            }
            const entries = deserializeSpillPairs<K, C>(bytes);
            for (const [key, value] of entries) await mergePair(key, value);
          }
          for (const [key, value] of local.maps.get(partitionId) ?? []) {
            await mergePair(key, value);
          }
        }
        for (const [key, value] of merged) {
          yield preserveLocalClasses
            ? [copyShuffleValue(key), copyLocalAccumulator(value)] as const
            : copyShuffleValue([key, value] as const);
        }
      },
      ...(remotePlan === undefined ? {} : { remotePlan }),
    });
  }

  join<W>(
    other: PairRDD<K, W>,
    numPartitions = Math.max(1, this.numPartitions, other.numPartitions),
  ): PairRDD<K, readonly [V, W]> {
    const expand = (group: readonly [readonly V[], readonly W[]]) => {
      const output: (readonly [V, W])[] = [];
      for (const leftValue of group[0]) {
        for (const rightValue of group[1]) {
          output.push([leftValue, rightValue]);
        }
      }
      return output;
    };
    return this.cogroup(other, numPartitions)
      .flatMapValues(taskIfRemote(this.context, expand));
  }

  cogroup<W>(
    other: PairRDD<K, W>,
    numPartitions = Math.max(1, this.numPartitions, other.numPartitions),
  ): PairRDD<K, readonly [readonly V[], readonly W[]]> {
    if (other.context !== this.context) {
      throw invalidArgument('Pair RDDs in a cogroup must use the same SparkContext');
    }
    validatePartitionCount(numPartitions);
    const left = this;
    const right = other;
    const shuffleKey = Symbol('cogroup');
    const remotePlan = this.context.isRemote
      ? createRemoteCoGroupPlanProvider(this.context, left, right, numPartitions)
      : undefined;
    return this.context._createPairRDD(INTERNAL_FACTORY_TOKEN, {
      name: 'CoGroupedRDD',
      numPartitions,
      partitioner: new HashPartitioner<K>(numPartitions),
      dependencies: [
        { rdd: this as RDD<unknown>, kind: 'shuffle' },
        { rdd: other as RDD<unknown>, kind: 'shuffle' },
      ],
      computePartition: async function* (partitionId, evaluation) {
        const output = await evaluation.getOrCreate(shuffleKey, async () => {
          const leftGroups = await collectGroups(left, numPartitions, evaluation);
          const rightGroups = await collectGroups(right, numPartitions, evaluation);
          const buckets = emptyBuckets<K, readonly [readonly V[], readonly W[]]>(numPartitions);
          for (let target = 0; target < numPartitions; target += 1) {
            const keys = new SparkKeyMap<K, true>();
            for (const key of leftGroups[target]!.keys()) keys.set(key, true);
            for (const key of rightGroups[target]!.keys()) keys.set(key, true);
            for (const key of keys.keys()) {
              buckets[target]!.push([
                key,
                [leftGroups[target]!.get(key) ?? [], rightGroups[target]!.get(key) ?? []],
              ]);
            }
          }
          return buckets;
        });
        for (const pair of output[partitionId] ?? []) yield copyShuffleValue(pair);
      },
      ...(remotePlan === undefined ? {} : { remotePlan }),
    });
  }

  leftOuterJoin<W>(
    other: PairRDD<K, W>,
    numPartitions = Math.max(1, this.numPartitions, other.numPartitions),
  ): PairRDD<K, readonly [V, Option<W>]> {
    const noneValue = none;
    const expand = (group: readonly [readonly V[], readonly W[]]) => {
      const output: (readonly [V, Option<W>])[] = [];
      for (const leftValue of group[0]) {
        if (group[1].length === 0) output.push([leftValue, noneValue]);
        else {
          for (const rightValue of group[1]) {
            output.push([leftValue, Object.freeze({ _tag: 'Some' as const, value: rightValue })]);
          }
        }
      }
      return output;
    };
    return this.cogroup(other, numPartitions)
      .flatMapValues(taskIfRemote(this.context, expand, { noneValue }));
  }

  rightOuterJoin<W>(
    other: PairRDD<K, W>,
    numPartitions = Math.max(1, this.numPartitions, other.numPartitions),
  ): PairRDD<K, readonly [Option<V>, W]> {
    const noneValue = none;
    const expand = (group: readonly [readonly V[], readonly W[]]) => {
      const output: (readonly [Option<V>, W])[] = [];
      for (const rightValue of group[1]) {
        if (group[0].length === 0) output.push([noneValue, rightValue]);
        else {
          for (const leftValue of group[0]) {
            output.push([
              Object.freeze({ _tag: 'Some' as const, value: leftValue }),
              rightValue,
            ]);
          }
        }
      }
      return output;
    };
    return this.cogroup(other, numPartitions)
      .flatMapValues(taskIfRemote(this.context, expand, { noneValue }));
  }

  fullOuterJoin<W>(
    other: PairRDD<K, W>,
    numPartitions = Math.max(1, this.numPartitions, other.numPartitions),
  ): PairRDD<K, readonly [Option<V>, Option<W>]> {
    const noneValue = none;
    const expand = (group: readonly [readonly V[], readonly W[]]) => {
      const output: (readonly [Option<V>, Option<W>])[] = [];
      if (group[0].length === 0) {
        for (const rightValue of group[1]) {
          output.push([
            noneValue,
            Object.freeze({ _tag: 'Some' as const, value: rightValue }),
          ]);
        }
      } else if (group[1].length === 0) {
        for (const leftValue of group[0]) {
          output.push([
            Object.freeze({ _tag: 'Some' as const, value: leftValue }),
            noneValue,
          ]);
        }
      } else {
        for (const leftValue of group[0]) {
          for (const rightValue of group[1]) {
            output.push([
              Object.freeze({ _tag: 'Some' as const, value: leftValue }),
              Object.freeze({ _tag: 'Some' as const, value: rightValue }),
            ]);
          }
        }
      }
      return output;
    };
    return this.cogroup(other, numPartitions)
      .flatMapValues(taskIfRemote(this.context, expand, { noneValue }));
  }

  subtractByKey<W>(
    other: PairRDD<K, W>,
    numPartitions = Math.max(1, this.numPartitions),
  ): PairRDD<K, V> {
    const expand = (group: readonly [readonly V[], readonly W[]]) =>
      group[1].length === 0 ? group[0] : [];
    return this.cogroup(other, numPartitions)
      .flatMapValues(taskIfRemote(this.context, expand));
  }

  sortByKey(
    ascending = true,
    numPartitions = Math.max(1, this.numPartitions),
    compare: (left: K, right: K) => number = compareKeys,
  ): PairRDD<K, V> {
    validatePartitionCount(numPartitions);
    const source = this;
    const shuffleKey = Symbol('sortByKey');
    const spillStoreKey = Symbol('sortByKeySpillStore');
    const spillShuffleId = `sort-${randomUUID()}`;
    const remotePlan = this.context.isRemote
      ? createRemoteSortByKeyPlanProvider(
          this.context,
          source,
          ascending,
          numPartitions,
          compare,
        )
      : undefined;
    return this.context._createPairRDD(INTERNAL_FACTORY_TOKEN, {
      name: 'ShuffledRDD',
      numPartitions,
      dependencies: [{ rdd: this as RDD<unknown>, kind: 'shuffle' }],
      computePartition: async function* (partitionId, evaluation) {
        const getSpillStore = async (): Promise<ShuffleBlockStore> =>
          evaluation.getOrCreate(spillStoreKey, async () => {
            const store = await ShuffleBlockStore.create(source.context.conf.get('spark.local.dir'));
            evaluation.registerCleanup(store, () => store.close());
            return store;
          });
        const output = await evaluation.getOrCreate(shuffleKey, async () => {
          let bounds: readonly K[] = [];
          if (numPartitions > 1 && source.numPartitions > 0) {
            const sample = createRangeSampler<K, V>(
              source.context,
              rangeSampleSize(numPartitions, source.numPartitions),
              source.id ^ numPartitions,
            );
            const samples = await evaluation.runPartitions(source, (_index, rows) => sample(rows));
            bounds = determineRangeBounds(samples, numPartitions, compare);
          }
          const memoryLimitBytes = parseMemoryLimitBytes(
            source.context.conf.get('spark.memory.limit'),
          );
          if (memoryLimitBytes !== undefined) {
            const taskMemoryLimitBytes = Math.max(
              1,
              Math.floor(memoryLimitBytes / source.context.defaultParallelism),
            );
            const store = await getSpillStore();
            const sortedRuns = Array.from(
              { length: numPartitions },
              () => [] as ShuffleBlockSlice[],
            );
            const compareOutput = (left: Pair<K, V>, right: Pair<K, V>): number => {
              const compared = compareRangeKeys(compare, left[0], right[0]);
              return ascending ? compared : -compared;
            };
            const outputPartition = (key: K): number => {
              const natural = rangePartition(key, bounds, compare);
              return ascending ? natural : numPartitions - natural - 1;
            };
            const localRuns = await evaluation.runPartitions(
              source,
              async (inputPartition, rows): Promise<Array<{ target: number; run: ShuffleBlockSlice }>> => {
                const runs: Array<{ target: number; run: ShuffleBlockSlice }> = [];
                let chunk: Pair<K, V>[] = [];
                let currentBytes = 0;
                let runNumber = 0;
                const flushChunk = async (): Promise<void> => {
                  if (chunk.length === 0) return;
                  chunk.sort(compareOutput);
                  let start = 0;
                  while (start < chunk.length) {
                    const target = outputPartition(chunk[start]![0]);
                    let end = start + 1;
                    while (end < chunk.length && outputPartition(chunk[end]![0]) === target) end += 1;
                    const address: ShuffleBlockAddress = {
                      contextId: String(evaluation.jobId),
                      shuffleId: spillShuffleId,
                      mapPartitionId: inputPartition,
                      attemptNumber: runNumber,
                      reducePartitionId: target,
                    };
                    const slices = await store.writeParts(
                      address,
                      framedSortPairs(chunk, start, end, evaluation.signal),
                    );
                    const length = slices.reduce((total, slice) => total + slice.length, 0);
                    if (length > 0) runs.push({ target, run: { address, offset: 0, length } });
                    start = end;
                  }
                  runNumber += 1;
                  chunk = [];
                  currentBytes = 0;
                };
                for await (const pair of rows) {
                  evaluation.signal.throwIfAborted();
                  if (!Array.isArray(pair) || pair.length !== 2) {
                    throw invalidArgument('sortByKey() input must contain key-value pairs');
                  }
                  const nextBytes = estimateSpillEntryBytes(pair[0], pair[1]);
                  if (chunk.length > 0 && currentBytes + nextBytes > taskMemoryLimitBytes) {
                    await flushChunk();
                  }
                  chunk.push(pair as Pair<K, V>);
                  currentBytes += nextBytes;
                  if (currentBytes >= taskMemoryLimitBytes) await flushChunk();
                }
                await flushChunk();
                return runs;
              },
            );
            for (const runs of localRuns) {
              for (const { target, run } of runs) sortedRuns[target]!.push(run);
            }
            return { sortedRuns };
          }
          const partitions = await evaluation.runPartitions(source, async (_index, rows) => {
            const local = new Map<number, Pair<K, V>[]>();
            for await (const pair of rows) {
              evaluation.signal.throwIfAborted();
              if (!Array.isArray(pair) || pair.length !== 2) {
                throw invalidArgument('sortByKey() input must contain key-value pairs');
              }
              const natural = rangePartition(pair[0], bounds, compare);
              const target = ascending ? natural : numPartitions - natural - 1;
              const bucket = local.get(target);
              if (bucket === undefined) local.set(target, [pair]);
              else bucket.push(pair);
            }
            return local;
          });
          const output = emptyBuckets<K, V>(numPartitions);
          for (const partition of partitions) {
            for (const [target, rows] of partition) {
              for (const row of rows) output[target]!.push(row);
            }
          }
          return evaluation.runTasks(Array.from({ length: numPartitions }, (_, index) => index),
            (target) => output[target]!.sort((left, right) => {
              const compared = compareRangeKeys(compare, left[0], right[0]);
              return ascending ? compared : -compared;
            }));
        });
        if (Array.isArray(output)) {
          for (const pair of output[partitionId] ?? []) yield copyShuffleValue(pair);
          return;
        }
        const store = await getSpillStore();
        yield* mergeSortSpillRuns(
          store,
          output.sortedRuns[partitionId] ?? [],
          compare,
          ascending,
          source.numPartitions,
          partitionId,
          evaluation.signal,
        );
      },
      ...(remotePlan === undefined ? {} : { remotePlan }),
    });
  }

  repartitionAndSortWithinPartitions(
    numPartitions: number,
    partitioner: KeyPartitioner<K> = defaultPartition,
    ascending = true,
    compare: (left: K, right: K) => number = compareKeys,
  ): PairRDD<K, V> {
    validatePartitionCount(numPartitions);
    const source = this;
    const shuffleKey = Symbol('repartitionAndSortWithinPartitions');
    let remotePlan: RemoteRDDPlanProvider | undefined;
    if (this.context.isRemote) {
      const remotePartitioner = partitioner === defaultPartition
        ? undefined
        : getRemoteTaskDescriptor(partitioner);
      const remoteComparator = compare === compareKeys
        ? undefined
        : getRemoteTaskDescriptor(compare);
      if (partitioner !== defaultPartition && remotePartitioner === undefined) {
        throw invalidArgument(
          'Wrap custom remote partitioners with SparkContext.task() and provide explicit captures',
        );
      }
      if (compare !== compareKeys && remoteComparator === undefined) {
        throw invalidArgument(
          'Wrap custom remote comparators with SparkContext.task() and provide explicit captures',
        );
      }
      const shufflePlan = this.context._remoteShufflePlanProvider(
        this as RDD<unknown>,
        numPartitions,
        remotePartitioner,
      );
      remotePlan = async (partitionId, evaluation) => {
        const plan = await shufflePlan(partitionId, evaluation);
        return {
          ...plan,
          operations: [
            ...plan.operations,
            {
              kind: 'sortByKey',
              ascending,
              ...(remoteComparator === undefined ? {} : { fn: remoteComparator }),
            },
          ],
        };
      };
    }
    return this.context._createPairRDD(INTERNAL_FACTORY_TOKEN, {
      name: 'ShuffledRDD',
      numPartitions,
      partitioner: keyPartitioner(numPartitions, partitioner),
      dependencies: [{ rdd: this as RDD<unknown>, kind: 'shuffle' }],
      computePartition: async function* (partitionId, evaluation) {
        const buckets = await evaluation.getOrCreate(shuffleKey, async () => {
          const localOutputs = await evaluation.runPartitions(
            source,
            async (_parentPartition, values) => {
              const local = emptyBuckets<K, V>(numPartitions);
              for await (const pair of values) {
                evaluation.signal.throwIfAborted();
                const target = partitioner(pair[0], numPartitions);
                validateTargetPartition(target, numPartitions);
                local[target]!.push(pair);
              }
              return local;
            },
          );
          const output = emptyBuckets<K, V>(numPartitions);
          for (const local of localOutputs) {
            for (let target = 0; target < numPartitions; target += 1) {
              for (const pair of local[target]!) output[target]!.push(pair);
            }
          }
          return evaluation.runTasks(
            Array.from({ length: numPartitions }, (_, index) => index),
            (target) => {
              const bucket = [...output[target]!];
              bucket.sort((left, right) => {
                const compared = compare(left[0], right[0]);
                return ascending ? compared : -compared;
              });
              return bucket;
            },
          );
        });
        for (const pair of buckets[partitionId] ?? []) yield copyShuffleValue(pair);
      },
      ...(remotePlan === undefined ? {} : { remotePlan }),
    });
  }

  async lookup(key: K, options: { readonly signal?: AbortSignal } = {}): Promise<V[]> {
    const keySet = new SparkKeyMap<K, true>().set(key, true);
    const source = this;
    const remotePlan: RemoteRDDPlanProvider | undefined = this.context.isRemote
      ? async (partitionId, evaluation) => {
          const plan = await source._remotePlanFor(partitionId, evaluation);
          if (plan === undefined) {
            throw invalidArgument('Remote lookup input has no worker plan');
          }
          return {
            ...plan,
            operations: [
              ...plan.operations,
              { kind: 'filterByKey', key },
              { kind: 'values' },
            ],
          };
        }
      : undefined;
    const matches = this.derive(
      'MapPartitionsRDD',
      this.numPartitions,
      [this],
      async function* (partitionId, evaluation) {
        for await (const [candidate, value] of source.computePartition(partitionId, evaluation)) {
          evaluation.signal.throwIfAborted();
          if (keySet.has(candidate)) yield value;
        }
      },
      undefined,
      remotePlan,
    );
    return matches.collect(options);
  }

  async collectAsMap(options: { readonly signal?: AbortSignal } = {}): Promise<Map<K, V>> {
    const values = await this.collect(options);
    const result = new SparkKeyMap<K, V>();
    for (const [key, value] of values) result.set(key, value);
    return new Map(result);
  }

  async countByKey(options: { readonly signal?: AbortSignal } = {}): Promise<Map<K, bigint>> {
    const addCounts = this.context.isRemote
      ? this.context.task((left: bigint, right: bigint) => left + right)
      : (left: bigint, right: bigint) => left + right;
    const ones = taskIfRemote(this.context, (): bigint => 1n);
    const counts = await this.mapValues(ones)
      .reduceByKey(addCounts)
      .collect(options);
    return new Map(counts);
  }
}

function taskIfRemote<F extends Function>(
  context: SparkContext,
  fn: F,
  captures?: Readonly<Record<string, unknown>>,
): F {
  return context.isRemote ? context.task(fn, captures) : fn;
}

interface RangeSample<K> {
  readonly count: number;
  readonly sample: readonly K[];
}

function rangeSampleSize(numPartitions: number, inputPartitions: number): number {
  return Math.max(1, Math.ceil(3 * Math.min(20 * numPartitions, 10_000) / inputPartitions));
}

function createRangeSampler<K, V>(
  context: SparkContext,
  sampleSizePerPartition: number,
  seed: number,
): (rows: AsyncIterable<Pair<K, V>>) => Promise<RangeSample<K>[]> {
  const sampleTask = async (rows: AsyncIterable<Pair<K, V>>) => {
    const sample: K[] = [];
    let count = 0;
    let state = (seed ^ Math.imul(TaskContext.get().partitionId + 1, 0x9e3779b9)) | 0;
    if (state === 0) state = 0x6d2b79f5;
    const random = (): number => {
      state ^= state << 13;
      state ^= state >>> 17;
      state ^= state << 5;
      return (state >>> 0) / 0x1_0000_0000;
    };
    for await (const pair of rows) {
      if (!Array.isArray(pair) || pair.length !== 2) {
        throw new TypeError('sortByKey() sampling input must contain key-value pairs');
      }
      count += 1;
      if (sample.length < sampleSizePerPartition) {
        sample.push(pair[0]);
      } else {
        const index = Math.floor(random() * count);
        if (index < sampleSizePerPartition) sample[index] = pair[0];
      }
    }
    return [{ count, sample }];
  };
  return taskIfRemote(context, sampleTask, { sampleSizePerPartition, seed });
}

function compareRangeKeys<K>(compare: (left: K, right: K) => number, left: K, right: K): number {
  const result = compare(left, right);
  if (typeof result !== 'number' || !Number.isFinite(result)) {
    throw invalidArgument('sortByKey() comparator must return a finite number');
  }
  return result;
}

function rangePartition<K>(key: K, bounds: readonly K[], compare: (left: K, right: K) => number): number {
  let lower = 0;
  let upper = bounds.length;
  while (lower < upper) {
    const middle = Math.floor((lower + upper) / 2);
    if (compareRangeKeys(compare, key, bounds[middle]!) > 0) lower = middle + 1;
    else upper = middle;
  }
  return lower;
}

function determineRangeBounds<K>(
  samples: readonly (readonly RangeSample<K>[])[],
  numPartitions: number,
  compare: (left: K, right: K) => number,
): K[] {
  const candidates: { readonly key: K; readonly weight: number }[] = [];
  for (const partition of samples) {
    for (const { count, sample } of partition) {
      if (sample.length === 0) continue;
      const weight = count / sample.length;
      for (const key of sample) candidates.push({ key, weight });
    }
  }
  candidates.sort((left, right) => compareRangeKeys(compare, left.key, right.key));
  const totalWeight = candidates.reduce((total, candidate) => total + candidate.weight, 0);
  const bounds: K[] = [];
  if (totalWeight === 0) return bounds;

  const step = totalWeight / numPartitions;
  let target = step;
  let cumulativeWeight = 0;
  for (const candidate of candidates) {
    cumulativeWeight += candidate.weight;
    if (cumulativeWeight >= target && (bounds.length === 0 ||
      compareRangeKeys(compare, candidate.key, bounds[bounds.length - 1]!) > 0)) {
      bounds.push(candidate.key);
      target += step;
      if (bounds.length === numPartitions - 1) break;
    }
  }
  return bounds;
}

function createRemoteSortByKeyPlanProvider<K, V>(
  context: SparkContext,
  source: PairRDD<K, V>,
  ascending: boolean,
  numPartitions: number,
  compare: (left: K, right: K) => number,
): RemoteRDDPlanProvider {
  const configuredMemoryLimit = parseMemoryLimitBytes(context.conf.get('spark.memory.limit'));
  const taskMemoryLimit = configuredMemoryLimit === undefined
    ? undefined
    : Math.max(1, Math.floor(configuredMemoryLimit / context.defaultParallelism));
  let comparatorDescriptor = getRemoteTaskDescriptor(compare);
  if (compare === compareKeys && comparatorDescriptor === undefined) {
    comparatorDescriptor = getRemoteTaskDescriptor(context.task(compareKeys));
  }
  if (comparatorDescriptor === undefined) {
    throw invalidArgument(
      'Wrap custom remote comparators with SparkContext.task() and provide explicit captures',
    );
  }
  const compareRemote = createRemoteFunction(
    comparatorDescriptor,
    (contextId, id) => context._remoteBroadcastCaptureValue(contextId, id),
  ) as unknown as (left: K, right: K) => number;
  const preparedKey = Symbol('remote-sort-by-key');
  return async (partitionId, evaluation) => {
    const prepared = await evaluation.getOrCreate(preparedKey, async () => {
      let rangeBounds: K[] = [];
      if (numPartitions > 1 && source.numPartitions > 0) {
        const sampleTask = createRangeSampler<K, V>(
          context,
          rangeSampleSize(numPartitions, source.numPartitions),
          source.id ^ numPartitions,
        );
        const sampled = await evaluation.collectPartitions(
          source.mapPartitions(sampleTask),
        );
        rangeBounds = determineRangeBounds(sampled, numPartitions, compareRemote);
      }
      const partitioner = context.task(
        (key: K, partitionCount: number) => {
          let lower = 0;
          let upper = rangeBounds.length;
          while (lower < upper) {
            const middle = Math.floor((lower + upper) / 2);
            const compared = compare(key, rangeBounds[middle]!);
            if (!Number.isFinite(compared)) {
              throw new TypeError('sortByKey() comparator must return a finite number');
            }
            if (compared > 0) lower = middle + 1;
            else upper = middle;
          }
          return ascending
            ? lower
            : partitionCount - lower - 1;
        },
        {
          rangeBounds,
          compare: remoteFunctionCapture(comparatorDescriptor),
          ascending,
        },
      );
      const partitionerDescriptor = getRemoteTaskDescriptor(partitioner);
      if (partitionerDescriptor === undefined) {
        throw invalidArgument('Remote range partitioner could not be registered');
      }
      return {
        comparatorDescriptor,
        shufflePlan: context._remoteShufflePlanProvider(
          source as RDD<unknown>,
          numPartitions,
          partitionerDescriptor,
        ),
      };
    });
    const plan = await prepared.shufflePlan(partitionId, evaluation);
    return {
      ...plan,
      operations: [
        ...plan.operations,
        {
          kind: 'sortByKey',
          ascending,
          ...(taskMemoryLimit === undefined ? {} : { memoryLimitBytes: taskMemoryLimit }),
          fn: prepared.comparatorDescriptor,
        },
      ],
    };
  };
}

function createRemoteCoGroupPlanProvider<K, V, W>(
  context: SparkContext,
  left: PairRDD<K, V>,
  right: PairRDD<K, W>,
  numPartitions: number,
): RemoteRDDPlanProvider {
  const leftShuffle = context._remoteShufflePlanProvider(
    left as RDD<unknown>,
    numPartitions,
  );
  const rightShuffle = context._remoteShufflePlanProvider(
    right as RDD<unknown>,
    numPartitions,
  );
  return async (reducePartitionId, evaluation) => {
    const leftPlan = await leftShuffle(reducePartitionId, evaluation);
    const rightPlan = await rightShuffle(reducePartitionId, evaluation);
    if (leftPlan.source.kind !== 'shuffle' || rightPlan.source.kind !== 'shuffle') {
      throw invalidArgument('Remote cogroup inputs must be prepared as shuffle sources');
    }
    return {
      source: {
        kind: 'cogroup',
        left: leftPlan.source,
        right: rightPlan.source,
        reducePartitionId,
        numPartitions,
      },
      operations: [],
    };
  };
}

function validateSampleSeed(seed: number, method: string): void {
  if (!Number.isSafeInteger(seed)) {
    throw invalidArgument(`${method} seed must be a finite safe integer`);
  }
}

function copySampleFractions<K>(
  withReplacement: boolean,
  fractions: ReadonlyMap<K, number>,
  method: string,
): SparkKeyMap<K, number> {
  if (fractions === null || typeof fractions !== 'object' ||
    typeof fractions[Symbol.iterator] !== 'function' ||
    typeof fractions.get !== 'function') {
    throw invalidArgument(`${method} fractions must be a map`);
  }
  const rates = new SparkKeyMap<K, number>();
  for (const [key, fraction] of fractions) {
    validateSampleFraction(withReplacement, fraction, method);
    rates.set(key, fraction);
  }
  return rates;
}

/** @internal */
export function createExactSampleSelections<K>(
  partitionCounts: readonly (readonly Pair<K, bigint>[])[],
  rates: SparkKeyMap<K, number>,
  withReplacement: boolean,
  seed: number,
  numPartitions: number,
): RemoteSampleByKeyExactSelection[][] {
  if (partitionCounts.length !== numPartitions) {
    throw invalidArgument('sampleByKeyExact() received invalid partition counts');
  }

  const strata = new SparkKeyMap<K, {
    readonly id: number;
    readonly counts: bigint[];
    total: bigint;
  }>();
  let nextStratum = 0;
  for (let partitionId = 0; partitionId < numPartitions; partitionId += 1) {
    for (const entry of partitionCounts[partitionId] ?? []) {
      if (!Array.isArray(entry) || entry.length !== 2 ||
        typeof entry[1] !== 'bigint' || entry[1] < 1n) {
        throw invalidArgument('sampleByKeyExact() received invalid partition counts');
      }
      const [key, count] = entry;
      let stratum = strata.get(key);
      if (stratum === undefined) {
        stratum = {
          id: nextStratum,
          counts: Array.from({ length: numPartitions }, () => 0n),
          total: 0n,
        };
        nextStratum += 1;
        strata.set(key, stratum);
      }
      if (stratum.counts[partitionId] !== 0n) {
        throw invalidArgument('sampleByKeyExact() received duplicate partition counts');
      }
      stratum.counts[partitionId] = count;
      stratum.total += count;
    }
  }

  const selections = Array.from(
    { length: numPartitions },
    () => [] as RemoteSampleByKeyExactSelection[],
  );
  for (const [key, stratum] of strata) {
    const sampleCount = exactSampleCount(stratum.total, rates.get(key) ?? 0);
    const random = seededRandom(seed, stratum.id);
    const offsets: bigint[] = [];
    const ends: bigint[] = [];
    let offset = 0n;
    for (const count of stratum.counts) {
      offsets.push(offset);
      offset += count;
      ends.push(offset);
    }

    const assignSelection = (globalIndex: bigint, drawIndex: number): void => {
      let lower = 0;
      let upper = numPartitions;
      while (lower < upper) {
        const middle = Math.floor((lower + upper) / 2);
        if (globalIndex < ends[middle]!) upper = middle;
        else lower = middle + 1;
      }
      const partitionId = lower;
      if (partitionId >= numPartitions || globalIndex < offsets[partitionId]!) {
        throw invalidArgument('sampleByKeyExact() could not assign a selected row');
      }
      selections[partitionId]!.push([
        key,
        stratum.id,
        globalIndex - offsets[partitionId]!,
        drawIndex,
      ]);
    };

    if (withReplacement) {
      for (let drawIndex = 0; drawIndex < sampleCount; drawIndex += 1) {
        assignSelection(randomBelow(random, stratum.total), drawIndex);
      }
      continue;
    }

    const swaps = new Map<bigint, bigint>();
    for (let drawIndex = 0; drawIndex < sampleCount; drawIndex += 1) {
      const index = BigInt(drawIndex);
      const selectedIndex = index + randomBelow(random, stratum.total - index);
      const selectedValue = swaps.get(selectedIndex) ?? selectedIndex;
      const valueAtIndex = swaps.get(index) ?? index;
      swaps.delete(index);
      if (selectedIndex !== index) swaps.set(selectedIndex, valueAtIndex);
      assignSelection(selectedValue, drawIndex);
    }
  }
  return selections;
}

/** @internal */
export function exactSampleCount(total: bigint, fraction: number): number {
  let sampleCount: bigint;
  if (total <= BigInt(Number.MAX_SAFE_INTEGER)) {
    sampleCount = BigInt(Math.ceil(Number(total) * fraction));
  } else {
    const value = new DataView(new ArrayBuffer(8));
    value.setFloat64(0, fraction);
    const bits = value.getBigUint64(0);
    const exponentBits = Number((bits >> 52n) & 0x7ffn);
    const fractionBits = bits & ((1n << 52n) - 1n);
    const significand = exponentBits === 0
      ? fractionBits
      : (1n << 52n) | fractionBits;
    const exponent = exponentBits === 0 ? -1074 : exponentBits - 1023 - 52;
    const numerator = total * significand;
    if (exponent >= 0) {
      sampleCount = numerator << BigInt(exponent);
    } else {
      const denominator = 1n << BigInt(-exponent);
      sampleCount = (numerator + denominator - 1n) / denominator;
    }
  }
  if (sampleCount < 0n || sampleCount > BigInt(Number.MAX_SAFE_INTEGER)) {
    throw invalidArgument(
      'sampleByKeyExact() sample count exceeds the safe integer range',
    );
  }
  return Number(sampleCount);
}

function emptyBuckets<K, V>(count: number): Pair<K, V>[][] {
  return Array.from({ length: count }, () => []);
}

async function collectGroups<K, V>(
  rdd: PairRDD<K, V>,
  numPartitions: number,
  evaluation: import('./execution.js').EvaluationContext,
): Promise<SparkKeyMap<K, V[]>[]> {
  const groups = Array.from({ length: numPartitions }, () => new SparkKeyMap<K, V[]>());
  const input = await evaluation.collectPartitions(rdd);
  for (const partition of input) {
    for (const [key, value] of partition) {
      evaluation.signal.throwIfAborted();
      const target = defaultPartition(key, numPartitions);
      const group = groups[target]!;
      const values = group.get(key);
      if (values === undefined) group.set(key, [value]);
      else values.push(value);
    }
  }
  return groups;
}

export function defaultPartition(key: unknown, numPartitions: number): number {
  validatePartitionCount(numPartitions);
  const hash = hashKey(key);
  return ((hash % numPartitions) + numPartitions) % numPartitions;
}

function hashKey(value: unknown): number {
  if (value === null) return 0;
  switch (typeof value) {
    case 'undefined': return 0;
    case 'boolean': return value ? 1231 : 1237;
    case 'number': return hashNumber(value);
    case 'bigint': {
      const low = Number(BigInt.asIntN(32, value));
      const high = Number(BigInt.asIntN(32, value >> 32n));
      return low ^ high;
    }
    case 'string': return hashString(value);
    case 'symbol': return symbolHash(value);
    case 'function': return objectHash(value);
    case 'object': return objectHash(value);
  }
  return 0;
}

function hashString(value: string): number {
  let hash = 0;
  for (let index = 0; index < value.length; index += 1) {
    hash = Math.imul(hash, 31) + value.charCodeAt(index) | 0;
  }
  return hash;
}

function hashNumber(value: number): number {
  if (Number.isInteger(value) && value <= 0x7fffffff && value >= -0x80000000) {
    return value;
  }
  if (Number.isNaN(value)) return 0x7ff80000;
  const bits = new BigUint64Array(new Float64Array([value]).buffer)[0] ?? 0n;
  return Number(BigInt.asIntN(32, bits ^ (bits >> 32n)));
}

const objectHashes = new WeakMap<object, number>();
let nextObjectHash = 1;

function objectHash(value: object): number {
  const key = structuralKey(value);
  return key === undefined ? identityHash(value) : hashStructuralKey(key);
}

function identityHash(value: object): number {
  const existing = objectHashes.get(value);
  if (existing !== undefined) return existing;
  const hash = nextObjectHash;
  nextObjectHash += 1;
  objectHashes.set(value, hash);
  return hash;
}

function symbolHash(value: symbol): number {
  return hashString(value.description ?? '');
}

function validatePartitionCount(count: number): void {
  if (!Number.isSafeInteger(count) || count < 1) {
    throw invalidArgument('Partition count must be a positive safe integer');
  }
}

function validateTargetPartition(target: number, numPartitions: number): void {
  if (!Number.isSafeInteger(target) || target < 0 || target >= numPartitions) {
    throw invalidArgument(
      `Partitioner returned ${target}; expected an index from 0 to ${numPartitions - 1}`,
    );
  }
}

function serializeForSpill(value: unknown): Buffer {
  try {
    return serialize(value);
  } catch (error) {
    throw new SparkError(
      'TASK_FAILED',
      'A shuffle key or value cannot be serialized for disk spilling',
      { cause: error },
    );
  }
}

function* framedSortPairs<K, V>(
  pairs: readonly Pair<K, V>[],
  start: number,
  end: number,
  signal?: AbortSignal,
): IterableIterator<Buffer> {
  for (let index = start; index < end; index += 1) {
    signal?.throwIfAborted();
    const pair = pairs[index]!;
    let payload: Buffer;
    try {
      payload = serialize([pair[0], pair[1]]);
    } catch (error) {
      throw new SparkError('TASK_FAILED', 'A sortByKey pair cannot be serialized for disk spilling', {
        cause: error,
      });
    }
    if (payload.byteLength > 0xffff_ffff) {
      throw new SparkError('TASK_FAILED', 'A sortByKey pair exceeds the disk spill record limit');
    }
    const framed = Buffer.allocUnsafe(payload.byteLength + 4);
    framed.writeUInt32BE(payload.byteLength, 0);
    payload.copy(framed, 4);
    yield framed;
  }
}

async function* framedAsyncSortPairs<K, V>(
  pairs: AsyncIterable<Pair<K, V>>,
): AsyncGenerator<Buffer, void, unknown> {
  for await (const pair of pairs) {
    yield* framedSortPairs([pair], 0, 1);
  }
}

async function* readSortSpillRun<K, V>(
  store: ShuffleBlockStore,
  run: ShuffleBlockSlice,
  signal: AbortSignal,
): AsyncGenerator<Pair<K, V>, void, unknown> {
  for await (const bytes of store.readFramedParts(run.address, run.offset, run.length)) {
    signal.throwIfAborted();
    let value: unknown;
    try {
      value = deserialize(bytes);
    } catch (error) {
      throw new SparkError('TASK_FAILED', 'Sort shuffle spill record is invalid', { cause: error });
    }
    if (!Array.isArray(value) || value.length !== 2) {
      throw new SparkError('TASK_FAILED', 'Sort shuffle spill record is invalid');
    }
    yield value as unknown as Pair<K, V>;
  }
}

async function* mergeSortSpillRuns<K, V>(
  store: ShuffleBlockStore,
  initialRuns: readonly ShuffleBlockSlice[],
  compare: (left: K, right: K) => number,
  ascending: boolean,
  sourcePartitions: number,
  targetPartition: number,
  signal: AbortSignal,
): AsyncGenerator<Pair<K, V>, void, unknown> {
  const compareOutput = (left: Pair<K, V>, right: Pair<K, V>): number => {
    const compared = compareRangeKeys(compare, left[0], right[0]);
    return ascending ? compared : -compared;
  };
  const mergeTwo = async function* (
    leftRun: ShuffleBlockSlice,
    rightRun: ShuffleBlockSlice,
  ): AsyncGenerator<Pair<K, V>, void, unknown> {
    const left = readSortSpillRun<K, V>(store, leftRun, signal);
    const right = readSortSpillRun<K, V>(store, rightRun, signal);
    try {
      let leftNext = await left.next();
      let rightNext = await right.next();
      while (!leftNext.done && !rightNext.done) {
        signal.throwIfAborted();
        if (compareOutput(leftNext.value, rightNext.value) <= 0) {
          yield leftNext.value;
          leftNext = await left.next();
        } else {
          yield rightNext.value;
          rightNext = await right.next();
        }
      }
      while (!leftNext.done) {
        signal.throwIfAborted();
        yield leftNext.value;
        leftNext = await left.next();
      }
      while (!rightNext.done) {
        signal.throwIfAborted();
        yield rightNext.value;
        rightNext = await right.next();
      }
    } finally {
      await left.return?.();
      await right.return?.();
    }
  };

  let runs = [...initialRuns];
  let pass = 0;
  while (runs.length > 2) {
    const nextRuns: ShuffleBlockSlice[] = [];
    for (let index = 0; index < runs.length; index += 2) {
      signal.throwIfAborted();
      const left = runs[index]!;
      const right = runs[index + 1];
      if (!right) {
        nextRuns.push(left);
        continue;
      }
      const address: ShuffleBlockAddress = {
        contextId: left.address.contextId,
        shuffleId: left.address.shuffleId,
        mapPartitionId: sourcePartitions + pass,
        attemptNumber: index / 2,
        reducePartitionId: targetPartition,
      };
      const slices = await store.writeParts(
        address,
        framedAsyncSortPairs(mergeTwo(left, right)),
      );
      const length = slices.reduce((total, slice) => total + slice.length, 0);
      if (length > 0) nextRuns.push({ address, offset: 0, length });
    }
    runs = nextRuns;
    pass += 1;
  }

  if (runs.length === 1) {
    yield* readSortSpillRun<K, V>(store, runs[0]!, signal);
  } else if (runs.length === 2) {
    yield* mergeTwo(runs[0]!, runs[1]!);
  }
}

function estimateSpillEntryBytes(key: unknown, value: unknown): number {
  return estimateSpillValueBytes(key) + estimateSpillValueBytes(value) + 64;
}

function estimateSpillValueBytes(value: unknown): number {
  if (value === null) return 8;
  switch (typeof value) {
    case 'boolean':
      return 4;
    case 'number':
      return 8;
    case 'bigint':
      return Math.ceil(value.toString(2).replace('-', '').length / 8) + 8;
    case 'string':
      return Buffer.byteLength(value, 'utf8') + 8;
    case 'undefined':
      return 4;
    default:
      return serializeForSpill(value).byteLength;
  }
}

function deserializeSpillPairs<K, C>(bytes: Uint8Array): Pair<K, C>[] {
  let value: unknown;
  try {
    value = deserialize(bytes);
  } catch (error) {
    throw new SparkError('TASK_FAILED', 'Combine shuffle spill block is invalid', {
      cause: error,
    });
  }
  if (!Array.isArray(value) || value.some((pair) =>
    !Array.isArray(pair) || pair.length !== 2)) {
    throw new SparkError('TASK_FAILED', 'Combine shuffle spill block has invalid entries');
  }
  return value as Pair<K, C>[];
}
