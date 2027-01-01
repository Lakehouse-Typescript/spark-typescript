import { combineCounters } from './task-metrics.js';
import { randomUUID } from 'node:crypto';
import { deserialize, serialize } from 'node:v8';
import { invalidArgument, SparkError } from './errors.js';
import { keyStructure, SparkKeyMap, type SparkKeyEntry } from './key-map.js';
import { defaultEntryPartition, defaultPartition } from './partitioner.js';
import { compareValues as compareKeys } from './ordering.js';
import { collectAsync, TaskContext, type EvaluationContext } from './execution.js';
import {
  arrayRows,
  deferredRows,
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
  type RowIterator,
  type SyncOrAsyncIterable,
} from './rows.js';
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
import { createRemotePairInputPlanProvider, RDD, type RDDOptions } from './rdd.js';
import { collectKeySet } from './key-membership.js';
import { parseMemoryLimitBytes } from './memory.js';
import { copiedRows, copyLocalAccumulator, copyShuffleValue } from './shuffle-value.js';
import type { BoundedDouble, PartialResult } from './partial-result.js';

export { defaultPartition } from './partitioner.js';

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

function usesDefaultHash<K>(partitioner: Partitioner<K> | null | undefined): boolean {
  return partitioner instanceof HashPartitioner &&
    partitioner.getPartition === HashPartitioner.prototype.getPartition;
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
type GroupedPair<K, V, W> = Pair<K, readonly [readonly V[], readonly W[]]>;

interface CombineByKeyMapOutput<K, C> {
  readonly groups: ReadonlyMap<number, readonly SparkKeyEntry<K, C>[]>;
  readonly spills: ReadonlyMap<number, readonly ShuffleBlockSlice[]>;
}

/** Map tasks finish out of order. Index their nonempty blocks in input order. */
async function indexCombineOutputs<K, C>(
  outputs: readonly CombineByKeyMapOutput<K, C>[], signal: AbortSignal,
) {
  const groups = new Map<number, (readonly SparkKeyEntry<K, C>[])[]>();
  const spills = new Map<number, ShuffleBlockSlice[]>();
  let blocks = 0;
  for (const output of outputs) {
    for (const [target, entries] of output.groups) {
      const checkpoint = taskCheckpoint(signal, blocks++);
      if (checkpoint) { await checkpoint; }
      const chunks = groups.get(target);
      if (chunks) { chunks.push(entries); }
      else { groups.set(target, [entries]); }
    }
    for (const [target, slices] of output.spills) {
      const checkpoint = taskCheckpoint(signal, blocks++);
      if (checkpoint) { await checkpoint; }
      const existing = spills.get(target);
      if (existing) { appendValues(existing, slices); }
      else { spills.set(target, [...slices]); }
    }
  }
  return { groups, spills };
}

/** Controls how combiners are copied between the two sides of a shuffle. */
interface CombinerCopies<C> {
  /** Separates a combiner from the map output, which later tasks may read again. */
  readonly isolate: (combiner: C) => C;
  /** Separates a merged combiner from state its callback may have kept. */
  readonly publish: (combiner: C) => C;
  readonly spill: (combiner: C) => C;
}

const plainCopies: CombinerCopies<any> = {
  isolate: copyShuffleValue, publish: copyShuffleValue, spill: copyShuffleValue,
};
const classCopies: CombinerCopies<any> = {
  isolate: copyLocalAccumulator, publish: copyLocalAccumulator, spill: copyShuffleValue,
};
/** For arrays that only this module creates and fills. */
const listCopies: CombinerCopies<any> = {
  isolate: copyList, publish: (combiner) => combiner,
  spill(values: readonly unknown[]) {
    // Check the items without retaining a second copy of a large group.
    for (const value of values) { copyShuffleValue(value); }
    return values;
  },
};

function copyList<T>(values: readonly T[]): T[] {
  return values.map((value) => copyShuffleValue(value));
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
  override filter<S extends Pair<K, V>>(
    predicate: (value: Pair<K, V>) => value is S,
  ): PairRDD<S[0], S[1]> & RDD<S>;
  override filter(predicate: (value: Pair<K, V>) => MaybePromise<boolean>): PairRDD<K, V>;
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
      (partitionId, evaluation) =>
        new RowStream(mapRows(parent._rows(partitionId, evaluation), ([key]) => key)),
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
      (partitionId, evaluation) =>
        new RowStream(mapRows(parent._rows(partitionId, evaluation), ([, value]) => value)),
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
      computePartition: (partitionId, evaluation) => new RowStream(mapRows(
        parent._rows(partitionId, evaluation),
        ([key, value]): MaybePromise<Pair<K, U>> => {
          const mapped = mapper(value);
          return isPromiseLike(mapped)
            ? Promise.resolve(mapped).then((resolved) => [key, resolved] as const)
            : [key, mapped];
        },
      )),
      ...(remotePlan === undefined ? {} : { remotePlan }),
    });
  }

  flatMapValues<U>(
    mapper: (value: V) => MaybePromise<SyncOrAsyncIterable<U>>,
  ): PairRDD<K, U> {
    return this.#flatMapPairs<U>(([key, value]) => {
      const expand = (values: SyncOrAsyncIterable<U>): RowStream<Pair<K, U>> =>
        new RowStream(mapRows(rowsOf(values), (item) => [key, item] as const));
      const mapped = mapper(value);
      return isPromiseLike(mapped) ? Promise.resolve(mapped).then(expand) : expand(mapped);
    }, mapper);
  }

  /** Keep the partitioner when every output retains the input key. */
  #flatMapPairs<U>(
    expand: (pair: Pair<K, V>) => MaybePromise<SyncOrAsyncIterable<Pair<K, U>>>,
    valuesMapper?: (value: V) => MaybePromise<SyncOrAsyncIterable<U>>,
    partitionCounts?: () => RDD<bigint>,
  ): PairRDD<K, U> {
    const parent = this;
    // Workers can run a join directly, but flatMapValues needs the original user callback.
    const remotePlan = valuesMapper === undefined
      ? this.withRemoteOperation('flatMap', expand)
      : this.withRemoteOperation('flatMapValues', valuesMapper);
    return this.context._createPairRDD(INTERNAL_FACTORY_TOKEN, {
      name: 'MapPartitionsRDD',
      numPartitions: this.numPartitions,
      ...(partitionCounts && { partitionCounts }),
      ...(this.partitioner === null ? {} : { partitioner: this.partitioner }),
      dependencies: [{ rdd: this as RDD<unknown>, kind: 'narrow' }],
      computePartition: (partitionId, evaluation) => new RowStream(flatMapRows(
        parent._rows(partitionId, evaluation), expand, evaluation.signal,
      )),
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
      computePartition: (partitionId, evaluation) => {
        const random = seededRandom(seed, partitionId);
        const rows = source._rows(partitionId, evaluation);
        const rateOf = ([key]: Pair<K, V>): number => rates.get(key) ?? 0;
        return new RowStream(withReplacement
          ? flatMapRows(rows, (pair) => repeatedRows(pair, poissonSample(rateOf(pair), random)),
            evaluation.signal)
          : filterRows(rows, (pair) => {
            const rate = rateOf(pair);
            return random() < rate;
          }, evaluation.signal));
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
      computePartition: (partitionId, evaluation) => new RowStream(deferredRows(async () => {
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
        return copiedRows(output[partitionId] ?? [], evaluation.signal);
      })),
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
      const defaultHash = usesDefaultHash(supplied);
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
      computePartition: (partitionId, evaluation) => new RowStream(deferredRows(async () => {
        const output = await evaluation.getOrCreate(shuffleKey, () =>
          assignPairs(source, numPartitions, assign, evaluation));
        return copiedRows(output[partitionId] ?? [], evaluation.signal);
      })),
      ...(remotePlan === undefined ? {} : { remotePlan }),
    });
  }

  reduceByKey(
    reducer: (left: V, right: V) => MaybePromise<V>,
    numPartitions = Math.max(1, this.numPartitions),
  ): PairRDD<K, V> {
    // Either input may become the next accumulator. A local reducer must
    // never receive a mutable object owned by the caller or a cached RDD.
    const isolate = (value: V) => value !== null && typeof value === 'object'
      ? copyLocalAccumulator(value) : value;
    const createCombiner = this.context.isRemote ? this.context.task((value: V) => value) : isolate;
    const mergeValue = this.context.isRemote ? reducer : (left: V, right: V) => reducer(left, isolate(right));
    return this.combineByKey(createCombiner, mergeValue, reducer, numPartitions);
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
    return this.#combineByKey(
      createCombiner,
      mergeValue,
      mergeCombiners,
      numPartitions,
      defaultPartition,
      listCopies,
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
      this.context.isRemote ? plainCopies : classCopies,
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
    return this.#combineByKey(createCombiner, mergeValue, mergeCombiners, numPartitions, partitioner, plainCopies);
  }

  #combineByKey<C>(
    createCombiner: (value: V) => MaybePromise<C>,
    mergeValue: (combiner: C, value: V) => MaybePromise<C>,
    mergeCombiners: (left: C, right: C) => MaybePromise<C>,
    numPartitions: number,
    partitioner: KeyPartitioner<K>,
    copies: CombinerCopies<C>,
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
      computePartition: (partitionId, evaluation) => new RowStream(deferredRows(async () => {
        const getSpillStore = async (): Promise<ShuffleBlockStore> =>
          evaluation.getOrCreate(spillStoreKey, async () => {
            const store = await ShuffleBlockStore.create(
              context.conf.get('spark.local.dir'),
            );
            evaluation.registerCleanup(store, () => store.close());
            return store;
          });
        const { groups, spills, buckets } = await evaluation.getOrCreate(shuffleKey, async () => {
          const memoryLimitBytes = parseMemoryLimitBytes(
            context.conf.get('spark.memory.limit'),
          );
          const taskMemoryLimitBytes = memoryLimitBytes === undefined
            ? undefined
            : Math.max(1, Math.floor(memoryLimitBytes / context.defaultParallelism));
          const buckets = context.conf.getInt('spark.shuffle.reduceBuckets', 1);
          if (buckets < 1 || buckets > 1024 || !Number.isSafeInteger(numPartitions * buckets)) {
            throw invalidArgument('spark.shuffle.reduceBuckets must be between 1 and 1024');
          }
          if (buckets > 1 && memoryLimitBytes === undefined) {
            throw invalidArgument('spark.shuffle.reduceBuckets requires spark.memory.limit');
          }
          const mapOutputs = await evaluation.runPartitions(
            source,
            async (inputPartition, values): Promise<CombineByKeyMapOutput<K, C>> => {
              const counters = combineCounters(TaskContext.getOptional());
              let groups = new SparkKeyMap<K, C>();
              const sizes = taskMemoryLimitBytes === undefined
                ? undefined : new CombinerSizes<K, V, C>(taskMemoryLimitBytes);
              const spills = new Map<number, ShuffleBlockSlice[]>();
              let spillNumber = 0;
              const spillGroups = async (): Promise<void> => {
                if (groups.size === 0) return;
                const store = await getSpillStore();
                const address: ShuffleBlockAddress = {
                  contextId: String(evaluation.jobId),
                  shuffleId: String(source.id),
                  mapPartitionId: inputPartition,
                  attemptNumber: spillNumber,
                  reducePartitionId: 0,
                };
                const targetsBySlice: number[] = [];
                const targets = groupsByPartition(groups, numPartitions, partitioner, buckets);
                function* serializeGroups(): IterableIterator<Uint8Array> {
                  for (const [target, entries] of targets) {
                    for (let start = 0; start < entries.length; start += spillBatchEntryLimit) {
                      evaluation.signal.throwIfAborted();
                      targetsBySlice.push(target);
                      yield serializeForSpill(entries.slice(start, start + spillBatchEntryLimit)
                        .map(({ key, value }): Pair<K, C> => [copyShuffleValue(key), copies.spill(value)]));
                    }
                  }
                }
                const storeSlices = await store.writeParts(address, serializeGroups());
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
                if (counters) {
                  counters.spillRuns++;
                  for (const slice of storeSlices) counters.spillBytesWritten += slice.length;
                }
                spillNumber += 1;
                groups = new SparkKeyMap<K, C>();
                sizes?.clear();
              };
              const recordSize = (
                entry: SparkKeyEntry<K, C>, value: V,
              ): Promise<void> | undefined => {
                if (counters) counters.peakMapKeys = Math.max(counters.peakMapKeys, groups.size);
                return sizes?.exceedsLimit(entry, value) ? spillGroups() : undefined;
              };
              await drainRows(values, evaluation.signal, ([key, value]) => {
                if (counters) counters.combineInputRecords++;
                const structure = keyStructure(key);
                const entry = groups.find(key, structure);
                if (entry === undefined) {
                  const created = createCombiner(value);
                  return isPromiseLike(created)
                    ? Promise.resolve(created).then((combiner) =>
                      recordSize(groups.add(key, combiner, structure), value))
                    : recordSize(groups.add(key, created, structure), value);
                }
                const merged = mergeValue(entry.value, value);
                if (isPromiseLike(merged)) {
                  return Promise.resolve(merged).then((combiner) => {
                    entry.value = combiner;
                    return recordSize(entry, value);
                  });
                }
                entry.value = merged;
                return recordSize(entry, value);
              });
              if (taskMemoryLimitBytes === undefined) {
                return { groups: groupsByPartition(groups, numPartitions, partitioner), spills };
              }
              await spillGroups();
              return { groups: new Map(), spills };
            },
          );
          // With a memory limit every map task spills its final groups as well.
          return { ...await indexCombineOutputs(mapOutputs, evaluation.signal), buckets };
        });
        const counters = combineCounters(TaskContext.getOptional());
        const mergeBucket = async (target: number): Promise<RowIterator<Pair<K, C>>> => {
          const chunks = groups.get(target);
          const slices = spills.get(target);
          if (!chunks && !slices) { return emptyRows(); }
          const merged = new SparkKeyMap<K, C>();
          const mergePair = (
            key: K, combiner: C, structure: string | undefined,
          ): Promise<void> | undefined => {
            const isolated = copies.isolate(combiner);
            const entry = merged.find(key, structure);
            if (entry === undefined) {
              merged.add(key, isolated, structure);
              return undefined;
            }
            const combined = mergeCombiners(entry.value, isolated);
            if (isPromiseLike(combined)) {
              return Promise.resolve(combined).then((result) => { entry.value = result; });
            }
            entry.value = combined;
            return undefined;
          };
          if (slices) {
            const spillStore = await getSpillStore();
            for (const address of slices) {
              const bytes = await spillStore.readPart(
                address.address,
                address.offset,
                address.length,
              );
              if (bytes === undefined) {
                throw new SparkError('TASK_FAILED', 'Combine shuffle spill block is missing');
              }
              if (counters) counters.spillBytesRead += bytes.length;
              await drainRows(
                new RowStream(arrayRows(deserializeSpillPairs<K, C>(bytes))),
                evaluation.signal,
                ([key, combiner]) => mergePair(key, combiner, keyStructure(key)),
              );
            }
          }
          if (chunks) {
            let index = 0;
            for (const entries of chunks) {
              for (const { key, value, structure } of entries) {
                const checkpoint = taskCheckpoint(evaluation.signal, index++);
                if (checkpoint) { await checkpoint; }
                const pending = mergePair(key, value, structure);
                if (pending) { await pending; }
                // A synchronous combiner can also cancel the job.
                evaluation.signal.throwIfAborted();
              }
            }
          }
          if (counters) counters.peakReduceKeys = Math.max(counters.peakReduceKeys, merged.size);
          const { records } = merged;
          return generatedRows(records.length, evaluation.signal, (index) => {
            const { key, value } = records[index]!;
            const pair = [copyShuffleValue(key), copies.publish(value)] as const;
            if (counters) counters.combineOutputRecords++;
            return pair;
          });
        };
        if (buckets === 1) return mergeBucket(partitionId);
        const targets: number[] = [];
        for (let bucket = 0; bucket < buckets; bucket++) {
          const target = partitionId * buckets + bucket;
          if (spills.has(target)) { targets.push(target); }
        }
        return flatMapRows(
          arrayRows(targets, evaluation.signal),
          async (target) => new RowStream(await mergeBucket(target)),
          evaluation.signal,
        );
      })),
      ...(remotePlan === undefined ? {} : { remotePlan }),
    });
  }

  #expandJoin<W, U>(
    other: PairRDD<K, W>, numPartitions: number, mode: 'inner' | 'left' | 'right' | 'full',
    expand: (pair: GroupedPair<K, V, W>) => Iterable<Pair<K, U>>,
  ): PairRDD<K, U> {
    const groups = this.cogroup(other, numPartitions);
    // Count on the worker that owns each group. A missing side contributes
    // one placeholder per unmatched row only when that side is padded.
    const counts = () => groups._summarizePartitions(async visit => {
      let count = 0n;
      await visit(([, [left, right]]) => {
        if (left.length && right.length) {
          count += BigInt(left.length) * BigInt(right.length);
        } else if (left.length && (mode === 'left' || mode === 'full')) {
          count += BigInt(left.length);
        } else if (mode === 'right' || mode === 'full') {
          count += BigInt(right.length);
        }
      });
      return count;
    }, { mode });
    return groups.#flatMapPairs(expand, undefined, counts);
  }

  join<W>(
    other: PairRDD<K, W>,
    numPartitions = Math.max(1, this.numPartitions, other.numPartitions),
  ): PairRDD<K, readonly [V, W]> {
    const expand = function* (
      [key, [left, right]]: GroupedPair<K, V, W>,
    ): Iterable<Pair<K, readonly [V, W]>> {
      // A single key can have billions of matches. Emit keyed pairs on demand.
      if (right.length === 0) return;
      for (const leftValue of left) {
        for (const rightValue of right) yield [key, [leftValue, rightValue]];
      }
    };
    return this.#expandJoin(other, numPartitions, 'inner', taskIfRemote(this.context, expand));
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
      computePartition: (partitionId, evaluation) => new RowStream(deferredRows(async () => {
        const output = await evaluation.getOrCreate(shuffleKey, async () => {
          const groups = new SparkKeyMap<K, readonly [V[], W[]]>();
          const groupOf = (key: K, structure: string | undefined): readonly [V[], W[]] =>
            (groups.find(key, structure) ?? groups.add(key, [[], []], structure)).value;
          for (const partition of await groupPartitions(left, evaluation)) {
            for (const { key, structure, value } of partition.records) {
              appendValues(groupOf(key, structure)[0], value);
            }
          }
          for (const partition of await groupPartitions(right, evaluation)) {
            for (const { key, structure, value } of partition.records) {
              appendValues(groupOf(key, structure)[1], value);
            }
          }
          return groupsByPartition(groups, numPartitions, defaultPartition);
        });
        const entries = output.get(partitionId) ?? [];
        return generatedRows(entries.length, evaluation.signal, (index) => {
          const { key, value: [leftValues, rightValues] } = entries[index]!;
          return [copyShuffleValue(key), [copyList(leftValues), copyList(rightValues)]] as const;
        });
      })),
      ...(remotePlan === undefined ? {} : { remotePlan }),
    });
  }

  leftOuterJoin<W>(
    other: PairRDD<K, W>,
    numPartitions = Math.max(1, this.numPartitions, other.numPartitions),
  ): PairRDD<K, readonly [V, Option<W>]> {
    const noneValue = none;
    const expand = function* (
      [key, [left, right]]: GroupedPair<K, V, W>,
    ): Iterable<Pair<K, readonly [V, Option<W>]>> {
      for (const leftValue of left) {
        if (right.length === 0) yield [key, [leftValue, noneValue]];
        for (const rightValue of right) {
          yield [key, [leftValue, Object.freeze({ _tag: 'Some' as const, value: rightValue })]];
        }
      }
    };
    return this.#expandJoin(other, numPartitions, 'left', taskIfRemote(this.context, expand, { noneValue }));
  }

  rightOuterJoin<W>(
    other: PairRDD<K, W>,
    numPartitions = Math.max(1, this.numPartitions, other.numPartitions),
  ): PairRDD<K, readonly [Option<V>, W]> {
    const noneValue = none;
    const expand = function* (
      [key, [left, right]]: GroupedPair<K, V, W>,
    ): Iterable<Pair<K, readonly [Option<V>, W]>> {
      for (const rightValue of right) {
        if (left.length === 0) yield [key, [noneValue, rightValue]];
        for (const leftValue of left) {
          yield [key, [Object.freeze({ _tag: 'Some' as const, value: leftValue }), rightValue]];
        }
      }
    };
    return this.#expandJoin(other, numPartitions, 'right', taskIfRemote(this.context, expand, { noneValue }));
  }

  fullOuterJoin<W>(
    other: PairRDD<K, W>,
    numPartitions = Math.max(1, this.numPartitions, other.numPartitions),
  ): PairRDD<K, readonly [Option<V>, Option<W>]> {
    const noneValue = none;
    const expand = function* (
      [key, [left, right]]: GroupedPair<K, V, W>,
    ): Iterable<Pair<K, readonly [Option<V>, Option<W>]>> {
      if (left.length === 0) {
        for (const rightValue of right) {
          yield [key, [noneValue, Object.freeze({ _tag: 'Some' as const, value: rightValue })]];
        }
      } else if (right.length === 0) {
        for (const leftValue of left) {
          yield [key, [Object.freeze({ _tag: 'Some' as const, value: leftValue }), noneValue]];
        }
      } else {
        for (const leftValue of left) {
          for (const rightValue of right) {
            yield [key, [
              Object.freeze({ _tag: 'Some' as const, value: leftValue }),
              Object.freeze({ _tag: 'Some' as const, value: rightValue }),
            ]];
          }
        }
      }
    };
    return this.#expandJoin(other, numPartitions, 'full', taskIfRemote(this.context, expand, { noneValue }));
  }

  subtractByKey<W>(
    other: PairRDD<K, W>,
    numPartitions = Math.max(1, this.numPartitions),
  ): PairRDD<K, V> {
    if (other.context !== this.context) {
      throw invalidArgument('Pair RDDs in subtractByKey must use the same SparkContext');
    }
    validatePartitionCount(numPartitions);
    const keys = other.keys();
    // A matching hash partition already contains all copies of each key.
    return this._subtractKeys(usesDefaultHash(other.partitioner) && other.numPartitions === numPartitions
      ? keys
      : keys.distinct(numPartitions));
  }

  /** @internal The right keys must be partitioned by the default hash. */
  _subtractKeys(right: RDD<K>): PairRDD<K, V> {
    const { numPartitions } = right;
    const left = this.partitionBy(numPartitions);
    const remotePlan = createRemotePairInputPlanProvider(left, right, 'subtractByKey');
    return this.context._createPairRDD(INTERNAL_FACTORY_TOKEN, {
      name: 'SubtractedRDD',
      numPartitions,
      partitioner: new HashPartitioner<K>(numPartitions),
      dependencies: [
        { rdd: left, kind: 'narrow' },
        { rdd: right, kind: 'narrow' },
      ],
      computePartition: (partitionId, evaluation) => new RowStream(deferredRows(async () => {
        const { signal } = evaluation;
        const keys = await collectKeySet(right.computePartition(partitionId, evaluation), signal);
        return filterRows(left._rows(partitionId, evaluation), ([key]) => !keys.has(key), signal);
      })),
      ...(remotePlan === undefined ? {} : { remotePlan }),
    });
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
      computePartition: (partitionId, evaluation) => new RowStream(deferredRows(async () => {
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
                  sortPairs(chunk, compare, ascending);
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
                const append = (pair: Pair<K, V>, bytes: number): Promise<void> | undefined => {
                  chunk.push(pair);
                  currentBytes += bytes;
                  return currentBytes >= taskMemoryLimitBytes ? flushChunk() : undefined;
                };
                await drainRows(rows, evaluation.signal, (pair) => {
                  requireSortPair(pair);
                  const bytes = sortSpillEntryBytes(pair[0], pair[1]);
                  return chunk.length > 0 && currentBytes + bytes > taskMemoryLimitBytes
                    ? flushChunk().then(() => append(pair, bytes))
                    : append(pair, bytes);
                });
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
            await drainRows(rows, evaluation.signal, (pair) => {
              requireSortPair(pair);
              const natural = rangePartition(pair[0], bounds, compare);
              const target = ascending ? natural : numPartitions - natural - 1;
              const bucket = local.get(target);
              if (bucket === undefined) local.set(target, [pair]);
              else bucket.push(pair);
            });
            return local;
          });
          const output = mergePairBuckets(partitions, numPartitions);
          return evaluation.runTasks(Array.from({ length: numPartitions }, (_, index) => index),
            (target) => sortPairs(output[target] ?? [], compare, ascending));
        });
        if (Array.isArray(output)) {
          return copiedRows(output[partitionId] ?? [], evaluation.signal);
        }
        const store = await getSpillStore();
        return rowsOf(mergeSortSpillRuns(
          store,
          output.sortedRuns[partitionId] ?? [],
          compare,
          ascending,
          source.numPartitions,
          partitionId,
          evaluation.signal,
        ));
      })),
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
      computePartition: (partitionId, evaluation) => new RowStream(deferredRows(async () => {
        const buckets = await evaluation.getOrCreate(shuffleKey, async () => {
          const output = await assignPairs(source, numPartitions, partitioner, evaluation);
          return evaluation.runTasks(
            Array.from({ length: numPartitions }, (_, index) => index),
            (target) => sortPairs(output[target]?.slice() ?? [], compare, ascending, compare),
          );
        });
        return copiedRows(buckets[partitionId] ?? [], evaluation.signal);
      })),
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
      (partitionId, evaluation) => new RowStream(mapRows(
        filterRows(source._rows(partitionId, evaluation), ([candidate]) => keySet.has(candidate),
          evaluation.signal),
        ([, value]) => value,
      )),
      undefined,
      remotePlan,
    );
    // Custom partitioners may split structurally equal keys across partitions.
    if (!usesDefaultHash(this.partitioner)) return matches.collect(options);

    const target = defaultEntryPartition(keySet.records[0]!, this.numPartitions);
    const [values] = await this.context.runJob(
      matches,
      (task, rows) => collectAsync(rows, task.signal),
      [target],
      options,
    );
    return matches._separateFromCache(values!);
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
    const task = TaskContext.get();
    let state = (seed ^ Math.imul(task.partitionId + 1, 0x9e3779b9)) | 0;
    if (state === 0) state = 0x6d2b79f5;
    const random = (): number => {
      state ^= state << 13;
      state ^= state >>> 17;
      state ^= state << 5;
      return (state >>> 0) / 0x1_0000_0000;
    };
    const visit = (pair: Pair<K, V>): void => {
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
    };
    if (task._drainRows) {
      await task._drainRows(rows, visit);
    } else {
      // Older workers only expose the async iterator.
      for await (const pair of rows) { visit(pair); }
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

/** The first contributing task owns a fresh array that can become the output bucket. */
function mergePairBuckets<K, V>(
  partitions: readonly Map<number, Pair<K, V>[]>[], numPartitions: number,
): Pair<K, V>[][] {
  const output = new Array<Pair<K, V>[]>(numPartitions);
  for (const partition of partitions) {
    for (const [target, rows] of partition) {
      const bucket = output[target];
      if (bucket) { appendValues(bucket, rows); }
      else { output[target] = rows; }
    }
  }
  return output;
}

/** Assigns every pair to an output partition, keeping input partition order. */
async function assignPairs<K, V>(
  source: PairRDD<K, V>,
  numPartitions: number,
  assign: KeyPartitioner<K>,
  evaluation: EvaluationContext,
): Promise<Pair<K, V>[][]> {
  const localOutputs = await evaluation.runPartitions(source, async (_partitionId, values) => {
    const local = new Map<number, Pair<K, V>[]>();
    await drainRows(values, evaluation.signal, (pair) => {
      const target = assign(pair[0], numPartitions);
      validateTargetPartition(target, numPartitions);
      const bucket = local.get(target);
      if (bucket) { bucket.push(pair); }
      else { local.set(target, [pair]); }
    });
    return local;
  });
  return mergePairBuckets(localOutputs, numPartitions);
}

/** Groups each input partition by key, keeping the order of keys and values. */
function groupPartitions<K, V>(
  source: PairRDD<K, V>,
  evaluation: EvaluationContext,
): Promise<SparkKeyMap<K, V[]>[]> {
  return evaluation.runPartitions(source, async (_partitionId, values) => {
    const groups = new SparkKeyMap<K, V[]>();
    await drainRows(values, evaluation.signal, ([key, value]) => {
      const structure = keyStructure(key);
      const entry = groups.find(key, structure);
      if (entry === undefined) groups.add(key, [value], structure);
      else entry.value.push(value);
    });
    return groups;
  });
}

/** Splits grouped keys by output partition, keeping their order. */
function groupsByPartition<K, C>(
  groups: SparkKeyMap<K, C>,
  numPartitions: number,
  partitioner: KeyPartitioner<K>,
  buckets = 1,
): Map<number, SparkKeyEntry<K, C>[]> {
  const output = new Map<number, SparkKeyEntry<K, C>[]>();
  for (const entry of groups.records) {
    let target: number;
    if (partitioner === defaultPartition) {
      target = defaultEntryPartition(entry, numPartitions);
    } else {
      target = partitioner(entry.key, numPartitions);
      validateTargetPartition(target, numPartitions);
    }
    if (buckets > 1) {
      // Mix the high bits independently of the partitioner's low-bit selection.
      const hash = defaultEntryPartition(entry, 0x1_0000_0000);
      const mixed = Math.imul(hash ^ (hash >>> 16), 0x9e3779b1) >>> 0;
      target = target * buckets + Math.floor(mixed * buckets / 0x1_0000_0000);
    }
    const entries = output.get(target);
    if (entries === undefined) output.set(target, [entry]);
    else entries.push(entry);
  }
  return output;
}

function appendValues<T>(target: T[], values: readonly T[]): void {
  for (const value of values) target.push(value);
}

function requireSortPair(pair: unknown): void {
  if (!Array.isArray(pair) || pair.length !== 2) {
    throw invalidArgument('sortByKey() input must contain key-value pairs');
  }
}

/** Sorts pairs in place by key. Equal keys keep their input order. */
function sortPairs<K, V>(
  pairs: Pair<K, V>[],
  compare: (left: K, right: K) => number,
  ascending: boolean,
  compareGeneral = (left: K, right: K): number => compareRangeKeys(compare, left, right),
): Pair<K, V>[] {
  const direction = ascending ? 1 : -1;
  if (compare === compareKeys) {
    // Uniform number or string keys need no type checks per comparison.
    if (pairs.every(([key]) => typeof key === 'number' && key === key && key !== 0)) {
      const numbers = pairs as Pair<unknown, V>[] as Pair<number, V>[];
      return numbers.sort((left, right) =>
        left[0] < right[0] ? -direction : left[0] > right[0] ? direction : 0,
      ) as Pair<unknown, V>[] as Pair<K, V>[];
    }
    if (pairs.every(([key]) => typeof key === 'string')) {
      return pairs.sort((left, right) =>
        left[0] < right[0] ? -direction : left[0] > right[0] ? direction : 0);
    }
  }
  return pairs.sort((left, right) => compareGeneral(left[0], right[0]) * direction);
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

/** Check original rows once, before V8 can turn class instances into plain objects. */
function sortSpillEntryBytes(key: unknown, value: unknown): number {
  try {
    copyShuffleValue(key);
    copyShuffleValue(value);
  } catch (cause) {
    throw new SparkError('UNSUPPORTED_OPERATION',
      'A sortByKey pair cannot be serialized for disk spilling. Use plain objects or supported built-ins.',
      { cause });
  }
  return estimateSpillEntryBytes(key, value);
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

interface CombinerSize {
  bytes: number;
  measuredBytes: number;
  merges: number;
  measuredAt: number;
  growth: number;
  /** How many bytes may be measured without slowing down the merges much. */
  credit: number;
  listLength: number;
}

/**
 * Tracks the approximate serialized size of combiners. Measuring a combiner
 * after every merge would take quadratic time for growing lists and strings.
 * A merge therefore only earns a fixed credit, and a combiner is measured once
 * its credit covers its size, when its merge count doubles, or when the
 * estimated total reaches the limit. In between it is assumed to grow by the
 * largest of its recent growth rate, the merged value and new list elements.
 */
class CombinerSizes<K, V, C> {
  readonly #limit: number;
  readonly #sizes = new Map<SparkKeyEntry<K, C>, CombinerSize>();
  readonly #estimated = new Set<SparkKeyEntry<K, C>>();
  #total = 0;

  constructor(limit: number) {
    this.#limit = limit;
  }

  clear(): void {
    this.#sizes.clear();
    this.#estimated.clear();
    this.#total = 0;
  }

  /** Records a merge and returns whether the combiners should be spilled. */
  exceedsLimit(entry: SparkKeyEntry<K, C>, value: V): boolean {
    let size = this.#sizes.get(entry);
    if (size === undefined) {
      size = {
        bytes: 0, measuredBytes: 0, merges: 1, measuredAt: 0, growth: 0, credit: 0, listLength: 0,
      };
      this.#sizes.set(entry, size);
      this.#measure(entry, size);
      size.growth = 0;
    } else {
      size.merges += 1;
      const valueBytes = estimateSpillValueBytes(value);
      size.credit += mergeCredit + valueBytes;
      if (size.merges >= size.measuredAt * 2 || size.credit >= size.measuredBytes) {
        this.#measure(entry, size);
      } else {
        const growth = Math.max(size.growth, valueBytes, newElementBytes(entry.value, size));
        size.bytes += growth;
        this.#total += growth;
        this.#estimated.add(entry);
      }
    }
    if (this.#total < this.#limit) return false;
    for (const estimated of this.#estimated) {
      this.#measure(estimated, this.#sizes.get(estimated)!);
    }
    // Continuing close to the limit would repeat these measurements too often.
    return this.#total >= this.#limit * 0.75;
  }

  #measure(entry: SparkKeyEntry<K, C>, size: CombinerSize): void {
    const bytes = estimateSpillEntryBytes(entry.key, entry.value);
    this.#total += bytes - size.bytes;
    size.growth = Math.max(0, (bytes - size.measuredBytes) / (size.merges - size.measuredAt));
    size.bytes = bytes;
    size.measuredBytes = bytes;
    size.measuredAt = size.merges;
    size.credit = 0;
    size.listLength = Array.isArray(entry.value) ? entry.value.length : 0;
    this.#estimated.delete(entry);
  }
}

/** Measuring this many bytes takes about as long as a merge. */
const mergeCredit = 2_048;

/** Measures the elements that were appended to a list since the last call. */
function newElementBytes(value: unknown, size: CombinerSize): number {
  if (!Array.isArray(value)) return 0;
  let bytes = 0;
  for (; size.listLength < value.length; size.listLength += 1) {
    bytes += estimateSpillValueBytes(value[size.listLength]);
  }
  return bytes;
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
