import { Readable } from 'node:stream';
import { decodeCheckpointPartition } from './checkpoint.js';
import { readWorkerFiles, type WorkerFileReader } from './file-input.js';
import { invalidArgument, SparkError } from './errors.js';
import { randomUUID } from 'node:crypto';
import { deserialize, serialize } from 'node:v8';
import { collectKeySet } from './key-membership.js';
import { keyStructure, SparkKeyMap } from './key-map.js';
import { compareValues as compareDefaultKeys, sortValues } from './ordering.js';
import { sliceStart } from './context-config.js';
import { pipePartition } from './pipe.js';
import type { PipeOptions, PipeTextEncoding } from './pipe.js';
import { callbackRows, collectAsync, TaskContext } from './execution.js';
import type { EvaluationContext } from './execution.js';
import {
  arrayRows,
  concatenatedRows,
  deferredRows,
  drainRows,
  emptyRows,
  filterRows,
  flatMapRows,
  generatedRows,
  isPromiseLike,
  mapRows,
  rangeRows,
  repeatedRows,
  RowStream,
  rowsOf,
  type MaybePromise,
  type RowIterator,
  type SyncOrAsyncIterable,
} from './rows.js';
import { poissonSample, seededRandom } from './sampling.js';
import type {
  ShuffleBlockAddress,
  ShuffleBlockSlice,
  ShuffleBlockStore,
} from './shuffle-store.js';

export type RemoteOperationKind =
  | 'map'
  | 'flatMap'
  | 'filter'
  | 'sample'
  | 'sampleByKey'
  | 'sampleByKeyExactCounts'
  | 'sampleByKeyExact'
  | 'randomSplit'
  | 'filterByKey'
  | 'pipe'
  | 'mapPartitions'
  | 'mapPartitionsWithIndex'
  | 'mapToPair'
  | 'keyBy'
  | 'mapValues'
  | 'flatMapValues'
  | 'foreach'
  | 'foreachPartition'
  | 'keys'
  | 'values'
  | 'glom'
  | 'zipWithIndex'
  | 'zipWithUniqueId'
  | 'sortByKey'
  | 'takeOrdered'
  | 'combineByKey';

export interface RemoteFunctionDescriptor {
  readonly source: string;
  readonly captures: Readonly<Record<string, unknown>>;
  /** Whether a broadcast or accumulator is captured, possibly inside another value. */
  readonly shared?: boolean;
}

export interface RemoteFunctionCapture {
  readonly __sparkRemoteFunction: true;
  readonly descriptor: RemoteFunctionDescriptor;
}

export interface RemoteAccumulatorCapture {
  readonly __sparkAccumulator: 'long' | 'double';
  readonly id: number;
}

export interface RemoteBroadcastCapture {
  readonly __sparkBroadcast: true;
  readonly contextId: string;
  readonly id: number;
}

export type RemoteBroadcastResolver = (contextId: string, id: number) => unknown;

export interface RemoteShuffleMapOutput {
  readonly endpoint: string;
  readonly mapPartitionId: number;
  readonly attemptNumber: number;
  readonly recordCount?: number;
  readonly blockCounts?: readonly number[];
  /** Rotation from the logical reducer to the stored block. */
  readonly roundRobinOffset?: number;
}

export interface RemoteShuffleRDDSource {
  /** Select a single stored block when streaming a one-reducer shuffle. */
  readonly readChunk?: number;
  readonly kind: 'shuffle';
  readonly contextId: string;
  readonly shuffleId: string;
  readonly reducePartitionId: number;
  readonly numPartitions: number;
  readonly mapOutputs: readonly RemoteShuffleMapOutput[];
  /** How long a worker that holds blocks may stay silent before it counts as lost. */
  readonly fetchTimeoutMs?: number;
}

export interface RemoteCoGroupRDDSource {
  readonly kind: 'cogroup';
  readonly left: RemoteShuffleRDDSource;
  readonly right: RemoteShuffleRDDSource;
  readonly reducePartitionId: number;
  readonly numPartitions: number;
}

export interface RemoteCartesianRDDSource {
  readonly kind: 'cartesian';
  readonly left: RemoteRDDPlan;
  readonly right: RemoteRDDPlan;
  readonly leftPartitionId: number;
  readonly rightPartitionId: number;
  readonly outputPartitionId: number;
}

export interface RemoteUnionRDDSource {
  readonly kind: 'union';
  readonly parent: RemoteRDDPlan;
  readonly parentPartitionId: number;
  readonly outputPartitionId: number;
}

export interface RemoteCoalesceRDDSource {
  readonly kind: 'coalesce';
  readonly parents: readonly RemoteRDDPlan[];
  readonly parentPartitionIds: readonly number[];
  readonly outputPartitionId: number;
}

interface PairedPartitions {
  readonly left: RemoteRDDPlan;
  readonly right: RemoteRDDPlan;
  readonly leftPartitionId: number;
  readonly rightPartitionId: number;
  readonly outputPartitionId: number;
}

interface RemoteIntersectionRDDSource extends PairedPartitions {
  readonly kind: 'intersection';
}

interface RemoteSubtractByKeyRDDSource extends PairedPartitions {
  readonly kind: 'subtractByKey';
}

export interface RemoteZipRDDSource extends PairedPartitions {
  readonly kind: 'zip';
}

export interface RemoteZipPartitionsRDDSource extends PairedPartitions {
  readonly kind: 'zipPartitions';
  readonly mapper: RemoteFunctionDescriptor;
}

export interface RemoteShuffleOutputDescriptor {
  readonly measureBytes?: boolean;
  readonly contextId: string;
  readonly shuffleId: string;
  readonly numPartitions: number;
  readonly partitionMode: 'pairs' | 'roundRobin';
  readonly maxBufferedBytes?: number;
  readonly partitioner?: RemoteFunctionDescriptor;
  readonly mapSideCombine?: RemoteMapSideCombineDescriptor;
}

export interface RemoteMapSideCombineDescriptor {
  readonly createCombiner: RemoteFunctionDescriptor;
  readonly mergeValue: RemoteFunctionDescriptor;
}

export interface RemoteCombineByKeyDescriptor {
  readonly mergeCombiners: RemoteFunctionDescriptor;
}

export interface RemotePipeDescriptor {
  readonly command: readonly [string, ...string[]];
  readonly env?: Readonly<Record<string, string>>;
  readonly separateWorkingDir?: boolean;
  readonly bufferSize?: number;
  readonly encoding?: PipeTextEncoding;
  readonly printPipeContext?: RemoteFunctionDescriptor;
  readonly printRDDElement?: RemoteFunctionDescriptor;
}

export type RemoteShuffleResolver = (
  source: RemoteShuffleRDDSource,
  signal: AbortSignal,
) => AsyncIterable<unknown> | readonly unknown[] |
  Promise<AsyncIterable<unknown> | readonly unknown[]>;

export type ConnectorPartition = import('./iceberg-catalog.js').IcebergPartition
  | import('./delta-partition.js').DeltaPartition
  | import('./lance-partition.js').LancePartition
  | import('./kafka-partition.js').KafkaPartition;

export type RemoteRDDSource =
  | ConnectorPartition
  | { readonly kind: 'files'; readonly format: 'parquet'; readonly uris: readonly [string];
      readonly outputPartitionId: number; readonly size: number; readonly columns: readonly string[] }
  | { readonly kind: 'files'; readonly range?: import('./file-system.js').FileRange; readonly outputPartitionId: number;
      readonly format: 'lines' | 'whole' | 'binary' | 'checkpoint' | 'decoded'; readonly uris: readonly string[] }
  | {
      readonly kind: 'parallelized';
      readonly partitions: readonly (readonly unknown[])[];
      readonly selectedPartitionId?: number;
    }
  | {
      readonly kind: 'range';
      readonly start: bigint;
      readonly step: bigint;
      readonly length: bigint;
      readonly outputBigInt: boolean;
      readonly numPartitions: number;
    }
  | RemoteShuffleRDDSource
  | RemoteCoGroupRDDSource
  | RemoteUnionRDDSource
  | RemoteCoalesceRDDSource
  | RemoteCartesianRDDSource
  | RemoteIntersectionRDDSource
  | RemoteSubtractByKeyRDDSource
  | RemoteZipRDDSource
  | RemoteZipPartitionsRDDSource;

export interface RemoteRDDOperation {
  readonly kind: RemoteOperationKind;
  readonly fn?: RemoteFunctionDescriptor;
  readonly ascending?: boolean;
  readonly memoryLimitBytes?: number;
  readonly start?: bigint;
  readonly numPartitions?: number;
  readonly withReplacement?: boolean;
  readonly fraction?: number;
  readonly seed?: number;
  readonly lowerBound?: number;
  readonly upperBound?: number;
  readonly limit?: number;
  readonly fractions?: readonly (readonly [unknown, number])[];
  readonly selections?: readonly RemoteSampleByKeyExactSelection[];
  readonly key?: unknown;
  readonly pipe?: RemotePipeDescriptor;
  readonly combineByKey?: RemoteCombineByKeyDescriptor;
}

export type RemoteSampleByKeyExactSelection = readonly [
  key: unknown,
  stratum: number,
  localIndex: bigint,
  drawIndex: number,
];

export interface RemoteRDDPlan {
  readonly output?: { readonly uri: string; readonly checkpoint: boolean };
  readonly source: RemoteRDDSource;
  readonly operations: readonly RemoteRDDOperation[];
}

export type RemoteRDDPlanProvider = (
  partitionId: number,
  evaluation: EvaluationContext,
) => Promise<RemoteRDDPlan>;

const taskFunctions = new WeakMap<Function, RemoteFunctionDescriptor>();

/** @internal */
export function isRemoteTask(fn: Function): boolean {
  return taskFunctions.has(fn);
}

/** @internal */
export function getRemoteTaskDescriptor(
  fn: Function,
): RemoteFunctionDescriptor | undefined {
  return taskFunctions.get(fn);
}

/** Replaces a broadcast or accumulator with a value that can be sent to a worker. */
export type SharedValueEncoder =
  (value: unknown) => RemoteAccumulatorCapture | RemoteBroadcastCapture | undefined;

export function defineRemoteTask<F>(
  fn: F,
  captures: Readonly<Record<string, unknown>> = {},
  encodeShared?: SharedValueEncoder,
): F {
  if (typeof fn !== 'function') {
    throw invalidArgument('task() requires a function');
  }
  if (captures === null || typeof captures !== 'object' || Array.isArray(captures) ||
    (Object.getPrototypeOf(captures) !== Object.prototype &&
      Object.getPrototypeOf(captures) !== null)) {
    throw invalidArgument('task() captures must be a plain object');
  }
  if (Reflect.ownKeys(captures).some((key) => typeof key !== 'string')) {
    throw invalidArgument('task() capture names must be strings');
  }
  const source = Function.prototype.toString.call(fn);
  let copiedCaptures: Readonly<Record<string, unknown>>;
  const shared = encodeShared !== undefined &&
    containsValue(captures, (value) => encodeShared(value) !== undefined);
  try {
    copiedCaptures = deserialize(serialize(shared
      ? mapValues(captures, encodeShared!)
      : captures)) as Readonly<Record<string, unknown>>;
  } catch (error) {
    throw invalidArgument(
      `task() captures must be serializable: ${error instanceof Error ? error.message : String(error)}`,
    );
  }
  const descriptor = { source, captures: copiedCaptures, ...(shared ? { shared } : {}) };
  createRemoteFunction(descriptor);
  if (!taskFunctions.has(fn)) {
    taskFunctions.set(fn, descriptor);
    return fn;
  }
  // The function already belongs to a task that may capture other values.
  const task = function (this: unknown, ...args: unknown[]): unknown {
    return Reflect.apply(fn, this, args);
  };
  taskFunctions.set(task, descriptor);
  return task as F;
}

/** Searches captured values, including those nested in objects and collections. */
function containsValue(root: unknown, matches: (value: unknown) => boolean): boolean {
  const seen = new Set<object>();
  const pending = [root];
  while (pending.length > 0) {
    const value = pending.pop();
    if (value === null || typeof value !== 'object' || seen.has(value)) continue;
    if (matches(value)) return true;
    seen.add(value);
    if (ArrayBuffer.isView(value) || value instanceof ArrayBuffer) continue;
    if (value instanceof Map || value instanceof Set) {
      for (const item of value as Iterable<unknown>) pending.push(item);
    }
    for (const { value: property } of Object.values(Object.getOwnPropertyDescriptors(value))) {
      if (property !== null && typeof property === 'object') pending.push(property);
    }
  }
  return false;
}

/** Copies captured objects and collections, replacing the values that `replace` handles. */
function mapValues(root: unknown, replace: (value: unknown) => unknown): unknown {
  const copies = new Map<object, unknown>();
  const visit = (value: unknown): unknown => {
    if (value === null || typeof value !== 'object') return value;
    if (copies.has(value)) return copies.get(value);
    const replacement = replace(value);
    if (replacement !== undefined) {
      copies.set(value, replacement);
      return replacement;
    }
    if (value instanceof Map) {
      const copy = new Map<unknown, unknown>();
      copies.set(value, copy);
      for (const [key, item] of value) copy.set(visit(key), visit(item));
      return copy;
    }
    if (value instanceof Set) {
      const copy = new Set<unknown>();
      copies.set(value, copy);
      for (const item of value) copy.add(visit(item));
      return copy;
    }
    if (Object.prototype.toString.call(value) !== '[object Object]' && !Array.isArray(value)) {
      return value;
    }
    const copy: object = Array.isArray(value) ? new Array(value.length) : {};
    copies.set(value, copy);
    for (const key of Object.keys(value)) {
      Object.defineProperty(copy, key, {
        value: visit((value as Record<string, unknown>)[key]),
        configurable: true, enumerable: true, writable: true,
      });
    }
    return copy;
  };
  return visit(root);
}

/** @internal */
export function remoteFunctionCapture(
  descriptor: RemoteFunctionDescriptor,
): RemoteFunctionCapture {
  return { __sparkRemoteFunction: true, descriptor };
}

/** @internal */
export function createParallelizedPlan(
  partitions: readonly (readonly unknown[])[],
): RemoteRDDPlan {
  return { source: { kind: 'parallelized', partitions }, operations: [] };
}

/** @internal */
export function createRangePlan(source: RemoteRDDSource & { readonly kind: 'range' }): RemoteRDDPlan {
  return { source, operations: [] };
}

/** Reads one partition of a plan as a partition of a union. */
export function createUnionPlan(
  plan: RemoteRDDPlan,
  parentPartitionId: number,
  outputPartitionId: number,
): RemoteRDDPlan {
  const { source, operations } = plan;
  // A union of unions reads the innermost partition directly, so that a long
  // chain does not nest one plan per step.
  if (source.kind === 'union' && operations.length === 0) {
    return { source: { ...source, outputPartitionId }, operations: [] };
  }
  return {
    source: {
      kind: 'union',
      parent: selectRemotePartition(plan, parentPartitionId),
      parentPartitionId,
      outputPartitionId,
    },
    operations: [],
  };
}

/** @internal */
export function createCoordinatorPlanProvider<T>(
  numPartitions: number,
  computePartition: (
    partitionId: number,
    evaluation: EvaluationContext,
  ) => AsyncIterable<T>,
): RemoteRDDPlanProvider {
  const partitionKeys = Array.from(
    { length: numPartitions },
    () => Symbol('coordinator-partition'),
  );
  return async (partitionId, evaluation) => {
    const rows = await evaluation.getOrCreate(
      partitionKeys[partitionId],
      async () => {
        const [partition] = await evaluation.runTasks(
          [partitionId],
          (selectedPartition) =>
            collectAsync(
              computePartition(selectedPartition, evaluation),
              evaluation.signal,
            ),
        );
        return partition ?? [];
      },
    );
    return {
      source: {
        kind: 'parallelized',
        partitions: [rows],
        selectedPartitionId: partitionId,
      },
      operations: [],
    };
  };
}

/** @internal */
export function extendRemotePlan(
  plan: RemoteRDDPlan | undefined,
  kind: RemoteOperationKind,
  fn?: Function,
): RemoteRDDPlan | undefined {
  if (plan === undefined) return undefined;
  if (fn === undefined) {
    if (kind !== 'keys' && kind !== 'values' && kind !== 'glom') return undefined;
    return { source: plan.source, operations: [...plan.operations, { kind }] };
  }
  const descriptor = taskFunctions.get(fn);
  if (descriptor === undefined) return undefined;
  return {
    source: plan.source,
    operations: [...plan.operations, { kind, fn: descriptor }],
  };
}

/** @internal */
export function selectRemotePartition(
  plan: RemoteRDDPlan,
  partitionId: number,
): RemoteRDDPlan {
  if (plan.source.kind === 'range') return plan;
  if (plan.source.kind === 'shuffle') {
    if (plan.source.reducePartitionId !== partitionId) {
      throw invalidArgument('Remote shuffle plan was built for a different partition');
    }
    return plan;
  }
  if (plan.source.kind === 'cogroup') {
    if (plan.source.reducePartitionId !== partitionId) {
      throw invalidArgument('Remote cogroup plan was built for a different partition');
    }
    return plan;
  }
  if (plan.source.kind === 'cartesian') {
    if (plan.source.outputPartitionId !== partitionId) {
      throw invalidArgument('Remote cartesian plan was built for a different partition');
    }
    return plan;
  }
  if (plan.source.kind === 'delta' || plan.source.kind === 'lance' || plan.source.kind === 'kafka' || plan.source.kind === 'iceberg' || plan.source.kind === 'files' || plan.source.kind === 'union' || plan.source.kind === 'coalesce') {
    if (plan.source.outputPartitionId !== partitionId) {
      throw invalidArgument('Remote partition-combining plan was built for a different partition');
    }
    return plan;
  }
  if (plan.source.kind === 'zip' || plan.source.kind === 'zipPartitions' ||
      plan.source.kind === 'intersection' || plan.source.kind === 'subtractByKey') {
    if (plan.source.outputPartitionId !== partitionId) {
      throw invalidArgument(`Remote ${plan.source.kind} plan was built for a different partition`);
    }
    return plan;
  }
  if (plan.source.selectedPartitionId !== undefined) {
    if (plan.source.selectedPartitionId !== partitionId) {
      throw invalidArgument('Remote task plan was built for a different partition');
    }
    return plan;
  }
  const partition = plan.source.partitions[partitionId];
  if (partition === undefined) {
    throw invalidArgument(`Remote partition ${partitionId} is outside the source RDD`);
  }
  return {
    source: {
      kind: 'parallelized',
      partitions: [partition],
      selectedPartitionId: partitionId,
    },
    operations: plan.operations,
  };
}

/** Where tasks keep sort runs that do not fit in memory. */
export interface RemoteSpillSpace {
  readonly store: ShuffleBlockStore;
  /** Leftover runs are removed together with this context. */
  readonly contextId: string;
}

export async function executeRemotePlan(
  plan: RemoteRDDPlan,
  sourcePartitionId: number,
  partitionId: number,
  signal: AbortSignal,
  resolveBroadcast?: RemoteBroadcastResolver,
  resolveShuffle?: RemoteShuffleResolver,
  spill?: RemoteSpillSpace,
  readFile?: WorkerFileReader,
  readConnector?: (source: ConnectorPartition) => AsyncIterable<unknown>,
): Promise<AsyncIterable<unknown>> {
  const executeParent = (
    parent: RemoteRDDPlan,
    parentPartitionId: number,
  ): Promise<AsyncIterable<unknown>> => executeRemotePlan(
    parent,
    parent.source.kind === 'parallelized' ? 0 : parentPartitionId,
    parentPartitionId,
    signal,
    resolveBroadcast,
    resolveShuffle,
    spill,
    readFile,
    readConnector,
  );
  const collectParents = async (
    source: Extract<RemoteRDDSource, { readonly kind: 'cartesian' | 'zip' | 'zipPartitions' }>,
  ): Promise<readonly [unknown[], unknown[]]> => {
    const leftRows = await executeParent(source.left, source.leftPartitionId);
    const rightRows = await executeParent(source.right, source.rightPartitionId);
    return [await collectAsync(leftRows, signal), await collectAsync(rightRows, signal)];
  };

  let rows: RowIterator<unknown>;
  if (plan.source.kind === 'delta' || plan.source.kind === 'lance' || plan.source.kind === 'kafka' || plan.source.kind === 'iceberg') {
    if (!readConnector) throw invalidArgument('Worker connector reader is unavailable');
    rows = rowsOf(readConnector(plan.source));
  } else if (plan.source.kind === 'files') {
    if (!readFile) throw invalidArgument('Worker file reader is unavailable');
    const { uris, format } = plan.source;
    rows = format === 'parquet'
      ? rowsOf((await import('./parquet-worker.js')).parquetWorkerRows(
          uris[0], plan.source.size, plan.source.columns, readFile, signal))
      : format === 'checkpoint'
      ? rowsOf(decodeCheckpointPartition(partitionId, signal, () =>
          Readable.from(readFile(uris[0]!), { objectMode: false, signal })))
      : rowsOf(readWorkerFiles(uris, format, readFile, signal, plan.source.range));
  } else if (plan.source.kind === 'parallelized') {
    const partition = plan.source.partitions[sourcePartitionId];
    if (partition === undefined) {
      throw invalidArgument(`Remote source partition ${sourcePartitionId} is outside the source RDD`);
    }
    rows = arrayRows(partition, signal);
  } else if (plan.source.kind === 'range') {
    rows = remoteRangeRows(plan.source, partitionId, signal);
  } else if (plan.source.kind === 'cogroup') {
    if (resolveShuffle === undefined) {
      throw invalidArgument('Remote cogroup shuffle is unavailable on this worker');
    }
    const [leftInput, rightInput] = await Promise.all([
      resolveShuffleValues(resolveShuffle, plan.source.left, signal),
      resolveShuffleValues(resolveShuffle, plan.source.right, signal),
    ]);
    const [leftRows, rightRows] = await Promise.all([
      collectAsync(leftInput, signal),
      collectAsync(rightInput, signal),
    ]);
    const groups = new SparkKeyMap<unknown, readonly [unknown[], unknown[]]>();
    const addRows = (input: unknown[], side: 0 | 1): Promise<void> =>
      drainRows(new RowStream(arrayRows(input)), signal, (row) => {
        const [key, value] = remotePair(row, 'cogroup');
        const structure = keyStructure(key);
        const group = groups.find(key, structure) ?? groups.add(key, [[], []], structure);
        group.value[side].push(value);
      });
    await addRows(leftRows, 0);
    await addRows(rightRows, 1);
    const { records } = groups;
    rows = generatedRows(records.length, signal, (index) => {
      const { key, value } = records[index]!;
      return [key, value] as const;
    });
  } else if (plan.source.kind === 'union') {
    rows = rowsOf(await executeParent(plan.source.parent, plan.source.parentPartitionId));
  } else if (plan.source.kind === 'coalesce') {
    const { parents, parentPartitionIds } = plan.source;
    rows = concatenatedRows(parents.length, (index) => deferredRows(async () => {
      signal.throwIfAborted();
      return rowsOf(await executeParent(parents[index]!, parentPartitionIds[index]!));
    }));
  } else if (plan.source.kind === 'cartesian') {
    const [leftValues, rightValues] = await collectParents(plan.source);
    const width = rightValues.length;
    rows = generatedRows(leftValues.length * width, signal, (index) =>
      [leftValues[Math.floor(index / width)], rightValues[index % width]] as const);
  } else if (plan.source.kind === 'intersection' || plan.source.kind === 'subtractByKey') {
    const keys = await collectKeySet(
      await executeParent(plan.source.right, plan.source.rightPartitionId), signal,
    );
    const left = rowsOf(await executeParent(plan.source.left, plan.source.leftPartitionId));
    rows = plan.source.kind === 'intersection'
      ? filterRows(left, key => keys.has(key), signal)
      : filterRows(left, row => !keys.has(remotePair(row, 'subtractByKey')[0]), signal);
  } else if (plan.source.kind === 'zip') {
    const [leftValues, rightValues] = await collectParents(plan.source);
    if (leftValues.length !== rightValues.length) {
      throw invalidArgument('zip() partition has unequal row counts');
    }
    rows = generatedRows(leftValues.length, signal, (index) =>
      [leftValues[index], rightValues[index]] as const);
  } else if (plan.source.kind === 'zipPartitions') {
    const [leftValues, rightValues] = await collectParents(plan.source);
    const mapper = createRemoteFunction(plan.source.mapper, resolveBroadcast);
    rows = callbackRows([arrayRows(leftValues), arrayRows(rightValues)],
      mapper as PartitionCallback, signal);
  } else {
    if (resolveShuffle === undefined) {
      throw invalidArgument('Remote shuffle source is unavailable on this worker');
    }
    rows = rowsOf(await resolveShuffleValues(resolveShuffle, plan.source, signal));
  }

  for (const operation of plan.operations) {
    signal.throwIfAborted();
    rows = remoteOperationRows(
      operation, rows, partitionId, signal, resolveBroadcast, spill,
    );
  }
  return new RowStream(rows);
}

/** Applies one operation of a remote plan to the rows of a partition. */
function remoteOperationRows(
  operation: RemoteRDDOperation,
  parent: RowIterator<unknown>,
  partitionId: number,
  signal: AbortSignal,
  resolveBroadcast: RemoteBroadcastResolver | undefined,
  spill: RemoteSpillSpace | undefined,
): RowIterator<unknown> {
  const mapper = operation.fn === undefined
    ? undefined
    : createRemoteFunction(operation.fn, resolveBroadcast);
  const sampled = (fractionOf: (row: unknown) => number): RowIterator<unknown> => {
    const random = seededRandom(operation.seed!, partitionId);
    return operation.withReplacement
      ? flatMapRows(parent, (row) => repeatedRows(row, poissonSample(fractionOf(row), random)),
        signal)
      : filterRows(parent, (row) => {
        const fraction = fractionOf(row);
        return random() < fraction;
      }, signal);
  };
  switch (operation.kind) {
    case 'map':
    case 'mapToPair':
      return mapRows(parent, mapper!);
    case 'keyBy':
      return mapRows(parent, (value): MaybePromise<readonly [unknown, unknown]> => {
        const key = mapper!(value);
        return isPromiseLike(key)
          ? Promise.resolve(key).then((resolved) => [resolved, value] as const)
          : [key, value];
      });
    case 'filter':
      return filterRows(parent, mapper as (value: unknown) => MaybePromise<boolean>, signal);
    case 'sample':
      return sampled(() => operation.fraction!);
    case 'sampleByKey': {
      const rates = new SparkKeyMap<unknown, number>();
      for (const [key, fraction] of operation.fractions!) rates.set(key, fraction);
      return sampled((row) => rates.get(remotePair(row, 'sampleByKey')[0]) ?? 0);
    }
    case 'sampleByKeyExactCounts':
      return deferredRows(async () => {
        const counts = new SparkKeyMap<unknown, bigint>();
        await drainRows(new RowStream(parent), signal, (row) => {
          const [key] = remotePair(row, 'exact sample');
          const structure = keyStructure(key);
          const entry = counts.find(key, structure) ?? counts.add(key, 0n, structure);
          entry.value += 1n;
        });
        return arrayRows([[...counts]]);
      });
    case 'sampleByKeyExact':
      return deferredRows(() => exactSampleRows(operation, parent, signal));
    case 'randomSplit': {
      const random = seededRandom(operation.seed!, partitionId);
      return filterRows(parent, () => {
        const selected = random();
        return selected >= operation.lowerBound! && selected < operation.upperBound!;
      }, signal);
    }
    case 'filterByKey': {
      const keys = new SparkKeyMap<unknown, true>().set(operation.key, true);
      return filterRows(parent, (row) => keys.has(remotePair(row, 'key filter')[0]), signal);
    }
    case 'flatMap':
      return flatMapRows(
        parent,
        mapper as (value: unknown) => MaybePromise<SyncOrAsyncIterable<unknown>>,
        signal,
      );
    case 'mapPartitions':
      return callbackRows([parent], mapper as PartitionCallback, signal);
    case 'mapPartitionsWithIndex':
      return callbackRows([parent], (rows: AsyncIterable<unknown>) =>
        (mapper as PartitionCallback)(partitionId, rows), signal);
    case 'pipe': {
      const pipe = operation.pipe!;
      const options: PipeOptions<unknown> = {
        ...(pipe.env === undefined ? {} : { env: pipe.env }),
        ...(pipe.separateWorkingDir === undefined
          ? {}
          : { separateWorkingDir: pipe.separateWorkingDir }),
        ...(pipe.bufferSize === undefined ? {} : { bufferSize: pipe.bufferSize }),
        ...(pipe.encoding === undefined ? {} : { encoding: pipe.encoding }),
        ...(pipe.printPipeContext === undefined
          ? {}
          : {
              printPipeContext: createRemoteFunction(
                pipe.printPipeContext,
                resolveBroadcast,
              ) as NonNullable<PipeOptions<unknown>['printPipeContext']>,
            }),
        ...(pipe.printRDDElement === undefined
          ? {}
          : {
              printRDDElement: createRemoteFunction(
                pipe.printRDDElement,
                resolveBroadcast,
              ) as NonNullable<PipeOptions<unknown>['printRDDElement']>,
            }),
      };
      return rowsOf(pipePartition(new RowStream(parent), pipe.command, options, signal));
    }
    case 'mapValues':
      return mapRows(parent, (row): MaybePromise<readonly [unknown, unknown]> => {
        const [key, value] = row as readonly [unknown, unknown];
        const mapped = mapper!(value);
        return isPromiseLike(mapped)
          ? Promise.resolve(mapped).then((resolved) => [key, resolved] as const)
          : [key, mapped];
      });
    case 'flatMapValues':
      return flatMapRows(parent, (row): MaybePromise<RowStream<unknown>> => {
        const [key, value] = row as readonly [unknown, unknown];
        const expand = (values: unknown): RowStream<unknown> => new RowStream(mapRows(
          rowsOf(values as SyncOrAsyncIterable<unknown>), (item) => [key, item] as const,
        ));
        const mapped = mapper!(value);
        return isPromiseLike(mapped) ? Promise.resolve(mapped).then(expand) : expand(mapped);
      }, signal);
    case 'foreach':
      return deferredRows(async () => {
        await drainRows(new RowStream(parent), signal, mapper!);
        return emptyRows();
      });
    case 'foreachPartition':
      return deferredRows(async () => {
        await mapper!(new RowStream(parent));
        return emptyRows();
      });
    case 'keys':
      return mapRows(parent, (row) => (row as readonly [unknown, unknown])[0]);
    case 'values':
      return mapRows(parent, (row) => (row as readonly [unknown, unknown])[1]);
    case 'glom':
      return deferredRows(async () =>
        arrayRows([await collectAsync(new RowStream(parent), signal)]));
    case 'zipWithIndex': {
      let index = operation.start ?? 0n;
      return mapRows(parent, (value) => [value, index++] as const);
    }
    case 'zipWithUniqueId': {
      let id = BigInt(partitionId);
      const stride = BigInt(operation.numPartitions!);
      return mapRows(parent, (value) => {
        const current = id;
        id += stride;
        return [value, current] as const;
      });
    }
    case 'sortByKey': {
      const compare = (
        left: readonly [unknown, unknown],
        right: readonly [unknown, unknown],
      ): number => {
        const compared = mapper === undefined
          ? compareDefaultKeys(left[0], right[0])
          : mapper(left[0], right[0]) as number;
        if (typeof compared !== 'number' || !Number.isFinite(compared)) {
          throw invalidArgument('Remote sort comparator must return a number that is finite');
        }
        return operation.ascending === false ? -compared : compared;
      };
      if (operation.memoryLimitBytes !== undefined && spill !== undefined) {
        return rowsOf(remoteSortedPairs(
          new RowStream(parent),
          compare,
          operation.memoryLimitBytes,
          spill,
          signal,
          partitionId,
        ));
      }
      return deferredRows(async () => {
        const pairs = await collectAsync(new RowStream(parent), signal);
        return arrayRows((pairs as (readonly [unknown, unknown])[]).sort(compare), signal);
      });
    }
    case 'takeOrdered': {
      const compare = (left: unknown, right: unknown): number => {
        const compared = mapper === undefined
          ? compareDefaultKeys(left, right)
          : mapper(left, right) as number;
        if (typeof compared !== 'number') {
          throw invalidArgument('Remote takeOrdered comparator must return a number');
        }
        return operation.ascending === false ? -compared : compared;
      };
      return deferredRows(async () => {
        const candidates: unknown[] = [];
        await drainRows(new RowStream(parent), signal, (value) => {
          addRemoteOrderedCandidate(candidates, value, operation.limit!, compare);
        });
        return arrayRows(sortValues(candidates, compare), signal);
      });
    }
    case 'combineByKey': {
      const combine = operation.combineByKey;
      if (combine === undefined) {
        throw invalidArgument('Remote combine operation is missing its merge callback');
      }
      const mergeCombiners = createRemoteFunction(combine.mergeCombiners, resolveBroadcast);
      return deferredRows(async () => {
        const groups = new SparkKeyMap<unknown, unknown>();
        await drainRows(new RowStream(parent), signal, (row) => {
          const [key, combiner] = remotePair(row, 'combine');
          const structure = keyStructure(key);
          const entry = groups.find(key, structure);
          if (entry === undefined) {
            groups.add(key, combiner, structure);
            return undefined;
          }
          const merged = mergeCombiners(entry.value, combiner);
          if (isPromiseLike(merged)) {
            return Promise.resolve(merged).then((resolved) => { entry.value = resolved; });
          }
          entry.value = merged;
          return undefined;
        });
        const { records } = groups;
        return generatedRows(records.length, signal, (index) => {
          const { key, value } = records[index]!;
          return [key, value] as const;
        });
      });
    }
  }
}

type PartitionCallback = (...inputs: unknown[]) => MaybePromise<SyncOrAsyncIterable<unknown>>;

function remotePair(row: unknown, input: string): readonly [unknown, unknown] {
  if (!Array.isArray(row) || row.length !== 2) {
    throw invalidArgument(`Remote ${input} input must contain key-value pairs`);
  }
  return row as unknown as readonly [unknown, unknown];
}

async function exactSampleRows(
  operation: RemoteRDDOperation,
  parent: RowIterator<unknown>,
  signal: AbortSignal,
): Promise<RowIterator<unknown>> {
  const selectedByKey = new SparkKeyMap<unknown, {
    readonly stratum: number;
    readonly drawsByIndex: Map<bigint, number[]>;
    position: bigint;
  }>();
  for (const [key, stratum, localIndex, drawIndex] of operation.selections ?? []) {
    const structure = keyStructure(key);
    const { value: selection } = selectedByKey.find(key, structure) ??
      selectedByKey.add(key, { stratum, drawsByIndex: new Map(), position: 0n }, structure);
    const draws = selection.drawsByIndex.get(localIndex);
    if (draws === undefined) selection.drawsByIndex.set(localIndex, [drawIndex]);
    else draws.push(drawIndex);
  }

  const selected: {
    readonly stratum: number;
    readonly drawIndex: number;
    readonly pair: readonly [unknown, unknown];
  }[] = [];
  await drainRows(new RowStream(parent), signal, (row) => {
    const pair = remotePair(row, 'exact sample');
    const selection = selectedByKey.get(pair[0]);
    if (selection === undefined) return;
    for (const drawIndex of selection.drawsByIndex.get(selection.position) ?? []) {
      selected.push({ stratum: selection.stratum, drawIndex, pair });
    }
    selection.position += 1n;
  });
  selected.sort((left, right) =>
    left.stratum - right.stratum || left.drawIndex - right.drawIndex,
  );
  return arrayRows(selected.map(({ pair }) => pair), signal);
}

function addRemoteOrderedCandidate<T>(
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

export function getRemoteBroadcastCaptures(
  plan: RemoteRDDPlan,
  additional: readonly RemoteFunctionDescriptor[] = [],
): readonly RemoteBroadcastCapture[] {
  const captures = new Map<string, RemoteBroadcastCapture>();
  const descriptors = [...additional];
  const visitedPlans = new Set<RemoteRDDPlan>();
  const visitPlan = (current: RemoteRDDPlan): void => {
    if (visitedPlans.has(current)) return;
    visitedPlans.add(current);
    descriptors.push(
      ...current.operations.flatMap((operation) =>
        operation.fn === undefined ? [] : [operation.fn]),
      ...current.operations.flatMap((operation) =>
        operation.combineByKey === undefined
          ? []
          : [operation.combineByKey.mergeCombiners]),
      ...current.operations.flatMap((operation) => [
        ...(operation.pipe?.printPipeContext === undefined
          ? []
          : [operation.pipe.printPipeContext]),
        ...(operation.pipe?.printRDDElement === undefined
          ? []
          : [operation.pipe.printRDDElement]),
      ]),
    );
    if (current.source.kind === 'union') {
      visitPlan(current.source.parent);
    } else if (current.source.kind === 'coalesce') {
      for (const parent of current.source.parents) visitPlan(parent);
    } else if (current.source.kind === 'cartesian' ||
      current.source.kind === 'intersection' || current.source.kind === 'subtractByKey' ||
      current.source.kind === 'zip' ||
      current.source.kind === 'zipPartitions') {
      if (current.source.kind === 'zipPartitions') {
        descriptors.push(current.source.mapper);
      }
      visitPlan(current.source.left);
      visitPlan(current.source.right);
    }
  };
  visitPlan(plan);
  const visited = new Set<RemoteFunctionDescriptor>();
  const visitDescriptor = (descriptor: RemoteFunctionDescriptor): void => {
    if (visited.has(descriptor)) return;
    visited.add(descriptor);
    const addBroadcast = (value: unknown): boolean => {
      if (isRemoteBroadcastCapture(value)) {
        captures.set(`${value.contextId}:${value.id}`, value);
      }
      return false;
    };
    if (descriptor.shared) containsValue(descriptor.captures, addBroadcast);
    for (const capture of Object.values(descriptor.captures)) {
      addBroadcast(capture);
      if (isRemoteFunctionCapture(capture)) visitDescriptor(capture.descriptor);
    }
  };
  for (const descriptor of descriptors) visitDescriptor(descriptor);
  return [...captures.values()];
}

export function createRemoteFunction(
  descriptor: RemoteFunctionDescriptor,
  resolveBroadcast?: RemoteBroadcastResolver,
): (...args: unknown[]) => unknown {
  // The default comparator uses module-local helpers on each worker.
  if (descriptor.source === compareDefaultKeys.toString() &&
    Object.keys(descriptor.captures).length === 0) {
    return compareDefaultKeys;
  }
  const declarations: string[] = [];
  for (const [index, name] of Object.keys(descriptor.captures).entries()) {
    if (!/^[A-Za-z_$][\w$]*$/u.test(name) || name === 'captures' ||
      name === 'TaskContext') {
      throw invalidArgument(
        `Remote task capture ${JSON.stringify(name)} must be a non-reserved JavaScript identifier`,
      );
    }
    declarations.push(`const ${name} = captures[${index}];`);
  }
  try {
    const body = `"use strict"; ${declarations.join('\n')} return (${descriptor.source});`;
    const factory = new Function('captures', 'TaskContext', body) as
      (captures: readonly unknown[], taskContext: typeof TaskContext) => unknown;
    const captures = Object.values(descriptor.captures)
      .map((value) => {
        const resolved = resolveRemoteCapture(value, resolveBroadcast);
        return descriptor.shared && resolved === undefined
          ? mapValues(value, (nested) => resolveRemoteCapture(nested, resolveBroadcast))
          : resolved ?? value;
      });
    const fn = factory(captures, TaskContext);
    if (typeof fn !== 'function') throw new TypeError('Remote task source is not a function');
    return fn as (...args: unknown[]) => unknown;
  } catch (error) {
    throw invalidArgument(
      `Remote task function could not be compiled: ${error instanceof Error ? error.message : String(error)}`,
    );
  }
}

/** Restores a broadcast, accumulator or function, or returns `undefined` for other values. */
function resolveRemoteCapture(
  value: unknown,
  resolveBroadcast?: RemoteBroadcastResolver,
): unknown {
  if (isRemoteBroadcastCapture(value)) {
    return Object.defineProperty({}, 'value', {
      enumerable: true,
      get() {
        if (resolveBroadcast === undefined) {
          throw invalidArgument('Remote broadcast values are available on workers');
        }
        return resolveBroadcast(value.contextId, value.id);
      },
    });
  }
  if (isRemoteFunctionCapture(value)) {
    return createRemoteFunction(value.descriptor, resolveBroadcast);
  }
  if (!isRemoteAccumulatorCapture(value)) return undefined;
  return {
    add(input: unknown): void {
      let normalized: bigint | number;
      if (value.__sparkAccumulator === 'long') {
        if (typeof input === 'bigint') normalized = BigInt.asIntN(64, input);
        else if (typeof input === 'number' && Number.isSafeInteger(input)) {
          normalized = BigInt.asIntN(64, BigInt(input));
        } else {
          throw invalidArgument('LongAccumulator values must be safe integers or bigint values');
        }
      } else if (typeof input === 'number') {
        normalized = input;
      } else {
        throw invalidArgument('DoubleAccumulator values must be numbers');
      }
      TaskContext.get()._recordRemoteAccumulatorUpdate(
        value.id,
        value.__sparkAccumulator,
        normalized,
      );
    },
    value(): never {
      throw invalidArgument('Remote accumulator values are read on the driver');
    },
    sum(): never {
      throw invalidArgument('Remote accumulator values are read on the driver');
    },
    count(): never {
      throw invalidArgument('Remote accumulator values are read on the driver');
    },
    avg(): never {
      throw invalidArgument('Remote accumulator values are read on the driver');
    },
    isZero(): never {
      throw invalidArgument('Remote accumulator values are read on the driver');
    },
  };
}

function isRemoteFunctionCapture(value: unknown): value is RemoteFunctionCapture {
  return value !== null && typeof value === 'object' &&
    (value as { readonly __sparkRemoteFunction?: unknown }).__sparkRemoteFunction === true &&
    typeof (value as { readonly descriptor?: unknown }).descriptor === 'object';
}

export function isRemoteBroadcastCapture(value: unknown): value is RemoteBroadcastCapture {
  return value !== null && typeof value === 'object' &&
    (value as RemoteBroadcastCapture).__sparkBroadcast === true &&
    typeof (value as RemoteBroadcastCapture).contextId === 'string' &&
    (value as RemoteBroadcastCapture).contextId.length > 0 &&
    Number.isSafeInteger((value as RemoteBroadcastCapture).id) &&
    (value as RemoteBroadcastCapture).id >= 0;
}

function isRemoteAccumulatorCapture(value: unknown): value is RemoteAccumulatorCapture {
  return value !== null && typeof value === 'object' &&
    '__sparkAccumulator' in value &&
    ((value as RemoteAccumulatorCapture).__sparkAccumulator === 'long' ||
      (value as RemoteAccumulatorCapture).__sparkAccumulator === 'double') &&
    Number.isSafeInteger((value as RemoteAccumulatorCapture).id) &&
    (value as RemoteAccumulatorCapture).id >= 0;
}

async function* remoteSortedPairs(
  input: AsyncIterable<unknown>,
  compare: (left: readonly [unknown, unknown], right: readonly [unknown, unknown]) => number,
  memoryLimitBytes: number,
  { store, contextId }: RemoteSpillSpace,
  signal: AbortSignal,
  partitionId: number,
): AsyncGenerator<readonly [unknown, unknown], void, unknown> {
  if (!Number.isSafeInteger(memoryLimitBytes) || memoryLimitBytes < 1) {
    throw invalidArgument('Remote sort memory limit must be a positive byte count');
  }
  const shuffleId = `runs-${randomUUID()}`;
  const runs: ShuffleBlockSlice[] = [];
  let chunk: (readonly [unknown, unknown])[] = [];
  let chunkBytes = 0;
  let runIndex = 0;
  const writeRun = async (
    pairs: (readonly [unknown, unknown])[],
    pass = 0,
    group = runIndex,
  ): Promise<ShuffleBlockSlice | undefined> => {
    if (pairs.length === 0) return undefined;
    const sorted = pairs.sort(compare);
    const address: ShuffleBlockAddress = {
      contextId,
      shuffleId,
      mapPartitionId: pass,
      attemptNumber: group,
      reducePartitionId: partitionId,
    };
    let length = 0;
    const parts = (function* (): IterableIterator<Buffer> {
      for (const pair of sorted) {
        signal.throwIfAborted();
        let payload: Buffer;
        try {
          payload = serialize([pair[0], pair[1]]);
        } catch (error) {
          throw new SparkError('TASK_FAILED', 'A remote sort pair cannot be serialized for spilling', {
            cause: error,
          });
        }
        if (payload.byteLength > 0xffff_ffff) {
          throw new SparkError('TASK_FAILED', 'A remote sort pair exceeds the spill record limit');
        }
        const framed = Buffer.allocUnsafe(payload.byteLength + 4);
        framed.writeUInt32BE(payload.byteLength, 0);
        payload.copy(framed, 4);
        length += framed.byteLength;
        yield framed;
      }
    })();
    await store.writeParts(address, parts);
    runIndex += 1;
    return { address, offset: 0, length };
  };
  const flush = async (): Promise<void> => {
    if (chunk.length === 0) return;
    const run = await writeRun(chunk);
    if (run !== undefined) runs.push(run);
    chunk = [];
    chunkBytes = 0;
  };
  const readRun = async function* (
    run: ShuffleBlockSlice,
  ): AsyncGenerator<readonly [unknown, unknown], void, unknown> {
    for await (const bytes of store.readFramedParts(run.address, run.offset, run.length)) {
      signal.throwIfAborted();
      let value: unknown;
      try {
        value = deserialize(bytes);
      } catch (error) {
        throw new SparkError('TASK_FAILED', 'Remote sort spill record is invalid', { cause: error });
      }
      if (!Array.isArray(value) || value.length !== 2) {
        throw new SparkError('TASK_FAILED', 'Remote sort spill record is invalid');
      }
      yield value as unknown as readonly [unknown, unknown];
    }
  };
  const merge = async function* (
    inputRuns: readonly ShuffleBlockSlice[],
  ): AsyncGenerator<readonly [unknown, unknown], void, unknown> {
    const iterators = inputRuns.map((run) => readRun(run));
    const heads: ({ index: number; value: readonly [unknown, unknown] } | undefined)[] = [];
    try {
      for (let index = 0; index < iterators.length; index += 1) {
        const next = await iterators[index]!.next();
        heads[index] = next.done ? undefined : { index, value: next.value };
      }
      for (;;) {
        signal.throwIfAborted();
        let selected: number | undefined;
        for (let index = 0; index < heads.length; index += 1) {
          const candidate = heads[index];
          if (candidate === undefined) continue;
          if (selected === undefined || compare(candidate.value, heads[selected]!.value) < 0) {
            selected = index;
          }
        }
        if (selected === undefined) return;
        const current = heads[selected]!;
        yield current.value;
        const next = await iterators[selected]!.next();
        heads[selected] = next.done ? undefined : { index: selected, value: next.value };
      }
    } finally {
      await Promise.all(iterators.map((iterator) => iterator.return?.()));
    }
  };
  try {
    for await (const value of input) {
      signal.throwIfAborted();
      const pair = remotePair(value, 'sort');
      let serializedBytes: number;
      try {
        serializedBytes = serialize([pair[0], pair[1]]).byteLength + 4;
      } catch (error) {
        throw new SparkError('TASK_FAILED', 'A remote sort pair cannot be serialized for spilling', {
          cause: error,
        });
      }
      if (chunk.length > 0 && chunkBytes + serializedBytes > memoryLimitBytes) {
        await flush();
      }
      if (serializedBytes > memoryLimitBytes) {
        const run = await writeRun([pair]);
        if (run !== undefined) runs.push(run);
        continue;
      }
      chunk.push(pair);
      chunkBytes += serializedBytes;
      if (chunkBytes >= memoryLimitBytes) await flush();
    }
    await flush();
    let mergePass = 1;
    let currentRuns = [...runs];
    while (currentRuns.length > 1) {
      const nextRuns: ShuffleBlockSlice[] = [];
      for (let start = 0; start < currentRuns.length; start += 2) {
        signal.throwIfAborted();
        const group = currentRuns.slice(start, start + 2);
        if (group.length === 1) {
          nextRuns.push(group[0]!);
          continue;
        }
        const address: ShuffleBlockAddress = {
          contextId,
          shuffleId,
          mapPartitionId: mergePass,
          attemptNumber: Math.floor(start / 2),
          reducePartitionId: partitionId,
        };
        let length = 0;
        const merged = merge(group);
        const framed = (async function* (): AsyncGenerator<Buffer, void, unknown> {
          for await (const pair of merged) {
            const payload = serialize([pair[0], pair[1]]);
            const frame = Buffer.allocUnsafe(payload.byteLength + 4);
            frame.writeUInt32BE(payload.byteLength, 0);
            payload.copy(frame, 4);
            length += frame.byteLength;
            yield frame;
          }
        })();
        await store.writeParts(address, framed);
        nextRuns.push({ address, offset: 0, length });
      }
      currentRuns = nextRuns;
      mergePass += 1;
    }
    if (currentRuns.length === 1) yield* readRun(currentRuns[0]!);
  } finally {
    await store.deleteShuffle(contextId, shuffleId);
  }
}

async function resolveShuffleValues(
  resolveShuffle: RemoteShuffleResolver,
  source: RemoteShuffleRDDSource,
  signal: AbortSignal,
): Promise<AsyncIterable<unknown>> {
  const result = await resolveShuffle(source, signal);
  if (result !== null && typeof result === 'object' &&
    Symbol.asyncIterator in result) {
    return result as AsyncIterable<unknown>;
  }
  if (Array.isArray(result)) return new RowStream(arrayRows(result, signal));
  throw invalidArgument('Remote shuffle resolver must return an iterable of records');
}

function remoteRangeRows(
  source: Extract<RemoteRDDSource, { readonly kind: 'range' }>,
  partitionId: number,
  signal: AbortSignal,
): RowIterator<number | bigint> {
  const start = sliceStart(source.length, partitionId, source.numPartitions);
  const end = sliceStart(source.length, partitionId + 1, source.numPartitions);
  return rangeRows(
    source.start + start * source.step,
    source.step,
    end - start,
    source.outputBigInt,
    signal,
  );
}
