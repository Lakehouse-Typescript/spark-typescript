import { invalidArgument, SparkError } from './errors.js';
import { randomUUID } from 'node:crypto';
import { AsyncLocalStorage } from 'node:async_hooks';
import { compileFunction, createContext, type Context } from 'node:vm';
import { deserialize, serialize } from 'node:v8';
import { SparkKeyMap } from './key-map.js';
import { compareValues as compareDefaultKeys, sortValues } from './ordering.js';
import { pipePartition } from './pipe.js';
import type { PipeOptions, PipeTextEncoding } from './pipe.js';
import {
  collectAsync,
  isPromiseLike,
  iterate,
  TaskContext,
  taskCheckpoint,
  type SyncOrAsyncIterable,
} from './execution.js';
import type { EvaluationContext } from './execution.js';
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
  readonly kind: 'shuffle';
  readonly contextId: string;
  readonly shuffleId: string;
  readonly reducePartitionId: number;
  readonly numPartitions: number;
  readonly mapOutputs: readonly RemoteShuffleMapOutput[];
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

export interface RemoteZipRDDSource {
  readonly kind: 'zip';
  readonly left: RemoteRDDPlan;
  readonly right: RemoteRDDPlan;
  readonly leftPartitionId: number;
  readonly rightPartitionId: number;
  readonly outputPartitionId: number;
}

export interface RemoteZipPartitionsRDDSource {
  readonly kind: 'zipPartitions';
  readonly left: RemoteRDDPlan;
  readonly right: RemoteRDDPlan;
  readonly leftPartitionId: number;
  readonly rightPartitionId: number;
  readonly outputPartitionId: number;
  readonly mapper: RemoteFunctionDescriptor;
}

export interface RemoteShuffleOutputDescriptor {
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

export type RemoteRDDSource =
  | {
      readonly kind: 'parallelized';
      readonly partitions: readonly (readonly unknown[])[];
      readonly selectedPartitionId?: number;
    }
  | {
      readonly kind: 'range';
      readonly start: bigint;
      readonly step: bigint;
      readonly baseSize: bigint;
      readonly extraItems: bigint;
      readonly outputBigInt: boolean;
      readonly numPartitions: number;
    }
  | RemoteShuffleRDDSource
  | RemoteCoGroupRDDSource
  | RemoteUnionRDDSource
  | RemoteCoalesceRDDSource
  | RemoteCartesianRDDSource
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
  readonly source: RemoteRDDSource;
  readonly operations: readonly RemoteRDDOperation[];
}

export type RemoteRDDPlanProvider = (
  partitionId: number,
  evaluation: EvaluationContext,
) => Promise<RemoteRDDPlan>;

const taskFunctions = new WeakMap<Function, RemoteFunctionDescriptor>();
const remoteScope = new AsyncLocalStorage<Context>();

/** Gives each task its own JavaScript globals. Tasks still require a trusted worker. */
export function withRemoteTaskScope<T>(operation: () => T): T {
  const scope = createContext({
    console, Buffer, URL, URLSearchParams, TextEncoder, TextDecoder,
    AbortController, AbortSignal, Headers, Request, Response,
    fetch: globalThis.fetch, structuredClone, performance,
    setTimeout, clearTimeout, setInterval, clearInterval, setImmediate, clearImmediate,
    queueMicrotask, process,
  });
  scope.global = scope;
  return remoteScope.run(scope, operation);
}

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

export function defineRemoteTask<F>(
  fn: F,
  captures: Readonly<Record<string, unknown>> = {},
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
  try {
    copiedCaptures = deserialize(serialize(captures)) as Readonly<Record<string, unknown>>;
  } catch (error) {
    throw invalidArgument(
      `task() captures must be serializable: ${error instanceof Error ? error.message : String(error)}`,
    );
  }
  const descriptor = { source, captures: copiedCaptures };
  createRemoteFunction(descriptor);
  taskFunctions.set(fn, descriptor);
  return fn;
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
  if (plan.source.kind === 'union' || plan.source.kind === 'coalesce') {
    if (plan.source.outputPartitionId !== partitionId) {
      throw invalidArgument('Remote partition-combining plan was built for a different partition');
    }
    return plan;
  }
  if (plan.source.kind === 'zip' || plan.source.kind === 'zipPartitions') {
    if (plan.source.outputPartitionId !== partitionId) {
      throw invalidArgument('Remote zip plan was built for a different partition');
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

export async function executeRemotePlan(
  plan: RemoteRDDPlan,
  sourcePartitionId: number,
  partitionId: number,
  signal: AbortSignal,
  resolveBroadcast?: RemoteBroadcastResolver,
  resolveShuffle?: RemoteShuffleResolver,
  spillStore?: ShuffleBlockStore,
): Promise<AsyncIterable<unknown>> {
  let values: AsyncIterable<unknown>;
  if (plan.source.kind === 'parallelized') {
    const partition = plan.source.partitions[sourcePartitionId];
    if (partition === undefined) {
      throw invalidArgument(`Remote source partition ${sourcePartitionId} is outside the source RDD`);
    }
    values = yieldValues(partition, signal);
  } else if (plan.source.kind === 'range') {
    values = rangeValues(plan.source, partitionId, signal);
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
    const groups = new SparkKeyMap<
      unknown,
      { readonly left: unknown[]; readonly right: unknown[] }
    >();
    for (const row of leftRows) {
      signal.throwIfAborted();
      if (!Array.isArray(row) || row.length !== 2) {
        throw invalidArgument('Remote cogroup input must contain key-value pairs');
      }
      const [key, value] = row;
      const group = groups.get(key);
      if (group === undefined) groups.set(key, { left: [value], right: [] });
      else group.left.push(value);
    }
    for (const row of rightRows) {
      signal.throwIfAborted();
      if (!Array.isArray(row) || row.length !== 2) {
        throw invalidArgument('Remote cogroup input must contain key-value pairs');
      }
      const [key, value] = row;
      const group = groups.get(key);
      if (group === undefined) groups.set(key, { left: [], right: [value] });
      else group.right.push(value);
    }
    values = yieldValues(
      [...groups].map(([key, group]) => [key, [group.left, group.right]] as const),
      signal,
    );
  } else if (plan.source.kind === 'union') {
    const rows = await executeRemotePlan(
      plan.source.parent,
      plan.source.parent.source.kind === 'parallelized' ? 0 : plan.source.parentPartitionId,
      plan.source.parentPartitionId,
      signal,
      resolveBroadcast,
      resolveShuffle,
      spillStore,
    );
    values = rows;
  } else if (plan.source.kind === 'coalesce') {
    const source = plan.source;
    values = (async function* () {
      for (let index = 0; index < source.parents.length; index += 1) {
        signal.throwIfAborted();
        const parent = source.parents[index]!;
        const parentPartitionId = source.parentPartitionIds[index]!;
        const rows = await executeRemotePlan(
          parent,
          parent.source.kind === 'parallelized' ? 0 : parentPartitionId,
          parentPartitionId,
          signal,
          resolveBroadcast,
          resolveShuffle,
          spillStore,
        );
        yield* rows;
      }
    })();
  } else if (plan.source.kind === 'cartesian') {
    const leftRows = await executeRemotePlan(
      plan.source.left,
      plan.source.left.source.kind === 'parallelized' ? 0 : plan.source.leftPartitionId,
      plan.source.leftPartitionId,
      signal,
      resolveBroadcast,
      resolveShuffle,
      spillStore,
    );
    const rightRows = await executeRemotePlan(
      plan.source.right,
      plan.source.right.source.kind === 'parallelized' ? 0 : plan.source.rightPartitionId,
      plan.source.rightPartitionId,
      signal,
      resolveBroadcast,
      resolveShuffle,
      spillStore,
    );
    const leftValues = await collectAsync(leftRows, signal);
    const rightValues = await collectAsync(rightRows, signal);
    values = (async function* () {
      for (const left of leftValues) {
        for (const right of rightValues) {
          signal.throwIfAborted();
          yield [left, right] as const;
        }
      }
    })();
  } else if (plan.source.kind === 'zip' || plan.source.kind === 'zipPartitions') {
    const leftRows = await executeRemotePlan(
      plan.source.left,
      plan.source.left.source.kind === 'parallelized' ? 0 : plan.source.leftPartitionId,
      plan.source.leftPartitionId,
      signal,
      resolveBroadcast,
      resolveShuffle,
      spillStore,
    );
    const rightRows = await executeRemotePlan(
      plan.source.right,
      plan.source.right.source.kind === 'parallelized' ? 0 : plan.source.rightPartitionId,
      plan.source.rightPartitionId,
      signal,
      resolveBroadcast,
      resolveShuffle,
      spillStore,
    );
    const leftValues = await collectAsync(leftRows, signal);
    const rightValues = await collectAsync(rightRows, signal);
    if (plan.source.kind === 'zip') {
      if (leftValues.length !== rightValues.length) {
        throw invalidArgument('zip() partition has unequal row counts');
      }
      values = yieldValues(
        leftValues.map((left, index) => [left, rightValues[index]] as const),
        signal,
      );
    } else {
      const mapper = createRemoteFunction(plan.source.mapper, resolveBroadcast);
      values = (async function* () {
        const mapped = await mapper(
          yieldValues(leftValues, signal),
          yieldValues(rightValues, signal),
        ) as SyncOrAsyncIterable<unknown>;
        yield* iterate(mapped);
      })();
    }
  } else {
    if (resolveShuffle === undefined) {
      throw invalidArgument('Remote shuffle source is unavailable on this worker');
    }
    values = await resolveShuffleValues(resolveShuffle, plan.source, signal);
  }

  let processedRows = 0;
  for (const operation of plan.operations) {
    signal.throwIfAborted();
    const mapper = operation.fn === undefined
      ? undefined
      : createRemoteFunction(operation.fn, resolveBroadcast);
    const parent = values;
    switch (operation.kind) {
      case 'map':
      case 'mapToPair':
        values = (async function* () {
          for await (const value of parent) {
            const checkpoint = taskCheckpoint(signal, processedRows++);
            if (checkpoint !== undefined) await checkpoint;
            yield await mapper!(value);
          }
        })();
        break;
      case 'keyBy':
        values = (async function* () {
          for await (const value of parent) {
            const checkpoint = taskCheckpoint(signal, processedRows++);
            if (checkpoint !== undefined) await checkpoint;
            yield [await mapper!(value), value] as const;
          }
        })();
        break;
      case 'filter':
        values = (async function* () {
          for await (const value of parent) {
            const checkpoint = taskCheckpoint(signal, processedRows++);
            if (checkpoint !== undefined) await checkpoint;
            if (await mapper!(value)) yield value;
          }
        })();
        break;
      case 'sample':
        values = (async function* () {
          const random = seededRandom(operation.seed!, partitionId);
          for await (const value of parent) {
            const checkpoint = taskCheckpoint(signal, processedRows++);
            if (checkpoint !== undefined) await checkpoint;
            const copies = operation.withReplacement
              ? poissonSample(operation.fraction!, random)
              : random() < operation.fraction! ? 1 : 0;
            for (let copy = 0; copy < copies; copy += 1) yield value;
          }
        })();
        break;
      case 'sampleByKey':
        values = (async function* () {
          const rates = new SparkKeyMap<unknown, number>();
          for (const [key, fraction] of operation.fractions!) rates.set(key, fraction);
          const random = seededRandom(operation.seed!, partitionId);
          for await (const pair of parent) {
            const checkpoint = taskCheckpoint(signal, processedRows++);
            if (checkpoint !== undefined) await checkpoint;
            if (!Array.isArray(pair) || pair.length !== 2) {
              throw invalidArgument('Remote sampleByKey input must contain key-value pairs');
            }
            const fraction = rates.get(pair[0]) ?? 0;
            const copies = operation.withReplacement
              ? poissonSample(fraction, random)
              : random() < fraction ? 1 : 0;
            for (let copy = 0; copy < copies; copy += 1) yield pair;
          }
        })();
        break;
      case 'sampleByKeyExactCounts':
        values = (async function* () {
          const counts = new SparkKeyMap<unknown, bigint>();
          for await (const row of parent) {
            const checkpoint = taskCheckpoint(signal, processedRows++);
            if (checkpoint !== undefined) await checkpoint;
            if (!Array.isArray(row) || row.length !== 2) {
              throw invalidArgument('Remote exact sample input must contain key-value pairs');
            }
            const key = row[0];
            counts.set(key, (counts.get(key) ?? 0n) + 1n);
          }
          yield [...counts];
        })();
        break;
      case 'sampleByKeyExact':
        values = (async function* () {
          const selectedByKey = new SparkKeyMap<unknown, {
            readonly stratum: number;
            readonly drawsByIndex: Map<bigint, number[]>;
          }>();
          for (const [key, stratum, localIndex, drawIndex] of operation.selections ?? []) {
            let selection = selectedByKey.get(key);
            if (selection === undefined) {
              selection = { stratum, drawsByIndex: new Map() };
              selectedByKey.set(key, selection);
            }
            const draws = selection.drawsByIndex.get(localIndex);
            if (draws === undefined) {
              selection.drawsByIndex.set(localIndex, [drawIndex]);
            } else {
              draws.push(drawIndex);
            }
          }

          const positions = new SparkKeyMap<unknown, bigint>();
          const selected: {
            readonly stratum: number;
            readonly drawIndex: number;
            readonly pair: readonly [unknown, unknown];
          }[] = [];
          for await (const row of parent) {
            const checkpoint = taskCheckpoint(signal, processedRows++);
            if (checkpoint !== undefined) await checkpoint;
            if (!Array.isArray(row) || row.length !== 2) {
              throw invalidArgument('Remote exact sample input must contain key-value pairs');
            }
            const key = row[0];
            const selection = selectedByKey.get(key);
            if (selection === undefined) continue;
            const index = positions.get(key) ?? 0n;
            positions.set(key, index + 1n);
            for (const drawIndex of selection.drawsByIndex.get(index) ?? []) {
              selected.push({
                stratum: selection.stratum,
                drawIndex,
                pair: row as unknown as readonly [unknown, unknown],
              });
            }
          }
          selected.sort((left, right) =>
            left.stratum - right.stratum || left.drawIndex - right.drawIndex,
          );
          for (const entry of selected) yield entry.pair;
        })();
        break;
      case 'randomSplit':
        values = (async function* () {
          const random = seededRandom(operation.seed!, partitionId);
          for await (const value of parent) {
            const checkpoint = taskCheckpoint(signal, processedRows++);
            if (checkpoint !== undefined) await checkpoint;
            const selected = random();
            if (selected >= operation.lowerBound! &&
              selected < operation.upperBound!) yield value;
          }
        })();
        break;
      case 'filterByKey':
        values = (async function* () {
          const keys = new SparkKeyMap<unknown, true>().set(operation.key, true);
          for await (const pair of parent) {
            const checkpoint = taskCheckpoint(signal, processedRows++);
            if (checkpoint !== undefined) await checkpoint;
            if (!Array.isArray(pair) || pair.length !== 2) {
              throw invalidArgument('Remote key filter input must contain key-value pairs');
            }
            if (keys.has(pair[0])) yield pair;
          }
        })();
        break;
      case 'flatMap':
        values = (async function* () {
          for await (const value of parent) {
            const checkpoint = taskCheckpoint(signal, processedRows++);
            if (checkpoint !== undefined) await checkpoint;
            yield* iterate(await mapper!(value) as SyncOrAsyncIterable<unknown>);
          }
        })();
        break;
      case 'mapPartitions':
        values = (async function* () {
          const mapped = await mapper!(parent);
          yield* iterate(mapped as SyncOrAsyncIterable<unknown>);
        })();
        break;
      case 'mapPartitionsWithIndex':
        values = (async function* () {
          const mapped = await mapper!(partitionId, parent);
          yield* iterate(mapped as SyncOrAsyncIterable<unknown>);
        })();
        break;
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
        values = pipePartition(parent, pipe.command, options, signal);
        break;
      }
      case 'mapValues':
        values = (async function* () {
          for await (const pair of parent) {
            const checkpoint = taskCheckpoint(signal, processedRows++);
            if (checkpoint !== undefined) await checkpoint;
            const [key, value] = pair as readonly [unknown, unknown];
            yield [key, await mapper!(value)] as const;
          }
        })();
        break;
      case 'flatMapValues':
        values = (async function* () {
          for await (const pair of parent) {
            const checkpoint = taskCheckpoint(signal, processedRows++);
            if (checkpoint !== undefined) await checkpoint;
            const [key, value] = pair as readonly [unknown, unknown];
            const mapped = await mapper!(value) as SyncOrAsyncIterable<unknown>;
            for await (const item of iterate(mapped)) yield [key, item] as const;
          }
        })();
        break;
      case 'foreach':
        values = (async function* () {
          for await (const value of parent) {
            const checkpoint = taskCheckpoint(signal, processedRows++);
            if (checkpoint !== undefined) await checkpoint;
            await mapper!(value);
          }
        })();
        break;
      case 'foreachPartition':
        values = (async function* () {
          await mapper!(parent);
        })();
        break;
      case 'keys':
        values = (async function* () {
          for await (const pair of parent) {
            const checkpoint = taskCheckpoint(signal, processedRows++);
            if (checkpoint !== undefined) await checkpoint;
            yield (pair as readonly [unknown, unknown])[0];
          }
        })();
        break;
      case 'values':
        values = (async function* () {
          for await (const pair of parent) {
            const checkpoint = taskCheckpoint(signal, processedRows++);
            if (checkpoint !== undefined) await checkpoint;
            yield (pair as readonly [unknown, unknown])[1];
          }
        })();
        break;
      case 'glom':
        values = (async function* () {
          yield await collectAsync(parent, signal);
        })();
        break;
      case 'zipWithIndex':
        values = (async function* () {
          let index = operation.start ?? 0n;
          for await (const value of parent) {
            const checkpoint = taskCheckpoint(signal, processedRows++);
            if (checkpoint !== undefined) await checkpoint;
            yield [value, index] as const;
            index += 1n;
          }
        })();
        break;
      case 'zipWithUniqueId':
        values = (async function* () {
          let rowIndex = 0n;
          const partitionIndex = BigInt(partitionId);
          const partitionStride = BigInt(operation.numPartitions!);
          for await (const value of parent) {
            const checkpoint = taskCheckpoint(signal, processedRows++);
            if (checkpoint !== undefined) await checkpoint;
            yield [value, partitionIndex + rowIndex * partitionStride] as const;
            rowIndex += 1n;
          }
        })();
        break;
      case 'sortByKey':
        values = (async function* () {
          const compare = (left: readonly [unknown, unknown], right: readonly [unknown, unknown]): number => {
            const compared = mapper === undefined
              ? compareDefaultKeys(left[0], right[0])
              : mapper(left[0], right[0]) as number;
            if (typeof compared !== 'number' || !Number.isFinite(compared)) {
              throw invalidArgument('Remote sort comparator must return a number that is finite');
            }
            return operation.ascending === false ? -compared : compared;
          };
          if (operation.memoryLimitBytes !== undefined && spillStore !== undefined) {
            yield* remoteSortedPairs(
              parent,
              compare,
              operation.memoryLimitBytes,
              spillStore,
              signal,
              partitionId,
            );
            return;
          }
          const pairs = await collectAsync(parent, signal) as (readonly [unknown, unknown])[];
          pairs.sort(compare);
          yield* pairs;
        })();
        break;
      case 'takeOrdered':
        values = (async function* () {
          const compare = (left: unknown, right: unknown): number => {
            const compared = mapper === undefined
              ? compareDefaultKeys(left, right)
              : mapper(left, right) as number;
            if (typeof compared !== 'number') {
              throw invalidArgument('Remote takeOrdered comparator must return a number');
            }
            return operation.ascending === false ? -compared : compared;
          };
          const candidates: unknown[] = [];
          for await (const value of parent) {
            const checkpoint = taskCheckpoint(signal, processedRows++);
            if (checkpoint !== undefined) await checkpoint;
            addRemoteOrderedCandidate(candidates, value, operation.limit!, compare);
          }
          yield* sortValues(candidates, compare);
        })();
        break;
      case 'combineByKey': {
        const combine = operation.combineByKey;
        if (combine === undefined) {
          throw invalidArgument('Remote combine operation is missing its merge callback');
        }
        const mergeCombiners = createRemoteFunction(
          combine.mergeCombiners,
          resolveBroadcast,
        );
        values = (async function* () {
          const groups = new SparkKeyMap<unknown, unknown>();
          for await (const row of parent) {
            const checkpoint = taskCheckpoint(signal, processedRows++);
            if (checkpoint !== undefined) await checkpoint;
            if (!Array.isArray(row) || row.length !== 2) {
              throw invalidArgument('Remote combine input must contain key-value pairs');
            }
            const [key, combiner] = row;
            if (groups.has(key)) {
              const pending = mergeCombiners(groups.get(key), combiner);
              groups.set(key, isPromiseLike(pending) ? await pending : pending);
            } else {
              groups.set(key, combiner);
            }
          }
          for (const pair of groups) yield pair;
        })();
        break;
      }
    }
  }

  return values;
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
    for (const capture of Object.values(descriptor.captures)) {
      if (isRemoteBroadcastCapture(capture)) {
        captures.set(`${capture.contextId}:${capture.id}`, capture);
      } else if (isRemoteFunctionCapture(capture)) {
        visitDescriptor(capture.descriptor);
      }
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
    const scope = remoteScope.getStore();
    const factory = (scope === undefined
      ? new Function('captures', 'TaskContext', body)
      : compileFunction(body, ['captures', 'TaskContext'], { parsingContext: scope })
    ) as (captures: readonly unknown[], taskContext: typeof TaskContext) => unknown;
    const captures = Object.values(descriptor.captures)
      .map((value) => resolveRemoteCapture(value, resolveBroadcast));
    const fn = factory(captures, TaskContext);
    if (typeof fn !== 'function') throw new TypeError('Remote task source is not a function');
    return fn as (...args: unknown[]) => unknown;
  } catch (error) {
    throw invalidArgument(
      `Remote task function could not be compiled: ${error instanceof Error ? error.message : String(error)}`,
    );
  }
}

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
  if (!isRemoteAccumulatorCapture(value)) return value;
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
  store: ShuffleBlockStore,
  signal: AbortSignal,
  partitionId: number,
): AsyncGenerator<readonly [unknown, unknown], void, unknown> {
  if (!Number.isSafeInteger(memoryLimitBytes) || memoryLimitBytes < 1) {
    throw invalidArgument('Remote sort memory limit must be a positive byte count');
  }
  const contextId = 'remote-sort';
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
      if (!Array.isArray(value) || value.length !== 2) {
        throw invalidArgument('Remote sort input must contain key-value pairs');
      }
      const pair = value as unknown as readonly [unknown, unknown];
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

async function* yieldValues(
  values: readonly unknown[],
  signal: AbortSignal,
): AsyncGenerator<unknown, void, unknown> {
  let rows = 0;
  for (const value of values) {
    const checkpoint = taskCheckpoint(signal, rows++);
    if (checkpoint !== undefined) await checkpoint;
    yield value;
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
  if (Array.isArray(result)) return yieldValues(result, signal);
  throw invalidArgument('Remote shuffle resolver must return an iterable of records');
}

async function* rangeValues(
  source: Extract<RemoteRDDSource, { readonly kind: 'range' }>,
  partitionId: number,
  signal: AbortSignal,
): AsyncGenerator<unknown, void, unknown> {
  const index = BigInt(partitionId);
  const partitionSize = source.baseSize + (index < source.extraItems ? 1n : 0n);
  const offset = index * source.baseSize +
    (index < source.extraItems ? index : source.extraItems);
  let value = source.start + offset * source.step;
  let rows = 0;
  for (let emitted = 0n; emitted < partitionSize; emitted += 1n) {
    const checkpoint = taskCheckpoint(signal, rows++);
    if (checkpoint !== undefined) await checkpoint;
    yield source.outputBigInt ? value : Number(value);
    value += source.step;
  }
}
