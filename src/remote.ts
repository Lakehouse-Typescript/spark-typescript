import { invalidArgument } from './errors.js';
import { deserialize, serialize } from 'node:v8';
import { SparkKeyMap } from './key-map.js';
import { pipePartition } from './pipe.js';
import type { PipeOptions, PipeTextEncoding } from './pipe.js';
import {
  collectAsync,
  iterate,
  TaskContext,
  type SyncOrAsyncIterable,
} from './execution.js';
import type { EvaluationContext } from './execution.js';
import { poissonSample, seededRandom } from './sampling.js';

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
) => Promise<readonly unknown[]>;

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
): Promise<unknown[]> {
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
    const [leftRows, rightRows] = await Promise.all([
      resolveShuffle(plan.source.left, signal),
      resolveShuffle(plan.source.right, signal),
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
    );
    values = yieldValues(rows, signal);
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
        );
        yield* yieldValues(rows, signal);
      }
    })();
  } else if (plan.source.kind === 'cartesian') {
    const [leftRows, rightRows] = await Promise.all([
      executeRemotePlan(
        plan.source.left,
        plan.source.left.source.kind === 'parallelized' ? 0 : plan.source.leftPartitionId,
        plan.source.leftPartitionId,
        signal,
        resolveBroadcast,
        resolveShuffle,
      ),
      executeRemotePlan(
        plan.source.right,
        plan.source.right.source.kind === 'parallelized' ? 0 : plan.source.rightPartitionId,
        plan.source.rightPartitionId,
        signal,
        resolveBroadcast,
        resolveShuffle,
      ),
    ]);
    values = (async function* () {
      for (const left of leftRows) {
        for (const right of rightRows) {
          signal.throwIfAborted();
          yield [left, right] as const;
        }
      }
    })();
  } else if (plan.source.kind === 'zip' || plan.source.kind === 'zipPartitions') {
    const [leftRows, rightRows] = await Promise.all([
      executeRemotePlan(
        plan.source.left,
        plan.source.left.source.kind === 'parallelized' ? 0 : plan.source.leftPartitionId,
        plan.source.leftPartitionId,
        signal,
        resolveBroadcast,
        resolveShuffle,
      ),
      executeRemotePlan(
        plan.source.right,
        plan.source.right.source.kind === 'parallelized' ? 0 : plan.source.rightPartitionId,
        plan.source.rightPartitionId,
        signal,
        resolveBroadcast,
        resolveShuffle,
      ),
    ]);
    if (plan.source.kind === 'zip') {
      if (leftRows.length !== rightRows.length) {
        throw invalidArgument('zip() partition has unequal row counts');
      }
      values = yieldValues(
        leftRows.map((left, index) => [left, rightRows[index]] as const),
        signal,
      );
    } else {
      const mapper = createRemoteFunction(plan.source.mapper, resolveBroadcast);
      values = (async function* () {
        const mapped = await mapper(
          yieldValues(leftRows, signal),
          yieldValues(rightRows, signal),
        ) as SyncOrAsyncIterable<unknown>;
        yield* iterate(mapped);
      })();
    }
  } else {
    if (resolveShuffle === undefined) {
      throw invalidArgument('Remote shuffle source is unavailable on this worker');
    }
    values = yieldValues(await resolveShuffle(plan.source, signal), signal);
  }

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
            signal.throwIfAborted();
            yield await mapper!(value);
          }
        })();
        break;
      case 'keyBy':
        values = (async function* () {
          for await (const value of parent) {
            signal.throwIfAborted();
            yield [await mapper!(value), value] as const;
          }
        })();
        break;
      case 'filter':
        values = (async function* () {
          for await (const value of parent) {
            signal.throwIfAborted();
            if (await mapper!(value)) yield value;
          }
        })();
        break;
      case 'sample':
        values = (async function* () {
          const random = seededRandom(operation.seed!, partitionId);
          for await (const value of parent) {
            signal.throwIfAborted();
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
            signal.throwIfAborted();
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
            signal.throwIfAborted();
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
            signal.throwIfAborted();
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
            signal.throwIfAborted();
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
            signal.throwIfAborted();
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
            signal.throwIfAborted();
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
            signal.throwIfAborted();
            const [key, value] = pair as readonly [unknown, unknown];
            yield [key, await mapper!(value)] as const;
          }
        })();
        break;
      case 'flatMapValues':
        values = (async function* () {
          for await (const pair of parent) {
            signal.throwIfAborted();
            const [key, value] = pair as readonly [unknown, unknown];
            const mapped = await mapper!(value) as SyncOrAsyncIterable<unknown>;
            for await (const item of iterate(mapped)) yield [key, item] as const;
          }
        })();
        break;
      case 'foreach':
        values = (async function* () {
          for await (const value of parent) {
            signal.throwIfAborted();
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
            signal.throwIfAborted();
            yield (pair as readonly [unknown, unknown])[0];
          }
        })();
        break;
      case 'values':
        values = (async function* () {
          for await (const pair of parent) {
            signal.throwIfAborted();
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
            signal.throwIfAborted();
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
            signal.throwIfAborted();
            yield [value, partitionIndex + rowIndex * partitionStride] as const;
            rowIndex += 1n;
          }
        })();
        break;
      case 'sortByKey':
        values = (async function* () {
          const pairs = await collectAsync(parent, signal) as (readonly [unknown, unknown])[];
          pairs.sort((left, right) => {
            signal.throwIfAborted();
            const compared = mapper === undefined
              ? compareDefaultKeys(left[0], right[0])
              : mapper(left[0], right[0]) as number;
            if (typeof compared !== 'number') {
              throw invalidArgument('Remote sort comparator must return a number');
            }
            return operation.ascending === false ? -compared : compared;
          });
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
            signal.throwIfAborted();
            addRemoteOrderedCandidate(candidates, value, operation.limit!, compare);
          }
          candidates.sort(compare);
          yield* candidates;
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
            signal.throwIfAborted();
            if (!Array.isArray(row) || row.length !== 2) {
              throw invalidArgument('Remote combine input must contain key-value pairs');
            }
            const [key, combiner] = row;
            if (groups.has(key)) {
              groups.set(key, await mergeCombiners(groups.get(key), combiner));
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

  return collectAsync(values, signal);
}

function compareDefaultKeys(left: unknown, right: unknown): number {
  if (Object.is(left, right)) return 0;
  if (left === null || left === undefined) return -1;
  if (right === null || right === undefined) return 1;
  if (typeof left === 'number' && typeof right === 'number') {
    if (Number.isNaN(left)) return Number.isNaN(right) ? 0 : 1;
    if (Number.isNaN(right)) return -1;
    if (left === 0 && right === 0) return Object.is(left, -0) ? -1 : 1;
    return left < right ? -1 : 1;
  }
  if (typeof left === 'bigint' && typeof right === 'bigint') {
    return left < right ? -1 : 1;
  }
  if (typeof left === 'string' && typeof right === 'string') {
    return left < right ? -1 : 1;
  }
  if (left instanceof Date && right instanceof Date) {
    const leftTime = left.getTime();
    const rightTime = right.getTime();
    if (Number.isNaN(leftTime)) return Number.isNaN(rightTime) ? 0 : 1;
    if (Number.isNaN(rightTime)) return -1;
    return leftTime < rightTime ? -1 : leftTime > rightTime ? 1 : 0;
  }
  const leftText = String(left);
  const rightText = String(right);
  return leftText < rightText ? -1 : leftText > rightText ? 1 : 0;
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
    const factory = new Function(
      'captures',
      'TaskContext',
      `"use strict"; ${declarations.join('\n')} return (${descriptor.source});`,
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

async function* yieldValues(
  values: readonly unknown[],
  signal: AbortSignal,
): AsyncGenerator<unknown, void, unknown> {
  for (const value of values) {
    signal.throwIfAborted();
    yield value;
  }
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
  for (let emitted = 0n; emitted < partitionSize; emitted += 1n) {
    signal.throwIfAborted();
    yield source.outputBigInt ? value : Number(value);
    value += source.step;
  }
}
