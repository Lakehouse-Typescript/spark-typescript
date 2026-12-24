import { writeSeekable } from './seekable-zstd.js';
import { encodeCheckpoint, writeCheckpointFile } from './checkpoint.js';
import { randomUUID } from 'node:crypto';
import { rm } from 'node:fs/promises';
import { join } from 'node:path';
import { formatTextRow } from './text-lines.js';
import { encodeText, writeTextRows } from './text-output.js';
import { inspect } from 'node:util';
import { deserialize, serialize } from 'node:v8';
import { invalidArgument, SparkError } from './errors.js';
import { collectAsync, TaskContext } from './execution.js';
import { INTERNAL_FACTORY_TOKEN } from './internal.js';
import { keyStructure, SparkKeyMap } from './key-map.js';
import { defaultEntryPartition, defaultPartition } from './partitioner.js';
import {
  createRemoteFunction,
  executeRemotePlan,
  getRemoteBroadcastCaptures,
  type RemoteBroadcastCapture,
  type RemoteShuffleOutputDescriptor,
  type RemoteShuffleRDDSource,
} from './remote.js';
import {
  validateShuffleBlockUpload,
  validateTaskRequest,
  type RemoteShuffleBlockUpload,
  type RemoteTaskRequest,
} from './remote-validation.js';
import {
  arrayRows,
  drainRows,
  flatMapRows,
  isPromiseLike,
  RowStream,
  type MaybePromise,
} from './rows.js';
import { MissingBroadcastError } from './executor-health.js';
import { ShuffleFetchError } from './shuffle-fetch.js';
import type { ShuffleBlockAddress, ShuffleBlockStore } from './shuffle-store.js';
import { copyShuffleValue } from './shuffle-value.js';

/** A block of a map output, as named by the plan of a reduce task. */
export interface ShuffleBlockRequest {
  readonly source: Pick<RemoteShuffleRDDSource,
    'contextId' | 'shuffleId' | 'numPartitions' | 'fetchTimeoutMs'>;
  readonly mapOutput: RemoteShuffleRDDSource['mapOutputs'][number];
  readonly partition: number;
  readonly chunkIndex: number;
}

/** What a task needs from the worker process that runs it. */
export interface RemoteTaskServices {
  beginUpload?(uri: string, attempt: string): Promise<Pick<import('./file-system.js').StageWriter, 'write' | 'finish'> | undefined>;
  upload?(uri: string, attempt: string): Promise<void>;
  readonly readConnector?: (source: import('./remote.js').ConnectorPartition) => AsyncIterable<unknown>;
  readonly readFile?: import('./file-input.js').WorkerFileReader;
  readonly store: ShuffleBlockStore;
  readonly maxRequestBytes: number;
  readonly maxResponseBytes: number;
  /** Loads a broadcast value, or returns `undefined` when the worker has none. */
  loadBroadcast(
    capture: RemoteBroadcastCapture,
  ): Promise<{ readonly value: unknown } | undefined>;
  readBlock(request: ShuffleBlockRequest): Promise<Uint8Array>;
}

export interface RemoteTaskReply {
  readonly status: 200 | 400 | 413 | 500;
  /** An encoded task result, or an error message for statuses 400 and 413. */
  readonly body: Uint8Array | string;
}

/** An error description that survives the trip to the driver. */
export interface RemoteTaskFailure {
  readonly name: string;
  readonly message: string;
  readonly code?: string | undefined;
  readonly stack?: string | undefined;
  readonly shuffleFetch?: unknown;
  readonly missingBroadcasts?: readonly number[] | undefined;
}

/** Callbacks can throw errors whose properties are not text or cannot be read. */
function readText(read: () => unknown): string {
  try {
    const value = read();
    return typeof value === 'string' ? value : inspect(value);
  } catch {
    return 'Unknown error';
  }
}

export function describeTaskFailure(error: unknown): RemoteTaskFailure {
  if (!(error instanceof Error)) return { name: 'Error', message: readText(() => error) };
  const stack = readText(() => error.stack ?? '');
  return {
    name: readText(() => error.name),
    message: readText(() => error.message),
    ...(error instanceof SparkError ? { code: error.code } : {}),
    ...(stack === '' ? {} : { stack }),
    ...(error instanceof ShuffleFetchError ? { shuffleFetch: error.failure } : {}),
    ...(error instanceof MissingBroadcastError ? { missingBroadcasts: error.ids } : {}),
  };
}

export function failedTaskReply(error: unknown): RemoteTaskReply {
  return { status: 500, body: serialize({ ok: false, error: describeTaskFailure(error) }) };
}

/** Runs one encoded task and encodes its result. */
export async function runRemoteTask(
  request: Uint8Array,
  services: RemoteTaskServices,
  signal: AbortSignal,
): Promise<RemoteTaskReply> {
  let task: RemoteTaskRequest;
  try {
    task = deserialize(request) as RemoteTaskRequest;
    validateTaskRequest(task);
  } catch (error) {
    return { status: 400, body: error instanceof Error ? error.message : inspect(error) };
  }
  try {
    const context = TaskContext._create(INTERNAL_FACTORY_TOKEN, {
      jobId: task.jobId,
      stageId: task.stageId,
      partitionId: task.partitionId,
      attemptNumber: task.attemptNumber,
      signal,
    });
    const result = await TaskContext.run(context, () => executeTask(task, services, signal));
    signal.throwIfAborted();
    const payload = serialize({
      ok: true,
      ...result,
      accumulatorUpdates: context._getRemoteAccumulatorUpdates(),
    });
    return payload.byteLength > services.maxResponseBytes
      ? { status: 413, body: 'Worker response exceeds the configured byte limit' }
      : { status: 200, body: payload };
  } catch (error) {
    return failedTaskReply(error);
  }
}

async function executeTask(
  task: RemoteTaskRequest,
  services: RemoteTaskServices,
  signal: AbortSignal,
): Promise<{ readonly result: readonly unknown[]; readonly blockCounts?: readonly number[]; readonly blockBytes?: readonly number[] }> {
  const { shuffleOutput } = task;
  const getBroadcast = await loadBroadcasts(task, services);
  signal.throwIfAborted();
  const values = await executeRemotePlan(
    task.plan,
    task.plan.source.kind === 'parallelized' ? 0 : task.partitionId,
    task.partitionId,
    signal,
    getBroadcast,
    (source) => readShufflePartition(source, services, signal),
    { store: services.store, contextId: task.contextId ?? 'remote-sort' },
    services.readFile,
    services.readConnector,
  );
  if (task.plan.output !== undefined) {
    if (!services.upload || shuffleOutput) throw invalidArgument('Invalid worker output task');
    const attempt = randomUUID();
    const writer = await services.beginUpload?.(task.plan.output.uri, attempt);
    const decoding = task.plan.source.kind === 'files' && task.plan.source.format === 'decoded';
    if (decoding && !writer) throw invalidArgument('Distributed decompression needs a streaming writer');
    if (writer) {
      if (decoding) {
        await writeSeekable(values, writer.write, signal);
      } else if (task.plan.output.checkpoint) await encodeCheckpoint(TaskContext.get(), values, writer.write);
      else await encodeText(values, formatTextRow, signal, writer.write);
      signal.throwIfAborted();
      await writer.finish();
      return { result: [attempt] };
    }
    const local = join(services.store.directory, 'output-' + attempt);
    try {
      if (task.plan.output.checkpoint) await writeCheckpointFile(local, TaskContext.get(), values);
      else await writeTextRows(local, values, formatTextRow, signal);
      signal.throwIfAborted();
      await services.upload(task.plan.output.uri, attempt);
      return { result: [attempt] };
    } finally { await rm(local, { force: true }); }
  }
  if (shuffleOutput === undefined) return { result: await collectAsync(values, signal) };
  const { blockCounts, recordCount, blockBytes } =
    await writeShufflePartitions(task, shuffleOutput, values, services, getBroadcast, signal);
  return {
    result: shuffleOutput.partitionMode === 'roundRobin' ? [recordCount] : [],
    blockCounts,
    ...(blockBytes && { blockBytes }),
  };
}

/** Loads every broadcast a task captures, so that callbacks can read them synchronously. */
async function loadBroadcasts(
  { plan, shuffleOutput }: RemoteTaskRequest,
  services: RemoteTaskServices,
): Promise<(contextId: string, id: number) => unknown> {
  const captures = getRemoteBroadcastCaptures(plan, [
    shuffleOutput?.partitioner,
    shuffleOutput?.mapSideCombine?.createCombiner,
    shuffleOutput?.mapSideCombine?.mergeValue,
  ].filter((descriptor) => descriptor !== undefined));
  const values = new Map<string, unknown>();
  const missing: number[] = [];
  await Promise.all(captures.map(async (capture) => {
    const loaded = await services.loadBroadcast(capture);
    if (loaded === undefined) missing.push(capture.id);
    else values.set(broadcastKey(capture.contextId, capture.id), loaded.value);
  }));
  if (missing.length > 0) {
    missing.sort((left, right) => left - right);
    throw new MissingBroadcastError(
      `Broadcast ${missing.join(', ')} is not available on this worker`, missing,
    );
  }
  return (contextId, id) => values.get(broadcastKey(contextId, id));
}

export function broadcastKey(contextId: string, id: number): string {
  return `${contextId}:${id}`;
}

async function writeShufflePartitions(
  task: RemoteTaskRequest,
  output: RemoteShuffleOutputDescriptor,
  values: AsyncIterable<unknown>,
  services: RemoteTaskServices,
  getBroadcast: (contextId: string, id: number) => unknown,
  signal: AbortSignal,
): Promise<{ readonly blockCounts: readonly number[]; readonly recordCount: number; readonly blockBytes: number[] | undefined }> {
  const { numPartitions, mapSideCombine } = output;
  const maxBlockBytes = Math.min(services.maxRequestBytes, services.maxResponseBytes);
  const partitioner = output.partitioner === undefined
    ? undefined
    : createRemoteFunction(output.partitioner, getBroadcast);
  const buckets = new Map<number, unknown[]>();
  const blockBytes = output.measureBytes ? Array<number>(numPartitions).fill(0) : undefined;
  const blockCounts = Array.from({ length: numPartitions }, () => 0);
  const maxBufferedBytes =
    Math.max(1, Math.min(output.maxBufferedBytes ?? 1024 * 1024, maxBlockBytes));
  let bufferedBytes = 0;
  let recordCount = 0;

  const flushBuckets = async (): Promise<void> => {
    for (const [reducePartitionId, records] of buckets) {
      signal.throwIfAborted();
      const chunkIndex = blockCounts[reducePartitionId]!;
      const address: ShuffleBlockAddress = {
        contextId: output.contextId,
        shuffleId: output.shuffleId,
        mapPartitionId: task.partitionId,
        attemptNumber: task.attemptNumber,
        reducePartitionId,
        chunkIndex,
      };
      const body = serialize({ address, records });
      if (body.byteLength > maxBlockBytes) {
        throw invalidArgument('Remote shuffle block exceeds the configured worker byte limit');
      }
      await services.store.write(address, body);
      if (blockBytes) blockBytes[reducePartitionId] = blockBytes[reducePartitionId]! + body.byteLength;
      blockCounts[reducePartitionId] = chunkIndex + 1;
    }
    buckets.clear();
    bufferedBytes = 0;
  };
  const placeRecord = (
    target: number,
    record: unknown,
    size: number,
  ): Promise<void> | undefined => {
    const records = buckets.get(target);
    if (records === undefined) buckets.set(target, [record]);
    else records.push(record);
    bufferedBytes += size;
    return bufferedBytes >= maxBufferedBytes ? flushBuckets() : undefined;
  };
  const addRecord = (target: number, record: unknown): Promise<void> | undefined => {
    const size = shuffleRecordBytes(record);
    return bufferedBytes > 0 && bufferedBytes + size > maxBufferedBytes
      ? flushBuckets().then(() => placeRecord(target, record, size))
      : placeRecord(target, record, size);
  };
  const addTo = (
    target: MaybePromise<number>,
    record: unknown,
  ): Promise<void> | undefined => isPromiseLike(target)
    ? target.then((resolved) => addRecord(resolved, record))
    : addRecord(target, record);
  const requireTarget = (target: unknown): number => {
    if (typeof target !== 'number' || !Number.isSafeInteger(target) ||
      target < 0 || target >= numPartitions) {
      throw invalidArgument(
        `Partitioner returned ${String(target)}; expected an index from 0 to ${numPartitions - 1}`,
      );
    }
    return target;
  };
  const customTarget = (key: unknown): MaybePromise<number> => {
    const target = partitioner!(key, numPartitions);
    return isPromiseLike(target) ? Promise.resolve(target).then(requireTarget) : requireTarget(target);
  };

  if (output.partitionMode === 'roundRobin') {
    let target = task.partitionId % numPartitions;
    await drainRows(values, signal, (record) => {
      const current = target;
      target = (target + 1) % numPartitions;
      recordCount += 1;
      return addRecord(current, record);
    });
  } else if (mapSideCombine === undefined) {
    await drainRows(values, signal, (record) => {
      const [key] = shufflePair(record);
      recordCount += 1;
      return addTo(
        partitioner === undefined ? defaultPartition(key, numPartitions) : customTarget(key),
        record,
      );
    });
  } else {
    const createCombiner = createRemoteFunction(mapSideCombine.createCombiner, getBroadcast);
    const mergeValue = createRemoteFunction(mapSideCombine.mergeValue, getBroadcast);
    const groups = new SparkKeyMap<unknown, unknown>();
    await drainRows(values, signal, (record) => {
      const [key, value] = shufflePair(record);
      const structure = keyStructure(key);
      const entry = groups.find(key, structure);
      recordCount += 1;
      const store = (combiner: unknown): void => {
        if (entry === undefined) groups.add(key, combiner, structure);
        else entry.value = combiner;
      };
      const combined = entry === undefined
        ? createCombiner(value)
        : mergeValue(entry.value, value);
      return isPromiseLike(combined) ? Promise.resolve(combined).then(store) : store(combined);
    });
    await drainRows(new RowStream(arrayRows(groups.records)), signal, (entry) => addTo(
      partitioner === undefined
        ? defaultEntryPartition(entry, numPartitions)
        : customTarget(entry.key),
      [entry.key, entry.value],
    ));
  }
  await flushBuckets();
  return { blockCounts, recordCount, blockBytes };
}

function shufflePair(value: unknown): readonly [unknown, unknown] {
  if (!Array.isArray(value) || value.length !== 2) {
    throw invalidArgument('Remote shuffle map output must contain key-value pairs');
  }
  return value as unknown as readonly [unknown, unknown];
}

/**
 * Returns an upper bound for the space a record takes up in a shuffle block.
 * Records with nested values are checked first, because serialization would
 * silently turn class instances into plain objects.
 */
function shuffleRecordBytes(record: unknown): number {
  const bytes = primitiveBytes(record) ?? tupleBytes(record);
  if (bytes !== undefined) return bytes + 64;
  copyShuffleValue(record);
  return serialize(record).byteLength + 64;
}

function tupleBytes(value: unknown): number | undefined {
  if (!Array.isArray(value) || value.length > 16) return undefined;
  let total = 16;
  for (const item of value) {
    const bytes = primitiveBytes(item);
    if (bytes === undefined) return undefined;
    total += bytes;
  }
  return total;
}

function primitiveBytes(value: unknown): number | undefined {
  switch (typeof value) {
    // Two bytes per character, plus a type tag, a length and padding.
    case 'string': return value.length * 2 + 8;
    case 'number': return 9;
    case 'boolean':
    case 'undefined': return 1;
    default: return value === null ? 1 : undefined;
  }
}

function readShufflePartition(
  source: RemoteShuffleRDDSource,
  services: RemoteTaskServices,
  signal: AbortSignal,
): AsyncIterable<unknown> {
  const { contextId, shuffleId, numPartitions, fetchTimeoutMs } = source;
  const blocks = source.mapOutputs.flatMap((mapOutput) => {
    const partition =
      (source.reducePartitionId + (mapOutput.roundRobinOffset ?? 0)) % numPartitions;
    return Array.from(
      { length: source.readChunk === undefined ? mapOutput.blockCounts?.[partition] ?? 1 : 1 },
      (_, chunkIndex): ShuffleBlockRequest => ({
        source: {
          contextId, shuffleId, numPartitions,
          ...(fetchTimeoutMs === undefined ? {} : { fetchTimeoutMs }),
        },
        mapOutput,
        partition,
        chunkIndex: source.readChunk ?? chunkIndex,
      }),
    );
  });
  return new RowStream(flatMapRows(
    arrayRows(blocks), (block) => readShuffleBlock(block, services), signal,
  ));
}

async function readShuffleBlock(
  request: ShuffleBlockRequest,
  services: RemoteTaskServices,
): Promise<readonly unknown[]> {
  const { source, mapOutput, partition, chunkIndex } = request;
  const block = deserialize(await services.readBlock(request)) as RemoteShuffleBlockUpload;
  validateShuffleBlockUpload(block);
  if (block.address.contextId !== source.contextId ||
    block.address.shuffleId !== source.shuffleId ||
    block.address.mapPartitionId !== mapOutput.mapPartitionId ||
    block.address.attemptNumber !== mapOutput.attemptNumber ||
    block.address.reducePartitionId !== partition ||
    (block.address.chunkIndex ?? 0) !== chunkIndex) {
    throw invalidArgument('Shuffle worker returned a block with mismatched identifiers');
  }
  return block.records;
}
