import { parseLocation } from './file-system.js';
import { invalidArgument } from './errors.js';
import { validateSampleFraction } from './sampling.js';
import { validateShuffleBlockAddress, type ShuffleBlockAddress } from './shuffle-store.js';
import {
  createRemoteFunction,
  type RemoteFunctionDescriptor,
  type RemoteRDDPlan,
  type RemoteShuffleOutputDescriptor,
  type RemoteShuffleRDDSource,
} from './remote.js';

export const taskContentType = 'application/vnd.spark-typescript.task';
/** Lets a worker assign a task to its driver without decoding the whole task. */
export const taskContextHeader = 'x-spark-context';
export const taskShuffleHeader = 'x-spark-shuffle';
/** Marks the reply to a task that had to wait for a free thread. */
export const taskQueuedHeader = 'x-spark-queued';
/**
 * Bytes that keep a connection open while a task runs or waits. An encoded
 * result starts with neither of them.
 */
export const runningPadding = 0;
export const queuedPadding = 1;

export interface RemoteTaskRequest {
  readonly contextId?: string;
  readonly jobId: number;
  readonly stageId: number;
  readonly partitionId: number;
  readonly attemptNumber: number;
  readonly plan: RemoteRDDPlan;
  readonly shuffleOutput?: RemoteShuffleOutputDescriptor;
}

export interface RemoteShuffleBlockUpload {
  readonly address: ShuffleBlockAddress;
  readonly records: readonly unknown[];
}

export function validateShuffleBlockUpload(value: RemoteShuffleBlockUpload): void {
  if (value === null || typeof value !== 'object' ||
    !Array.isArray(value.records)) {
    throw invalidArgument('Remote shuffle block upload is invalid');
  }
  validateShuffleBlockAddress(value.address);
}

export function validateWorkerContextId(contextId: string): void {
  if (typeof contextId !== 'string' || !/^[A-Za-z0-9_-]{1,128}$/u.test(contextId)) {
    throw invalidArgument('Worker context identifier is invalid');
  }
}

export function validateTaskRequest(task: RemoteTaskRequest): void {
  if (task?.contextId !== undefined) validateWorkerContextId(task.contextId);
  for (const [name, value] of [
    ['jobId', task?.jobId],
    ['stageId', task?.stageId],
    ['partitionId', task?.partitionId],
    ['attemptNumber', task?.attemptNumber],
  ] as const) {
    if (!Number.isSafeInteger(value) || value < 0) {
      throw invalidArgument(`Remote task ${name} must be a non-negative safe integer`);
    }
  }
  validateRemoteTaskPlan(task.plan, task.partitionId);
  if (task.shuffleOutput !== undefined) validateShuffleOutput(task.shuffleOutput);
}

function validateRemoteTaskPlan(
  value: unknown,
  partitionId: number,
  depth = 0,
): asserts value is RemoteRDDPlan {
  if (depth > 512 || !isRecord(value) || !Array.isArray(value.operations) ||
    !isRecord(value.source)) {
    throw invalidArgument('Remote task plan is invalid');
  }
  if (value.output !== undefined && (depth !== 0 || !isRecord(value.output) ||
    typeof value.output.checkpoint !== 'boolean' || typeof value.output.uri !== 'string' ||
    !parseLocation(value.output.uri).key || !/\/\.spark-tasks-[a-f0-9-]{36}$/.test(value.output.uri))) {
    throw invalidArgument('Invalid worker output directory');
  }
  const source = value.source;
  if (source.kind === 'delta') {
    if (source.outputPartitionId !== partitionId || typeof source.table !== 'string' || !source.table.trim() ||
        typeof source.version !== 'bigint' || source.version < 0n ||
        typeof source.start !== 'number' || !Number.isSafeInteger(source.start) || source.start < 0 ||
        typeof source.end !== 'number' || !Number.isSafeInteger(source.end) || source.end <= source.start ||
        typeof source.batchSize !== 'number' || !Number.isSafeInteger(source.batchSize) || source.batchSize < 1 ||
        typeof source.digest !== 'string' || !/^[a-f0-9]{64}$/.test(source.digest) ||
        !Array.isArray(source.columns) || source.columns.some(name => typeof name !== 'string') ||
        (source.where !== undefined && !validDeltaFilter(source.where))) {
      throw invalidArgument('Invalid remote Delta partition');
    }
  } else if (source.kind === 'lance') {
    const p = source.predicate;
    if (source.outputPartitionId !== partitionId || typeof source.dataset !== 'string' || !source.dataset.trim() ||
        typeof source.version !== 'bigint' || source.version < 1n ||
        typeof source.fragmentId !== 'bigint' || source.fragmentId < 0n ||
        (source.branch !== undefined && typeof source.branch !== 'string') ||
        typeof source.batchSize !== 'number' || !Number.isSafeInteger(source.batchSize) || source.batchSize < 1 ||
        typeof source.digest !== 'string' || !/^[a-f0-9]{64}$/.test(source.digest) ||
        !Array.isArray(source.columns) || !source.columns.length || source.columns.some(name => typeof name !== 'string') ||
        (p !== undefined && (!isRecord(p) || !Number.isSafeInteger(p.fieldId) ||
          typeof p.operator !== 'string' || !['eq', 'lt', 'lte', 'gt', 'gte'].includes(p.operator) ||
          !['string', 'number', 'bigint'].includes(typeof p.value)))) {
      throw invalidArgument('Invalid remote Lance partition');
    }
  } else if (source.kind === 'kafka') {
    const target = source.target;
    if (source.outputPartitionId !== partitionId || !isRecord(target) ||
        typeof target.topic !== 'string' || !target.topic.trim() ||
        typeof target.partition !== 'number' || !Number.isSafeInteger(target.partition) || target.partition < 0 ||
        typeof source.clientName !== 'string' || !source.clientName.trim() ||
        typeof source.batchSize !== 'number' || !Number.isSafeInteger(source.batchSize) || source.batchSize < 1 ||
        typeof source.start !== 'bigint' || typeof source.end !== 'bigint' ||
        source.start < 0n || source.end <= source.start ||
        !Array.isArray(source.columns) || source.columns.some(name => typeof name !== 'string')) {
      throw invalidArgument('Invalid remote Kafka partition');
    }
  } else if (source.kind === 'iceberg') {
    if (source.outputPartitionId !== partitionId || typeof source.identifier !== 'string' ||
        !isRecord(source.options) || (source.paths !== undefined &&
          (!Array.isArray(source.paths) || source.paths.some(path => typeof path !== 'string'))) ||
        (source.uuid !== undefined && typeof source.uuid !== 'string') ||
        (source.metadataLocation !== undefined && typeof source.metadataLocation !== 'string') ||
        (source.options.snapshotId === undefined && !source.metadataLocation)) {
      throw invalidArgument('Invalid remote Iceberg partition');
    }
  } else if (source.kind === 'files') {
    const range = source.range;
    if (range !== undefined && (!isRecord(range) || source.format !== 'lines' ||
      !Array.isArray(source.uris) || source.uris.length !== 1 ||
      typeof range.start !== 'number' || typeof range.end !== 'number' || typeof range.size !== 'number' ||
      ![range.start, range.end, range.size].every(Number.isSafeInteger) ||
      range.start < 0 || range.end <= range.start || range.end > range.size)) {
      throw invalidArgument('Invalid remote file range');
    }
    if (range && range.frame !== undefined) {
      const f = range.frame;
      if (!isRecord(f) || typeof f.offset !== 'number' || typeof f.decoded !== 'number' ||
        typeof f.limit !== 'number' || typeof f.dataEnd !== 'number' ||
        ![f.offset, f.decoded, f.limit, f.dataEnd].every(Number.isSafeInteger) || f.offset < 0 ||
        f.decoded < 0 || f.decoded > Math.max(0, Number(range.start) - 1) ||
        f.offset >= f.limit || f.limit > f.dataEnd) throw invalidArgument('Invalid Zstandard frame range');
    }
    if (source.outputPartitionId !== partitionId || !Array.isArray(source.uris) ||
      source.uris.some(uri => typeof uri !== 'string' || !parseLocation(uri).key) ||
      (source.format !== 'lines' && source.format !== 'whole' && source.format !== 'binary' &&
        !(source.format === 'parquet' && source.uris.length === 1 &&
          typeof source.size === 'number' && Number.isSafeInteger(source.size) && source.size >= 0 &&
          Array.isArray(source.columns) && source.columns.every(name => typeof name === 'string')) &&
        !(source.format === 'decoded' && source.uris.length === 1 && value.output !== undefined &&
          !value.output.checkpoint && value.operations.length === 0) &&
        !(source.format === 'checkpoint' && source.uris.length === 1))) {
      throw invalidArgument('Remote file task source is invalid');
    }
  } else if (source.kind === 'parallelized') {
    if (!Array.isArray(source.partitions) || source.partitions.length !== 1 ||
      !Array.isArray(source.partitions[0])) {
      throw invalidArgument('Remote parallelized task must contain exactly one partition');
    }
    if (source.selectedPartitionId !== undefined &&
      (typeof source.selectedPartitionId !== 'number' ||
        !Number.isSafeInteger(source.selectedPartitionId) ||
        source.selectedPartitionId !== partitionId)) {
      throw invalidArgument('Remote parallelized task partition does not match its task metadata');
    }
  } else if (source.kind === 'range') {
    if (typeof source.start !== 'bigint' || typeof source.step !== 'bigint' ||
      source.step === 0n || typeof source.length !== 'bigint' ||
      source.length < 0n || typeof source.outputBigInt !== 'boolean' ||
      typeof source.numPartitions !== 'number' ||
      !Number.isSafeInteger(source.numPartitions) || source.numPartitions < 1 ||
      partitionId >= source.numPartitions) {
      throw invalidArgument('Remote range task source is invalid');
    }
  } else if (source.kind === 'shuffle') {
    validateRemoteShuffleSource(source, partitionId);
  } else if (source.kind === 'cogroup') {
    if (typeof source.numPartitions !== 'number' ||
      !Number.isSafeInteger(source.numPartitions) || source.numPartitions < 1 ||
      typeof source.reducePartitionId !== 'number' ||
      !Number.isSafeInteger(source.reducePartitionId) ||
      source.reducePartitionId < 0 ||
      source.reducePartitionId >= source.numPartitions ||
      source.reducePartitionId !== partitionId) {
      throw invalidArgument('Remote cogroup task source is invalid');
    }
    validateRemoteShuffleSource(source.left, partitionId);
    validateRemoteShuffleSource(source.right, partitionId);
    if (source.left.numPartitions !== source.numPartitions ||
      source.right.numPartitions !== source.numPartitions) {
      throw invalidArgument('Remote cogroup shuffle partition counts do not match');
    }
  } else if (source.kind === 'union') {
    if (typeof source.parentPartitionId !== 'number' ||
      !Number.isSafeInteger(source.parentPartitionId) || source.parentPartitionId < 0 ||
      typeof source.outputPartitionId !== 'number' ||
      !Number.isSafeInteger(source.outputPartitionId) ||
      source.outputPartitionId !== partitionId) {
      throw invalidArgument('Remote union task source is invalid');
    }
    validateRemoteTaskPlan(source.parent, source.parentPartitionId, depth + 1);
  } else if (source.kind === 'coalesce') {
    if (typeof source.outputPartitionId !== 'number' ||
      !Number.isSafeInteger(source.outputPartitionId) ||
      source.outputPartitionId !== partitionId || !Array.isArray(source.parents) ||
      source.parents.length === 0 || !Array.isArray(source.parentPartitionIds) ||
      source.parentPartitionIds.length !== source.parents.length) {
      throw invalidArgument('Remote coalesce task source is invalid');
    }
    let previousPartitionId = -1;
    for (let index = 0; index < source.parents.length; index += 1) {
      const parentPartitionId = source.parentPartitionIds[index];
      if (typeof parentPartitionId !== 'number' ||
        !Number.isSafeInteger(parentPartitionId) || parentPartitionId < 0 ||
        parentPartitionId <= previousPartitionId) {
        throw invalidArgument('Remote coalesce parent partition is invalid');
      }
      previousPartitionId = parentPartitionId;
      validateRemoteTaskPlan(source.parents[index], parentPartitionId, depth + 1);
    }
  } else if (source.kind === 'cartesian') {
    if (typeof source.leftPartitionId !== 'number' ||
      !Number.isSafeInteger(source.leftPartitionId) || source.leftPartitionId < 0 ||
      typeof source.rightPartitionId !== 'number' ||
      !Number.isSafeInteger(source.rightPartitionId) || source.rightPartitionId < 0 ||
      typeof source.outputPartitionId !== 'number' ||
      !Number.isSafeInteger(source.outputPartitionId) ||
      source.outputPartitionId !== partitionId) {
      throw invalidArgument('Remote cartesian task source is invalid');
    }
    validateRemoteTaskPlan(source.left, source.leftPartitionId, depth + 1);
    validateRemoteTaskPlan(source.right, source.rightPartitionId, depth + 1);
  } else if (source.kind === 'zip' || source.kind === 'zipPartitions' ||
      source.kind === 'intersection' || source.kind === 'subtractByKey') {
    if (typeof source.leftPartitionId !== 'number' ||
      !Number.isSafeInteger(source.leftPartitionId) ||
      source.leftPartitionId !== partitionId ||
      typeof source.rightPartitionId !== 'number' ||
      !Number.isSafeInteger(source.rightPartitionId) ||
      source.rightPartitionId !== partitionId ||
      typeof source.outputPartitionId !== 'number' ||
      !Number.isSafeInteger(source.outputPartitionId) ||
      source.outputPartitionId !== partitionId) {
      throw invalidArgument(`Remote ${source.kind} task source is invalid`);
    }
    validateRemoteTaskPlan(source.left, source.leftPartitionId, depth + 1);
    validateRemoteTaskPlan(source.right, source.rightPartitionId, depth + 1);
    if (source.kind === 'zipPartitions') {
      validateRemoteFunctionDescriptor(source.mapper);
    }
  } else {
    throw invalidArgument('Remote task source kind is unsupported');
  }
  validateRemoteTaskOperations(value.operations, partitionId);
}

function validateRemoteTaskOperations(
  operations: readonly unknown[],
  partitionId: number,
): void {
  const builtInOperations = new Set(['keys', 'values', 'glom']);
  const callbackOperations = new Set([
    'map', 'flatMap', 'filter', 'mapPartitions', 'mapPartitionsWithIndex',
    'mapToPair', 'keyBy', 'mapValues', 'flatMapValues', 'foreach',
    'foreachPartition',
  ]);
  for (const operation of operations) {
    if (!isRecord(operation) || typeof operation.kind !== 'string') {
      throw invalidArgument('Remote task operation is invalid');
    }
    if (operation.kind === 'sortByKey') {
      if (typeof operation.ascending !== 'boolean' ||
        (operation.memoryLimitBytes !== undefined &&
          (typeof operation.memoryLimitBytes !== 'number' ||
            !Number.isSafeInteger(operation.memoryLimitBytes) || operation.memoryLimitBytes < 1)) ||
        (operation.fn !== undefined && (!isRecord(operation.fn) ||
          typeof operation.fn.source !== 'string' || !isRecord(operation.fn.captures)))) {
        throw invalidArgument('Remote sort operation is invalid');
      }
      if (operation.fn !== undefined) {
        validateRemoteFunctionDescriptor(operation.fn);
      }
      continue;
    }
    if (operation.kind === 'takeOrdered') {
      if (typeof operation.ascending !== 'boolean' ||
        typeof operation.limit !== 'number' ||
        !Number.isSafeInteger(operation.limit) || operation.limit < 1 ||
        (operation.fn !== undefined && (!isRecord(operation.fn) ||
          typeof operation.fn.source !== 'string' || !isRecord(operation.fn.captures)))) {
        throw invalidArgument('Remote takeOrdered operation is invalid');
      }
      if (operation.fn !== undefined) {
        validateRemoteFunctionDescriptor(operation.fn);
      }
      continue;
    }
    if (operation.kind === 'zipWithIndex') {
      if (typeof operation.start !== 'bigint' || operation.start < 0n || 'fn' in operation) {
        throw invalidArgument('Remote zipWithIndex operation is invalid');
      }
      continue;
    }
    if (operation.kind === 'zipWithUniqueId') {
      if (typeof operation.numPartitions !== 'number' ||
        !Number.isSafeInteger(operation.numPartitions) ||
        operation.numPartitions < 1 || partitionId >= operation.numPartitions ||
        'fn' in operation) {
        throw invalidArgument('Remote zipWithUniqueId operation is invalid');
      }
      continue;
    }
    if (operation.kind === 'sample') {
      if (typeof operation.withReplacement !== 'boolean' ||
        typeof operation.fraction !== 'number' ||
        typeof operation.seed !== 'number' || !Number.isSafeInteger(operation.seed) ||
        'fn' in operation) {
        throw invalidArgument('Remote sample operation is invalid');
      }
      validateSampleFraction(operation.withReplacement, operation.fraction);
      continue;
    }
    if (operation.kind === 'sampleByKey') {
      if (typeof operation.withReplacement !== 'boolean' ||
        typeof operation.seed !== 'number' || !Number.isSafeInteger(operation.seed) ||
        !Array.isArray(operation.fractions) || 'fn' in operation) {
        throw invalidArgument('Remote sampleByKey operation is invalid');
      }
      for (const entry of operation.fractions) {
        if (!Array.isArray(entry) || entry.length !== 2 || typeof entry[1] !== 'number') {
          throw invalidArgument('Remote sampleByKey fractions are invalid');
        }
        validateSampleFraction(operation.withReplacement, entry[1], 'sampleByKey()');
      }
      continue;
    }
    if (operation.kind === 'sampleByKeyExactCounts') {
      if ('fn' in operation || 'selections' in operation) {
        throw invalidArgument('Remote exact sample count operation is invalid');
      }
      continue;
    }
    if (operation.kind === 'sampleByKeyExact') {
      if (!Array.isArray(operation.selections) || 'fn' in operation) {
        throw invalidArgument('Remote exact sample operation is invalid');
      }
      for (const selection of operation.selections) {
        if (!Array.isArray(selection) || selection.length !== 4 ||
          !Number.isSafeInteger(selection[1]) || selection[1] < 0 ||
          typeof selection[2] !== 'bigint' || selection[2] < 0n ||
          !Number.isSafeInteger(selection[3]) || selection[3] < 0) {
          throw invalidArgument('Remote exact sample selections are invalid');
        }
      }
      continue;
    }
    if (operation.kind === 'randomSplit') {
      if (typeof operation.seed !== 'number' || !Number.isSafeInteger(operation.seed) ||
        typeof operation.lowerBound !== 'number' || !Number.isFinite(operation.lowerBound) ||
        typeof operation.upperBound !== 'number' || !Number.isFinite(operation.upperBound) ||
        operation.lowerBound < 0 || operation.lowerBound > operation.upperBound ||
        operation.upperBound > 1 || 'fn' in operation) {
        throw invalidArgument('Remote randomSplit operation is invalid');
      }
      continue;
    }
    if (operation.kind === 'filterByKey') {
      if (!('key' in operation) || 'fn' in operation) {
        throw invalidArgument('Remote key filter operation is invalid');
      }
      continue;
    }
    if (operation.kind === 'pipe') {
      const pipe = operation.pipe;
      const encodings = new Set([
        'utf8', 'utf-8', 'ascii', 'latin1', 'binary', 'ucs2', 'ucs-2',
        'utf16le', 'utf-16le',
      ]);
      if (!isRecord(pipe) || !Array.isArray(pipe.command) ||
        pipe.command.length === 0 || pipe.command.some((part) => typeof part !== 'string') ||
        pipe.command[0] === '' ||
        (pipe.env !== undefined && (!isRecord(pipe.env) ||
          Object.values(pipe.env).some((value) => typeof value !== 'string'))) ||
        (pipe.separateWorkingDir !== undefined &&
          typeof pipe.separateWorkingDir !== 'boolean') ||
        (pipe.bufferSize !== undefined &&
          (typeof pipe.bufferSize !== 'number' ||
            !Number.isSafeInteger(pipe.bufferSize) || pipe.bufferSize < 1)) ||
        (pipe.encoding !== undefined &&
          (typeof pipe.encoding !== 'string' || !encodings.has(pipe.encoding))) ||
        'fn' in operation) {
        throw invalidArgument('Remote pipe operation is invalid');
      }
      if (pipe.printPipeContext !== undefined) {
        validateRemoteFunctionDescriptor(pipe.printPipeContext);
      }
      if (pipe.printRDDElement !== undefined) {
        validateRemoteFunctionDescriptor(pipe.printRDDElement);
      }
      continue;
    }
    if (operation.kind === 'combineByKey') {
      if (!isRecord(operation.combineByKey)) {
        throw invalidArgument('Remote combine operation is invalid');
      }
      validateRemoteFunctionDescriptor(operation.combineByKey.mergeCombiners);
      continue;
    }
    if (builtInOperations.has(operation.kind)) {
      if ('fn' in operation) throw invalidArgument('Built-in remote task operations do not accept callbacks');
      continue;
    }
    if (!callbackOperations.has(operation.kind) || !isRecord(operation.fn) ||
      typeof operation.fn.source !== 'string' || !isRecord(operation.fn.captures)) {
      throw invalidArgument('Remote task callback operation is invalid');
    }
  }
}

function validateRemoteShuffleSource(
  value: unknown,
  partitionId: number,
): asserts value is RemoteShuffleRDDSource {
  if (!isRecord(value) || value.kind !== 'shuffle' ||
    typeof value.contextId !== 'string' ||
    typeof value.shuffleId !== 'string' ||
    typeof value.reducePartitionId !== 'number' ||
    !Number.isSafeInteger(value.reducePartitionId) || value.reducePartitionId < 0 ||
    typeof value.numPartitions !== 'number' ||
    !Number.isSafeInteger(value.numPartitions) || value.numPartitions < 1 ||
    value.reducePartitionId >= value.numPartitions ||
    value.reducePartitionId !== partitionId ||
    (value.fetchTimeoutMs !== undefined &&
      (typeof value.fetchTimeoutMs !== 'number' || !Number.isSafeInteger(value.fetchTimeoutMs) ||
        value.fetchTimeoutMs < 1 || value.fetchTimeoutMs > 2_147_483_647)) ||
    !Array.isArray(value.mapOutputs)) {
    throw invalidArgument('Remote shuffle task source is invalid');
  }
  if (value.readChunk !== undefined && (value.numPartitions !== 1 || value.mapOutputs.length !== 1 ||
      typeof value.readChunk !== 'number' || !Number.isSafeInteger(value.readChunk) || value.readChunk < 0 ||
      !Array.isArray(value.mapOutputs[0]?.blockCounts) || !(value.readChunk < value.mapOutputs[0].blockCounts[0]))) {
    throw invalidArgument('Invalid shuffle block selection');
  }
  validateShuffleBlockAddress({
    contextId: value.contextId,
    shuffleId: value.shuffleId,
    mapPartitionId: 0,
    attemptNumber: 0,
    reducePartitionId: value.reducePartitionId,
  });
  for (const mapOutput of value.mapOutputs) {
    if (!isRecord(mapOutput) || typeof mapOutput.endpoint !== 'string' ||
      typeof mapOutput.mapPartitionId !== 'number' ||
      !Number.isSafeInteger(mapOutput.mapPartitionId) || mapOutput.mapPartitionId < 0 ||
      typeof mapOutput.attemptNumber !== 'number' ||
      !Number.isSafeInteger(mapOutput.attemptNumber) || mapOutput.attemptNumber < 0 ||
      (mapOutput.recordCount !== undefined &&
        (!Number.isSafeInteger(mapOutput.recordCount) || (mapOutput.recordCount as number) < 0)) ||
      (mapOutput.blockCounts !== undefined &&
        (!Array.isArray(mapOutput.blockCounts) || mapOutput.blockCounts.length !== value.numPartitions ||
          mapOutput.blockCounts.some((count) => typeof count !== 'number' ||
            !Number.isSafeInteger(count) || count < 0))) ||
      (mapOutput.roundRobinOffset !== undefined &&
        (!Number.isSafeInteger(mapOutput.roundRobinOffset) ||
          (mapOutput.roundRobinOffset as number) < 0 ||
          (mapOutput.roundRobinOffset as number) >= value.numPartitions))) {
      throw invalidArgument('Remote shuffle map output is invalid');
    }
    let endpoint: URL;
    try {
      endpoint = new URL(mapOutput.endpoint);
    } catch {
      throw invalidArgument('Remote shuffle map output endpoint is invalid');
    }
    if (!['http:', 'https:'].includes(endpoint.protocol) ||
      endpoint.username.length > 0 || endpoint.password.length > 0 ||
      endpoint.search.length > 0 || endpoint.hash.length > 0) {
      throw invalidArgument('Remote shuffle map output endpoint is invalid');
    }
  }
}

function validateShuffleOutput(value: RemoteShuffleOutputDescriptor): void {
  if (!isRecord(value) || typeof value.contextId !== 'string' ||
    typeof value.shuffleId !== 'string' || !Number.isSafeInteger(value.numPartitions) ||
    value.numPartitions < 1 ||
    (value.measureBytes !== undefined && typeof value.measureBytes !== 'boolean') ||
    (value.partitionMode !== 'pairs' && value.partitionMode !== 'roundRobin') ||
    (value.maxBufferedBytes !== undefined &&
      (!Number.isSafeInteger(value.maxBufferedBytes) || value.maxBufferedBytes < 1))) {
    throw invalidArgument('Remote shuffle output descriptor is invalid');
  }
  validateShuffleBlockAddress({
    contextId: value.contextId,
    shuffleId: value.shuffleId,
    mapPartitionId: 0,
    attemptNumber: 0,
    reducePartitionId: 0,
  });
  if (value.partitionMode === 'roundRobin' && value.partitioner !== undefined) {
    throw invalidArgument('Round-robin shuffle output does not accept a partitioner');
  }
  if (value.partitionMode === 'roundRobin' && value.mapSideCombine !== undefined) {
    throw invalidArgument('Round-robin shuffle output does not accept a combiner');
  }
  if (value.partitioner !== undefined) {
    validateRemoteFunctionDescriptor(value.partitioner);
  }
  if (value.mapSideCombine !== undefined) {
    if (!isRecord(value.mapSideCombine)) {
      throw invalidArgument('Remote map-side combiner is invalid');
    }
    validateRemoteFunctionDescriptor(value.mapSideCombine.createCombiner);
    validateRemoteFunctionDescriptor(value.mapSideCombine.mergeValue);
  }
}

function validateRemoteFunctionDescriptor(value: unknown): asserts value is RemoteFunctionDescriptor {
  if (!isRecord(value) || typeof value.source !== 'string' ||
    !isRecord(value.captures)) {
    throw invalidArgument('Remote task callback descriptor is invalid');
  }
  createRemoteFunction(value as unknown as RemoteFunctionDescriptor);
}

function validDeltaFilter(value: unknown, depth = 0): boolean {
  if (depth > 64 || !isRecord(value)) return false;
  if (value.op === 'and' || value.op === 'or') {
    return Array.isArray(value.predicates) && value.predicates.length > 0 &&
      value.predicates.every(child => validDeltaFilter(child, depth + 1));
  }
  if (!Array.isArray(value.column) || value.column.some(name => typeof name !== 'string')) return false;
  const literal = (v: unknown) => ['string', 'number', 'bigint', 'boolean'].includes(typeof v);
  if (value.op === 'in') return Array.isArray(value.values) && value.values.every(literal);
  if (value.op === 'is-null' || value.op === 'not-null') return true;
  return typeof value.op === 'string' && ['eq', 'neq', 'lt', 'lte', 'gt', 'gte'].includes(value.op) && literal(value.value);
}

function isRecord(value: unknown): value is Record<string, unknown> {
  return value !== null && typeof value === 'object' && !Array.isArray(value);
}
