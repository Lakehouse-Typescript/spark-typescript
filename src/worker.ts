import { timingSafeEqual } from 'node:crypto';
import { createServer } from 'node:http';
import type { IncomingMessage, Server, ServerResponse } from 'node:http';
import type { AddressInfo } from 'node:net';
import { deserialize, serialize } from 'node:v8';
import { SparkError, invalidArgument } from './errors.js';
import { validateSampleFraction } from './sampling.js';
import { INTERNAL_FACTORY_TOKEN } from './internal.js';
import { createRemoteFunction, executeRemotePlan } from './remote.js';
import type {
  RemoteBroadcastCapture,
  RemoteFunctionDescriptor,
  RemoteRDDPlan,
  RemoteShuffleRDDSource,
  RemoteShuffleOutputDescriptor,
} from './remote.js';
import { TaskContext } from './execution.js';
import { ShuffleBlockStore, validateShuffleBlockAddress } from './shuffle-store.js';
import type { ShuffleBlockAddress } from './shuffle-store.js';
import { ShuffleFetchError } from './shuffle-fetch.js';
import { SparkKeyMap } from './key-map.js';
import { defaultPartition } from './pair-rdd.js';

export interface SparkWorkerServerOptions {
  readonly host?: string;
  readonly advertisedHost?: string;
  readonly port?: number;
  readonly authToken: string;
  readonly maxRequestBytes?: number;
  readonly maxResponseBytes?: number;
  readonly shuffleDirectory?: string;
}

interface RemoteTaskRequest {
  readonly jobId: number;
  readonly stageId: number;
  readonly partitionId: number;
  readonly attemptNumber: number;
  readonly plan: RemoteRDDPlan;
  readonly shuffleOutput?: RemoteShuffleOutputDescriptor;
}

interface RemoteBroadcastRequest extends RemoteBroadcastCapture {
  readonly value: unknown;
}

interface RemoteShuffleBlockUpload {
  readonly address: ShuffleBlockAddress;
  readonly records: readonly unknown[];
}

/** Runs authenticated TypeScript partition tasks for remote SparkContext instances. */
export class SparkWorkerServer {
  #url = '';
  #closed = false;
  #closePromise: Promise<void> | undefined;
  readonly #server: Server;
  readonly #shuffleStore: ShuffleBlockStore;
  readonly #authToken: Buffer;
  readonly #maxRequestBytes: number;
  readonly #maxResponseBytes: number;
  readonly #activeTasks = new Set<AbortController>();
  readonly #broadcastValues = new Map<string, unknown>();
  #completedTasks = 0;
  #broadcastUploadCount = 0;

  private constructor(
    server: Server,
    shuffleStore: ShuffleBlockStore,
    options: SparkWorkerServerOptions,
  ) {
    this.#server = server;
    this.#shuffleStore = shuffleStore;
    this.#authToken = Buffer.from(options.authToken);
    this.#maxRequestBytes = options.maxRequestBytes ?? 64 * 1024 * 1024;
    this.#maxResponseBytes = options.maxResponseBytes ?? 64 * 1024 * 1024;
  }

  static async start(options: SparkWorkerServerOptions): Promise<SparkWorkerServer> {
    validateOptions(options);
    const shuffleStore = await ShuffleBlockStore.create(options.shuffleDirectory);
    let worker: SparkWorkerServer;
    const server = createServer((request, response) => {
      void handleRequest(request, response, () => worker.#authToken, (controller) => {
        if (worker.#closed) {
          controller.abort(new SparkError('CONTEXT_STOPPED', 'Worker server is closing'));
          return () => undefined;
        }
        worker.#activeTasks.add(controller);
        return () => worker.#activeTasks.delete(controller);
      }, () => {
        worker.#completedTasks += 1;
      },
      (contextId, id, value) => {
        worker.#broadcastValues.set(workerBroadcastKey(contextId, id), value);
        worker.#broadcastUploadCount += 1;
      },
      (contextId, id) => {
        const key = workerBroadcastKey(contextId, id);
        if (!worker.#broadcastValues.has(key)) {
          throw new SparkError('TASK_FAILED', `Broadcast ${id} is not available on this worker`);
        }
        return worker.#broadcastValues.get(key);
      },
      (contextId, id) => {
        if (id !== undefined) {
          worker.#broadcastValues.delete(workerBroadcastKey(contextId, id));
          return;
        }
        const prefix = `${contextId}:`;
        for (const key of worker.#broadcastValues.keys()) {
          if (key.startsWith(prefix)) worker.#broadcastValues.delete(key);
        }
      },
      worker.#shuffleStore,
      {
        ...options,
        maxRequestBytes: worker.#maxRequestBytes,
        maxResponseBytes: worker.#maxResponseBytes,
      }).catch(() => {
        if (response.destroyed) return;
        if (!response.headersSent) response.writeHead(500);
        response.end();
      });
    });
    worker = new SparkWorkerServer(server, shuffleStore, options);
    const host = options.host ?? '127.0.0.1';
    const port = options.port ?? 0;
    try {
      await new Promise<void>((resolve, reject) => {
        const onError = (error: Error): void => reject(error);
        server.once('error', onError);
        server.listen(port, host, () => {
          server.removeListener('error', onError);
          resolve();
        });
      });
    } catch (error) {
      await new Promise<void>((resolve) => server.close(() => resolve()));
      await shuffleStore.close();
      throw error;
    }
    const address = server.address();
    if (address === null || typeof address === 'string') {
      await new Promise<void>((resolve) => server.close(() => resolve()));
      await shuffleStore.close();
      throw new SparkError('TASK_FAILED', 'Worker server did not bind a network address');
    }
    const bound = address as AddressInfo;
    const urlHost = formatAdvertisedHost(
      options.advertisedHost ??
        (bound.address === '::' || bound.address === '0.0.0.0'
          ? '127.0.0.1'
          : bound.address),
    );
    worker.#url = `http://${urlHost}:${bound.port}`;
    return worker;
  }

  get url(): string {
    return this.#url;
  }

  get completedTaskCount(): number {
    return this.#completedTasks;
  }

  get activeTaskCount(): number {
    return this.#activeTasks.size;
  }

  get cachedBroadcastCount(): number {
    return this.#broadcastValues.size;
  }

  get broadcastUploadCount(): number {
    return this.#broadcastUploadCount;
  }

  close(): Promise<void> {
    if (this.#closePromise !== undefined) return this.#closePromise;
    this.#closed = true;
    this.#closePromise = Promise.resolve().then(() => this.#finishClose());
    for (const task of this.#activeTasks) {
      task.abort(new SparkError('CONTEXT_STOPPED', 'Worker server is closing'));
    }
    return this.#closePromise;
  }

  async #finishClose(): Promise<void> {
    const closed = new Promise<void>((resolve, reject) => {
      this.#server.close((error) => error === undefined ? resolve() : reject(error));
    });
    this.#server.closeAllConnections();
    await closed;
    this.#broadcastValues.clear();
    await this.#shuffleStore.close();
  }
}

async function handleRequest(
  request: IncomingMessage,
  response: ServerResponse,
  getToken: () => Buffer | undefined,
  registerTask: (controller: AbortController) => () => void,
  recordCompletion: () => void,
  storeBroadcast: (contextId: string, id: number, value: unknown) => void,
  getBroadcast: (contextId: string, id: number) => unknown,
  deleteBroadcasts: (contextId: string, id?: number) => void,
  shuffleStore: ShuffleBlockStore,
  options: SparkWorkerServerOptions,
): Promise<void> {
  const url = new URL(request.url ?? '/', 'http://worker.local');
  if (request.method === 'GET' && url.pathname === '/health' && url.search.length === 0) {
    response.writeHead(200, { 'content-type': 'application/json' });
    response.end('{"status":"ok"}');
    return;
  }

  if (request.method === 'PUT' && url.pathname === '/v1/broadcasts' &&
    url.search.length === 0) {
    if (!isAuthorizedRequest(request, getToken)) {
      request.resume();
      response.writeHead(401);
      response.end();
      return;
    }
    let body: Buffer;
    try {
      body = await readRequestBody(request, options.maxRequestBytes ?? 64 * 1024 * 1024);
    } catch (error) {
      sendError(response, 413, error instanceof Error ? error.message : String(error));
      return;
    }
    try {
      const broadcast = deserialize(body) as RemoteBroadcastRequest;
      validateBroadcastRequest(broadcast);
      storeBroadcast(broadcast.contextId, broadcast.id, broadcast.value);
    } catch (error) {
      sendError(response, 400, error instanceof Error ? error.message : String(error));
      return;
    }
    response.writeHead(204);
    response.end();
    return;
  }

  if (request.method === 'PUT' && url.pathname === '/v1/shuffles' &&
    url.search.length === 0) {
    if (!isAuthorizedRequest(request, getToken)) {
      request.resume();
      response.writeHead(401);
      response.end();
      return;
    }
    let body: Buffer;
    try {
      body = await readRequestBody(request, options.maxRequestBytes ?? 64 * 1024 * 1024);
    } catch (error) {
      sendError(response, 413, error instanceof Error ? error.message : String(error));
      return;
    }
    try {
      const block = deserialize(body) as RemoteShuffleBlockUpload;
      validateShuffleBlockUpload(block);
      await shuffleStore.write(block.address, body);
    } catch (error) {
      const status = error instanceof SparkError && error.code === 'INVALID_ARGUMENT'
        ? 400
        : 500;
      sendError(response, status, error instanceof Error ? error.message : String(error));
      return;
    }
    response.writeHead(204);
    response.end();
    return;
  }

  if (request.method === 'GET' && url.search.length === 0) {
    const match = /^\/v1\/shuffles\/([^/]+)\/([^/]+)\/(\d+)\/(\d+)\/(\d+)$/u
      .exec(url.pathname);
    if (match !== null) {
      if (!isAuthorizedRequest(request, getToken)) {
        request.resume();
        response.writeHead(401);
        response.end();
        return;
      }
      const address = {
        contextId: decodeURIComponent(match[1]!),
        shuffleId: decodeURIComponent(match[2]!),
        mapPartitionId: Number(match[3]),
        attemptNumber: Number(match[4]),
        reducePartitionId: Number(match[5]),
      } satisfies ShuffleBlockAddress;
      let block: Buffer | undefined;
      try {
        validateShuffleBlockAddress(address);
        block = await shuffleStore.read(address);
      } catch (error) {
        sendError(response, 400, error instanceof Error ? error.message : String(error));
        return;
      }
      if (block === undefined) {
        response.writeHead(404);
        response.end();
        return;
      }
      if (block.byteLength > (options.maxResponseBytes ?? 64 * 1024 * 1024)) {
        sendError(response, 413, 'Shuffle block exceeds the configured response byte limit');
        return;
      }
      response.writeHead(200, {
        'content-type': 'application/vnd.spark-typescript.shuffle-block',
      });
      response.end(block);
      return;
    }
  }

  if (request.method === 'DELETE' && url.search.length === 0) {
    const match = /^\/v1\/shuffles\/([^/]+)\/([^/]+)$/u.exec(url.pathname);
    if (match !== null) {
      if (!isAuthorizedRequest(request, getToken)) {
        request.resume();
        response.writeHead(401);
        response.end();
        return;
      }
      try {
        await shuffleStore.deleteShuffle(
          decodeURIComponent(match[1]!),
          decodeURIComponent(match[2]!),
        );
      } catch (error) {
        sendError(response, 400, error instanceof Error ? error.message : String(error));
        return;
      }
      response.writeHead(204);
      response.end();
      return;
    }
  }

  if (request.method === 'DELETE' && url.search.length === 0) {
    const match = /^\/v1\/broadcasts\/([^/]+)(?:\/(\d+))?$/u.exec(url.pathname);
    if (match !== null) {
      if (!isAuthorizedRequest(request, getToken)) {
        request.resume();
        response.writeHead(401);
        response.end();
        return;
      }
      let contextId: string;
      try {
        contextId = decodeURIComponent(match[1]!);
      } catch {
        sendError(response, 400, 'Broadcast context identifier is invalid');
        return;
      }
      const id = match[2] === undefined ? undefined : Number(match[2]);
      if (contextId.length === 0 ||
        (id !== undefined && !Number.isSafeInteger(id))) {
        sendError(response, 400, 'Broadcast identifier is invalid');
        return;
      }
      deleteBroadcasts(contextId, id);
      response.writeHead(204);
      response.end();
      return;
    }
  }

  if (request.method !== 'POST' || url.pathname !== '/v1/tasks' ||
    url.search.length > 0) {
    request.resume();
    response.writeHead(404);
    response.end();
    return;
  }
  if (!isAuthorizedRequest(request, getToken)) {
    request.resume();
    response.writeHead(401);
    response.end();
    return;
  }

  let body: Buffer;
  try {
    body = await readRequestBody(request, options.maxRequestBytes ?? 64 * 1024 * 1024);
  } catch (error) {
    const message = error instanceof Error ? error.message : String(error);
    sendError(response, 413, message);
    return;
  }

  let task: RemoteTaskRequest;
  try {
    task = deserialize(body) as RemoteTaskRequest;
    validateTaskRequest(task);
  } catch (error) {
    sendError(response, 400, error instanceof Error ? error.message : String(error));
    return;
  }

  const controller = new AbortController();
  const unregister = registerTask(controller);
  if (request.aborted || response.destroyed) {
    controller.abort(new Error('Client disconnected'));
  } else {
    request.once('aborted', () => controller.abort(new Error('Client disconnected')));
    response.once('close', () => {
      if (!response.writableEnded) controller.abort(new Error('Client disconnected'));
    });
  }

  try {
    const context = TaskContext._create(INTERNAL_FACTORY_TOKEN, {
      jobId: task.jobId,
      stageId: task.stageId,
      partitionId: task.partitionId,
      attemptNumber: task.attemptNumber,
      signal: controller.signal,
    });
    const remoteResult = await TaskContext.run(context, () =>
      executeRemotePlan(
        task.plan,
        task.plan.source.kind === 'parallelized' ? 0 : task.partitionId,
        task.partitionId,
        controller.signal,
        getBroadcast,
        (source, signal) => readShufflePartition(
          source,
          signal,
          options.authToken,
          options.maxResponseBytes ?? 64 * 1024 * 1024,
        ),
      ),
    );
    let result = remoteResult;
    if (task.shuffleOutput !== undefined) {
      await TaskContext.run(context, () =>
        writeShufflePartitions(
          task,
          remoteResult,
          shuffleStore,
          getBroadcast,
          options.maxRequestBytes ?? 64 * 1024 * 1024,
          options.maxResponseBytes ?? 64 * 1024 * 1024,
          controller.signal,
        ),
      );
      result = task.shuffleOutput.partitionMode === 'roundRobin' ? [remoteResult.length] : [];
    }
    controller.signal.throwIfAborted();
    const payload = serialize({
      ok: true,
      result,
      accumulatorUpdates: context._getRemoteAccumulatorUpdates(),
    });
    if (payload.byteLength > (options.maxResponseBytes ?? 64 * 1024 * 1024)) {
      sendError(response, 413, 'Worker response exceeds the configured byte limit');
      return;
    }
    response.writeHead(200, { 'content-type': 'application/vnd.spark-typescript.task' });
    response.end(payload);
    recordCompletion();
  } catch (error) {
    if (response.destroyed) return;
    if (controller.signal.aborted) {
      response.writeHead(503);
      response.end();
      return;
    }
    const payload = serialize({
      ok: false,
      error: {
        name: error instanceof Error ? error.name : 'Error',
        message: error instanceof Error ? error.message : String(error),
        code: error instanceof SparkError ? error.code : undefined,
        ...(error instanceof ShuffleFetchError ? { shuffleFetch: error.failure } : {}),
      },
    });
    response.writeHead(500, { 'content-type': 'application/vnd.spark-typescript.task' });
    response.end(payload);
  } finally {
    unregister();
  }
}

function isAuthorizedRequest(
  request: IncomingMessage,
  getToken: () => Buffer | undefined,
): boolean {
  const expectedToken = getToken();
  return expectedToken !== undefined && authorized(request, expectedToken);
}

function validateBroadcastRequest(value: RemoteBroadcastRequest): void {
  if (value === null || typeof value !== 'object' ||
    value.__sparkBroadcast !== true || typeof value.contextId !== 'string' ||
    value.contextId.length === 0 || value.contextId.length > 128 ||
    !Number.isSafeInteger(value.id) || value.id < 0 || !('value' in value)) {
    throw invalidArgument('Remote broadcast request is invalid');
  }
}

function validateShuffleBlockUpload(value: RemoteShuffleBlockUpload): void {
  if (value === null || typeof value !== 'object' ||
    !Array.isArray(value.records)) {
    throw invalidArgument('Remote shuffle block upload is invalid');
  }
  validateShuffleBlockAddress(value.address);
}

async function writeShufflePartitions(
  task: RemoteTaskRequest,
  values: readonly unknown[],
  shuffleStore: ShuffleBlockStore,
  getBroadcast: (contextId: string, id: number) => unknown,
  maxRequestBytes: number,
  maxResponseBytes: number,
  signal: AbortSignal,
): Promise<void> {
  const output = task.shuffleOutput;
  if (output === undefined) return;
  const partitioner = output.partitioner === undefined
    ? undefined
    : createRemoteFunction(output.partitioner, getBroadcast);
  const mapSideCombine = output.mapSideCombine;
  const createCombiner = mapSideCombine === undefined
    ? undefined
    : createRemoteFunction(mapSideCombine.createCombiner, getBroadcast);
  const mergeValue = mapSideCombine === undefined
    ? undefined
    : createRemoteFunction(mapSideCombine.mergeValue, getBroadcast);
  const buckets = Array.from({ length: output.numPartitions }, () => [] as unknown[]);
  const combiners = mapSideCombine === undefined
    ? undefined
    : Array.from({ length: output.numPartitions }, () => new SparkKeyMap<unknown, unknown>());
  let nextRoundRobinPartition = task.partitionId % output.numPartitions;
  for (const value of values) {
    signal.throwIfAborted();
    let target: unknown;
    if (output.partitionMode === 'roundRobin') {
      target = nextRoundRobinPartition;
      nextRoundRobinPartition = (nextRoundRobinPartition + 1) % output.numPartitions;
    } else {
      if (!Array.isArray(value) || value.length !== 2) {
        throw invalidArgument('Remote shuffle map output must contain key-value pairs');
      }
      target = partitioner === undefined
        ? defaultPartition(value[0], output.numPartitions)
        : await partitioner(value[0], output.numPartitions);
    }
    if (typeof target !== 'number' || !Number.isSafeInteger(target) ||
      target < 0 || target >= output.numPartitions) {
      throw invalidArgument(
        `Partitioner returned ${String(target)}; expected an index from 0 to ${output.numPartitions - 1}`,
      );
    }
    if (combiners === undefined) {
      buckets[target]!.push(value);
    } else {
      const pair = value as readonly [unknown, unknown];
      const group = combiners[target]!;
      if (group.has(pair[0])) {
        group.set(pair[0], await mergeValue!(group.get(pair[0]), pair[1]));
      } else {
        group.set(pair[0], await createCombiner!(pair[1]));
      }
    }
  }
  if (combiners !== undefined) {
    for (let target = 0; target < combiners.length; target += 1) {
      for (const [key, value] of combiners[target]!) buckets[target]!.push([key, value]);
    }
  }
  for (let reducePartitionId = 0; reducePartitionId < buckets.length; reducePartitionId += 1) {
    signal.throwIfAborted();
    const address: ShuffleBlockAddress = {
      contextId: output.contextId,
      shuffleId: output.shuffleId,
      mapPartitionId: task.partitionId,
      attemptNumber: task.attemptNumber,
      reducePartitionId,
    };
    const body = serialize({ address, records: buckets[reducePartitionId] });
    if (body.byteLength > maxRequestBytes || body.byteLength > maxResponseBytes) {
      throw new SparkError(
        'INVALID_ARGUMENT',
        'Remote shuffle block exceeds the configured worker byte limit',
      );
    }
    await shuffleStore.write(address, body);
  }
}

async function readShufflePartition(
  source: Extract<RemoteRDDPlan['source'], { readonly kind: 'shuffle' }>,
  signal: AbortSignal,
  authToken: string,
  maxResponseBytes: number,
): Promise<readonly unknown[]> {
  const blocks = new Array<readonly unknown[]>(source.mapOutputs.length);
  let nextBlock = 0;
  let firstError: unknown;
  const readWorker = async (): Promise<void> => {
    while (!signal.aborted && firstError === undefined) {
      const blockIndex = nextBlock;
      nextBlock += 1;
      const mapOutput = source.mapOutputs[blockIndex];
      if (mapOutput === undefined) return;
      try {
        blocks[blockIndex] = await readShuffleBlock(
          source,
          mapOutput,
          signal,
          authToken,
          maxResponseBytes,
        );
      } catch (error) {
        if (firstError === undefined) firstError = error;
      }
    }
  };
  await Promise.all(Array.from(
    { length: Math.min(16, source.mapOutputs.length) },
    () => readWorker(),
  ));
  if (firstError !== undefined) throw firstError;
  signal.throwIfAborted();
  return blocks.flat();
}

async function readShuffleBlock(
  source: Extract<RemoteRDDPlan['source'], { readonly kind: 'shuffle' }>,
  mapOutput: Extract<RemoteRDDPlan['source'], { readonly kind: 'shuffle' }>['mapOutputs'][number],
  signal: AbortSignal,
  authToken: string,
  maxResponseBytes: number,
): Promise<readonly unknown[]> {
  signal.throwIfAborted();
  const reducePartitionId = (source.reducePartitionId + (mapOutput.roundRobinOffset ?? 0)) %
    source.numPartitions;
  const path = [
    'v1/shuffles',
    encodeURIComponent(source.contextId),
    encodeURIComponent(source.shuffleId),
    String(mapOutput.mapPartitionId),
    String(mapOutput.attemptNumber),
    String(reducePartitionId),
  ].join('/');
  const failure = {
    contextId: source.contextId,
    shuffleId: source.shuffleId,
    mapPartitionId: mapOutput.mapPartitionId,
    attemptNumber: mapOutput.attemptNumber,
    endpoint: mapOutput.endpoint,
  };
  let response: Response;
  try {
    response = await fetch(new URL(path, `${mapOutput.endpoint}/`), {
      headers: { authorization: `Bearer ${authToken}` },
      signal,
    });
  } catch (error) {
    signal.throwIfAborted();
    throw new ShuffleFetchError(failure, 'Shuffle worker is unavailable', { cause: error });
  }
  if (!response.ok) {
    await response.body?.cancel().catch(() => undefined);
    const message = `Shuffle block ${mapOutput.mapPartitionId}/${source.reducePartitionId} returned HTTP ${response.status}`;
    if (response.status === 404 || response.status >= 500) {
      throw new ShuffleFetchError(failure, message);
    }
    throw new SparkError('TASK_FAILED', message);
  }
  if (!(response.headers.get('content-type') ?? '').startsWith(
    'application/vnd.spark-typescript.shuffle-block',
  )) {
    throw invalidArgument('Shuffle worker returned an invalid block content type');
  }
  let body: Buffer;
  try {
    body = await readResponseBody(response, maxResponseBytes);
  } catch (error) {
    signal.throwIfAborted();
    if (error instanceof SparkError) throw error;
    throw new ShuffleFetchError(failure, 'Shuffle block could not be read', { cause: error });
  }
  const block = deserialize(body) as RemoteShuffleBlockUpload;
  validateShuffleBlockUpload(block);
  if (block.address.contextId !== source.contextId ||
    block.address.shuffleId !== source.shuffleId ||
    block.address.mapPartitionId !== mapOutput.mapPartitionId ||
    block.address.attemptNumber !== mapOutput.attemptNumber ||
    block.address.reducePartitionId !== reducePartitionId) {
    throw invalidArgument('Shuffle worker returned a block with mismatched identifiers');
  }
  return block.records;
}

async function readResponseBody(response: Response, maximumBytes: number): Promise<Buffer> {
  const contentLength = response.headers.get('content-length');
  if (contentLength !== null && Number(contentLength) > maximumBytes) {
    throw new SparkError('INVALID_ARGUMENT', 'Shuffle response exceeds the configured byte limit');
  }
  if (response.body === null) return Buffer.alloc(0);
  const reader = response.body.getReader();
  const chunks: Buffer[] = [];
  let total = 0;
  try {
    for (;;) {
      const { done, value } = await reader.read();
      if (done) return Buffer.concat(chunks, total);
      const chunk = Buffer.from(value);
      total += chunk.byteLength;
      if (total > maximumBytes) {
        await reader.cancel();
        throw new SparkError('INVALID_ARGUMENT', 'Shuffle response exceeds the configured byte limit');
      }
      chunks.push(chunk);
    }
  } finally {
    reader.releaseLock();
  }
}

function workerBroadcastKey(contextId: string, id: number): string {
  return `${contextId}:${id}`;
}

function validateOptions(options: SparkWorkerServerOptions): void {
  if (options === null || typeof options !== 'object') {
    throw invalidArgument('Worker options must be an object');
  }
  if (typeof options.authToken !== 'string' || options.authToken.trim().length < 16) {
    throw invalidArgument('Worker authToken must contain at least 16 characters');
  }
  for (const [name, value] of [
    ['port', options.port ?? 0],
    ['maxRequestBytes', options.maxRequestBytes ?? 64 * 1024 * 1024],
    ['maxResponseBytes', options.maxResponseBytes ?? 64 * 1024 * 1024],
  ] as const) {
    if (!Number.isSafeInteger(value) || value < (name === 'port' ? 0 : 1) ||
      (name === 'port' && value > 65535)) {
      throw invalidArgument(`Worker ${name} has an invalid value`);
    }
  }
  if (options.host !== undefined && typeof options.host !== 'string') {
    throw invalidArgument('Worker host must be a string');
  }
  if (options.host !== undefined && options.host.trim().length === 0) {
    throw invalidArgument('Worker host must not be empty');
  }
  if (options.shuffleDirectory !== undefined &&
    (typeof options.shuffleDirectory !== 'string' ||
      options.shuffleDirectory.trim().length === 0)) {
    throw invalidArgument('Worker shuffleDirectory must be a non-empty path');
  }
  if (options.advertisedHost !== undefined) {
    formatAdvertisedHost(options.advertisedHost);
  }
}

function formatAdvertisedHost(host: string): string {
  if (typeof host !== 'string' || host.trim().length === 0) {
    throw invalidArgument('Worker advertisedHost must be a non-empty hostname or IP address');
  }
  const unwrapped = host.startsWith('[') && host.endsWith(']')
    ? host.slice(1, -1)
    : host;
  const formatted = unwrapped.includes(':') ? `[${unwrapped}]` : unwrapped;
  let parsed: URL;
  try {
    parsed = new URL(`http://${formatted}`);
  } catch {
    throw invalidArgument('Worker advertisedHost must be a hostname or IP address');
  }
  if (parsed.username.length > 0 || parsed.password.length > 0 ||
    parsed.port.length > 0 || parsed.pathname !== '/' || parsed.search.length > 0 ||
    parsed.hash.length > 0) {
    throw invalidArgument('Worker advertisedHost must not include a port, path, or credentials');
  }
  return parsed.hostname.startsWith('[')
    ? parsed.hostname
    : parsed.hostname.includes(':') ? `[${parsed.hostname}]` : parsed.hostname;
}

function authorized(request: IncomingMessage, expected: Buffer): boolean {
  const authorization = request.headers.authorization;
  if (authorization === undefined || !authorization.startsWith('Bearer ')) return false;
  const actual = Buffer.from(authorization.slice(7));
  return actual.length === expected.length && timingSafeEqual(actual, expected);
}

async function readRequestBody(
  request: IncomingMessage,
  maximumBytes: number,
): Promise<Buffer> {
  const chunks: Buffer[] = [];
  let total = 0;
  for await (const chunk of request) {
    const bytes = Buffer.isBuffer(chunk) ? chunk : Buffer.from(chunk);
    total += bytes.byteLength;
    if (total > maximumBytes) throw new SparkError('INVALID_ARGUMENT', 'Worker request exceeds the configured byte limit');
    chunks.push(bytes);
  }
  return Buffer.concat(chunks, total);
}

function validateTaskRequest(task: RemoteTaskRequest): void {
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
  if (depth > 32 || !isRecord(value) || !Array.isArray(value.operations) ||
    !isRecord(value.source)) {
    throw invalidArgument('Remote task plan is invalid');
  }
  const source = value.source;
  if (source.kind === 'parallelized') {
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
      source.step === 0n || typeof source.baseSize !== 'bigint' ||
      source.baseSize < 0n || typeof source.extraItems !== 'bigint' ||
      source.extraItems < 0n || typeof source.outputBigInt !== 'boolean' ||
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
  } else if (source.kind === 'zip' || source.kind === 'zipPartitions') {
    if (typeof source.leftPartitionId !== 'number' ||
      !Number.isSafeInteger(source.leftPartitionId) ||
      source.leftPartitionId !== partitionId ||
      typeof source.rightPartitionId !== 'number' ||
      !Number.isSafeInteger(source.rightPartitionId) ||
      source.rightPartitionId !== partitionId ||
      typeof source.outputPartitionId !== 'number' ||
      !Number.isSafeInteger(source.outputPartitionId) ||
      source.outputPartitionId !== partitionId) {
      throw invalidArgument('Remote zip task source is invalid');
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
    !Array.isArray(value.mapOutputs)) {
    throw invalidArgument('Remote shuffle task source is invalid');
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
      endpoint.search.length > 0 || endpoint.hash.length > 0 || endpoint.pathname !== '/') {
      throw invalidArgument('Remote shuffle map output endpoint is invalid');
    }
  }
}

function validateShuffleOutput(value: RemoteShuffleOutputDescriptor): void {
  if (!isRecord(value) || typeof value.contextId !== 'string' ||
    typeof value.shuffleId !== 'string' || !Number.isSafeInteger(value.numPartitions) ||
    value.numPartitions < 1 ||
    (value.partitionMode !== 'pairs' && value.partitionMode !== 'roundRobin')) {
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

function isRecord(value: unknown): value is Record<string, unknown> {
  return value !== null && typeof value === 'object' && !Array.isArray(value);
}

function sendError(response: ServerResponse, status: number, message: string): void {
  if (response.destroyed) return;
  response.writeHead(status, { 'content-type': 'application/json' });
  response.end(JSON.stringify({ error: message }));
}
