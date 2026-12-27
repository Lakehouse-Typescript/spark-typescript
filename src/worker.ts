import { scanKafkaPartition } from './kafka-source.js';
import type { KafkaReadClient } from './kafka-partition.js';
import type { ConnectorPartition } from './remote.js';
import { createReadStream } from 'node:fs';
import { stat } from 'node:fs/promises';
import { join } from 'node:path';
import { parseLocation, type SparkFileSystem } from './file-system.js';
import { timingSafeEqual } from 'node:crypto';
import { createServer } from 'node:http';
import { createServer as createHttpsServer, type ServerOptions as HttpsServerOptions } from 'node:https';
import type { IncomingMessage, Server, ServerResponse } from 'node:http';
import type { AddressInfo } from 'node:net';
import { availableParallelism } from 'node:os';
import { deserialize, serialize } from 'node:v8';
import { scanIcebergPartition, type IcebergCatalog } from './iceberg-catalog.js';
import { SparkError, invalidArgument } from './errors.js';
import { isLoopbackHost } from './network.js';
import type { RemoteBroadcastCapture } from './remote.js';
import { broadcastKey, describeTaskFailure, failedTaskReply } from './remote-task.js';
import { RemoteTaskThreads, type ThreadCall } from './remote-threads.js';
import {
  queuedPadding,
  runningPadding,
  taskContentType,
  taskContextHeader,
  taskQueuedHeader,
  taskShuffleHeader,
  validateShuffleBlockUpload,
  validateWorkerContextId,
  type RemoteShuffleBlockUpload,
  type RemoteTaskRequest,
} from './remote-validation.js';
import { fetchShuffleBlock, shuffleBlockContentType } from './shuffle-fetch.js';
import { ShuffleBlockStore, validateShuffleBlockAddress } from './shuffle-store.js';
import type { ShuffleBlockAddress } from './shuffle-store.js';

const defaultFetchTimeoutMs = 30_000;

export interface SparkWorkerServerOptions {
  /** Delta table roots, keyed by the name used in workerTable. */
  readonly deltaTables?: Readonly<Record<string, string>>;
  /** Local Lance dataset roots, keyed by the name used in workerDataset. */
  readonly lanceDatasets?: Readonly<Record<string, string>>;
  /** Kafka clients owned by this worker, keyed by workerClient. */
  readonly kafkaClients?: Readonly<Record<string, KafkaReadClient>>;
  readonly icebergCatalogs?: Readonly<Record<string, IcebergCatalog>>;
  /** Explicitly permit task uploads to private staging paths on these roots. */
  readonly fileWriters?: Readonly<Record<string, Pick<SparkFileSystem, 'stagePart' | 'openStage'>>>;
  /** Worker-local readers keyed by storage root. */
  readonly fileSystems?: Readonly<Record<string, Pick<SparkFileSystem, 'read' | 'readRange'>>>;
  readonly host?: string;
  readonly advertisedHost?: string;
  readonly port?: number;
  readonly authToken: string;
  readonly maxRequestBytes?: number;
  readonly maxResponseBytes?: number;
  readonly shuffleDirectory?: string;
  readonly tls?: HttpsServerOptions;
  readonly allowInsecureHttp?: boolean;
  readonly contextLeaseMs?: number;
  /** How many tasks may run at the same time. Defaults to the number of CPUs, and at least 4. */
  readonly maxConcurrentTasks?: number;
}

interface ActiveTask {
  readonly contextId: string | undefined;
  /** The shuffle whose map output the task writes. */
  readonly shuffleId: string | undefined;
  readonly completion: Promise<void>;
}

interface ContextLease {
  lastSeen: number;
  expiring?: Promise<void>;
}

interface RemoteBroadcastRequest extends RemoteBroadcastCapture {
  readonly value: unknown;
}

/** Runs authenticated TypeScript partition tasks for remote SparkContext instances. */
export class SparkWorkerServer {
  #url = '';
  #closed = false;
  #closePromise: Promise<void> | undefined;
  readonly #server: Server;
  readonly #uploads = new WeakMap<AbortSignal, import('./file-system.js').StageWriter>();
  readonly #writers = new Map<string, Pick<SparkFileSystem, 'stagePart' | 'openStage'>>();
  readonly #deltaTables = new Map<string, string>();
  readonly #lanceDatasets = new Map<string, string>();
  readonly #kafkaClients = new Map<string, KafkaReadClient>();
  readonly #icebergCatalogs = new Map<string, IcebergCatalog>();
  readonly #readers = new Map<string, Pick<SparkFileSystem, 'read' | 'readRange'>>();
  readonly #streams = new WeakMap<AbortSignal, Map<number, AsyncIterator<Uint8Array>>>();
  readonly #shuffleStore: ShuffleBlockStore;
  readonly #threads: RemoteTaskThreads;
  readonly #authToken: string;
  readonly #expectedToken: Buffer;
  readonly #maxRequestBytes: number;
  readonly #maxResponseBytes: number;
  readonly #activeTasks = new Map<AbortController, ActiveTask>();
  readonly #contextLeases = new Map<string, ContextLease>();
  readonly #contextLeaseMs: number;
  readonly #leaseCheckMs: number;
  #leaseTimer: NodeJS.Timeout | undefined;
  #lastLeaseCheck = performance.now();
  /** Encoded broadcast uploads. Each task thread decodes its own copy. */
  readonly #broadcasts = new Map<string, Buffer>();
  #completedTasks = 0;
  #broadcastUploadCount = 0;

  private constructor(options: SparkWorkerServerOptions, shuffleStore: ShuffleBlockStore) {
    const handle = (request: IncomingMessage, response: ServerResponse): void => {
      void this.#handleRequest(request, response).catch((error: unknown) => {
        if (response.destroyed) return;
        if (response.headersSent) response.destroy();
        else sendError(response, 500, describeTaskFailure(error).message);
      });
    };
    this.#server = options.tls === undefined
      ? createServer(handle) : createHttpsServer(options.tls, handle);
    for (const [root, writer] of Object.entries(options.fileWriters ?? {})) {
      const { key, path } = parseLocation(root);
      if (!key || path !== '/' || this.#writers.has(key) || (typeof writer?.stagePart !== 'function' && typeof writer?.openStage !== 'function')) {
        throw invalidArgument('Expected a unique worker filesystem root and writer');
      }
      this.#writers.set(key, writer);
    }
    for (const [name, path] of Object.entries(options.deltaTables ?? {})) {
      if (!name.trim() || !path.trim()) throw invalidArgument('Invalid worker Delta table');
      this.#deltaTables.set(name, path);
    }
    for (const [name, path] of Object.entries(options.lanceDatasets ?? {})) {
      if (!name.trim() || !path.trim()) throw invalidArgument('Invalid worker Lance dataset');
      this.#lanceDatasets.set(name, path);
    }
    for (const [name, client] of Object.entries(options.kafkaClients ?? {})) {
      if (!name.trim() || typeof client?.consumer !== 'function') throw invalidArgument('Invalid worker Kafka client');
      this.#kafkaClients.set(name, client);
    }
    for (const [name, catalog] of Object.entries(options.icebergCatalogs ?? {})) {
      if (!name.trim() || typeof catalog?.loadTable !== 'function') throw invalidArgument('Invalid worker Iceberg catalog');
      this.#icebergCatalogs.set(name, catalog);
    }
    for (const [root, reader] of Object.entries(options.fileSystems ?? {})) {
      const { key, path } = parseLocation(root);
      if (!key || path !== '/' || this.#readers.has(key) || typeof reader?.read !== 'function') {
        throw invalidArgument('Expected a unique worker filesystem root and reader');
      }
      this.#readers.set(key, reader);
    }
    this.#shuffleStore = shuffleStore;
    this.#authToken = options.authToken.trim();
    this.#expectedToken = Buffer.from(this.#authToken);
    this.#maxRequestBytes = options.maxRequestBytes ?? 64 * 1024 * 1024;
    this.#maxResponseBytes = options.maxResponseBytes ?? 64 * 1024 * 1024;
    this.#contextLeaseMs = options.contextLeaseMs ?? 120_000;
    this.#leaseCheckMs =
      Math.max(10, Math.min(30_000, Math.floor(this.#contextLeaseMs / 3)));
    this.#threads = new RemoteTaskThreads(
      options.maxConcurrentTasks ?? Math.max(4, availableParallelism()),
      {
        shuffleDirectory: shuffleStore.directory,
        maxRequestBytes: this.#maxRequestBytes,
        maxResponseBytes: this.#maxResponseBytes,
      },
      (call, signal) => this.#answerTask(call, signal),
    );
  }

  static async start(options: SparkWorkerServerOptions): Promise<SparkWorkerServer> {
    validateOptions(options);
    const shuffleStore = await ShuffleBlockStore.create(options.shuffleDirectory);
    let worker: SparkWorkerServer;
    try {
      worker = new SparkWorkerServer(options, shuffleStore);
    } catch (error) {
      await shuffleStore.close();
      throw error;
    }
    const server = worker.#server;
    try {
      await new Promise<void>((resolve, reject) => {
        const onError = (error: Error): void => reject(error);
        server.once('error', onError);
        server.listen(options.port ?? 0, options.host ?? '127.0.0.1', () => {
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
    worker.#url = `${options.tls === undefined ? 'http' : 'https'}://${urlHost}:${bound.port}`;
    worker.#lastLeaseCheck = performance.now();
    worker.#leaseTimer = setInterval(() => worker.#expireContexts(), worker.#leaseCheckMs);
    worker.#leaseTimer.unref();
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
    return this.#broadcasts.size;
  }

  get broadcastUploadCount(): number {
    return this.#broadcastUploadCount;
  }

  #touchContext(contextId: string): ContextLease {
    validateWorkerContextId(contextId);
    let lease = this.#contextLeases.get(contextId);
    if (lease === undefined) {
      lease = { lastSeen: Date.now() };
      this.#contextLeases.set(contextId, lease);
    }
    if (lease.expiring !== undefined) {
      throw new SparkError('CONTEXT_STOPPED', 'Worker context is being released');
    }
    lease.lastSeen = Date.now();
    return lease;
  }

  #deleteBroadcasts(contextId: string, id?: number): void {
    const prefix = `${contextId}:`;
    for (const key of this.#broadcasts.keys()) {
      if (id === undefined ? key.startsWith(prefix) : key === broadcastKey(contextId, id)) {
        this.#broadcasts.delete(key);
        this.#threads.forgetBroadcast(contextId, Number(key.slice(prefix.length)));
      }
    }
  }

  /** Cancels matching tasks and waits until they no longer write any files. */
  async #cancelTasks(
    matches: (task: ActiveTask) => boolean,
    reason: string,
  ): Promise<void> {
    const cancelled = [...this.#activeTasks].filter(([, task]) => matches(task));
    for (const [controller] of cancelled) {
      controller.abort(new SparkError('CONTEXT_STOPPED', reason));
    }
    await Promise.all(cancelled.map(([, { completion }]) => completion));
  }

  #releaseContext(contextId: string): Promise<void> {
    validateWorkerContextId(contextId);
    let lease = this.#contextLeases.get(contextId);
    if (lease === undefined) {
      lease = { lastSeen: 0 };
      this.#contextLeases.set(contextId, lease);
    }
    if (lease.expiring !== undefined) return lease.expiring;
    const current = lease;
    const pending = (async () => {
      await this.#cancelTasks((task) => task.contextId === contextId, 'Worker context was released');
      await this.#threads.release(contextId);
      await this.#shuffleStore.deleteContext(contextId);
      this.#deleteBroadcasts(contextId);
    })();
    current.expiring = pending;
    void pending.then(() => {
      if (this.#contextLeases.get(contextId) === current) this.#contextLeases.delete(contextId);
    }, () => {
      delete current.expiring;
      current.lastSeen = 0;
    });
    return pending;
  }

  #expireContexts(): void {
    const now = performance.now();
    const delayed = now - this.#lastLeaseCheck > 2 * this.#leaseCheckMs;
    this.#lastLeaseCheck = now;
    const running = new Set([...this.#activeTasks.values()].map(({ contextId }) => contextId));
    const cutoff = Date.now() - this.#contextLeaseMs;
    for (const [id, lease] of this.#contextLeases) {
      // After a pause of this process, heartbeats may be waiting to be read.
      if (delayed) lease.lastSeen = Math.max(lease.lastSeen, cutoff + this.#leaseCheckMs);
      if (lease.lastSeen <= cutoff && lease.expiring === undefined && !running.has(id)) {
        void this.#releaseContext(id).catch(() => undefined);
      }
    }
  }

  /** Calls `close()` at the end of an `await using` scope. */
  [Symbol.asyncDispose](): Promise<void> {
    return this.close();
  }

  close(): Promise<void> {
    if (this.#closePromise !== undefined) return this.#closePromise;
    this.#closed = true;
    if (this.#leaseTimer !== undefined) clearInterval(this.#leaseTimer);
    this.#closePromise = Promise.resolve().then(() => this.#finishClose());
    return this.#closePromise;
  }

  async #finishClose(): Promise<void> {
    const cancelled = this.#cancelTasks(() => true, 'Worker server is closing');
    const closed = new Promise<void>((resolve, reject) => {
      this.#server.close((error) => error === undefined ? resolve() : reject(error));
    });
    this.#server.closeAllConnections();
    await closed;
    await cancelled;
    await Promise.allSettled([...this.#contextLeases.values()].flatMap((lease) =>
      lease.expiring === undefined ? [] : [lease.expiring]));
    await this.#threads.close();
    this.#contextLeases.clear();
    this.#broadcasts.clear();
    await this.#shuffleStore.close();
  }

  async #handleRequest(request: IncomingMessage, response: ServerResponse): Promise<void> {
    const target = request.url ?? '/';
    const url = URL.canParse(target, 'http://worker.local')
      ? new URL(target, 'http://worker.local') : undefined;
    const route = url === undefined || url.search.length > 0
      ? '' : `${request.method} ${url.pathname}`;
    if (route === 'GET /health') {
      response.writeHead(200, { 'content-type': 'application/json' });
      response.end('{"status":"ok"}');
      return;
    }
    const handler = this.#findRoute(route, request, response);
    if (handler === undefined) {
      request.resume();
      response.writeHead(404);
      response.end();
      return;
    }
    if (!authorized(request, this.#expectedToken)) {
      request.resume();
      sendError(response, 401, 'The authentication token does not match this worker');
      return;
    }
    await handler();
  }

  #findRoute(
    route: string,
    request: IncomingMessage,
    response: ServerResponse,
  ): (() => Promise<void>) | undefined {
    if (route === 'POST /v1/tasks') {
      return () => this.#withBody(request, response, (body) =>
        this.#runTask(request, response, body));
    }
    if (route === 'PUT /v1/broadcasts') {
      return () => this.#withBody(request, response, (body) =>
        this.#storeBroadcast(response, body));
    }
    if (route === 'PUT /v1/shuffles') {
      return () => this.#withBody(request, response, (body) =>
        this.#storeShuffleBlock(response, body));
    }
    const context = /^(PUT|DELETE) \/v1\/contexts\/([A-Za-z0-9_-]{1,128})$/u.exec(route);
    if (context !== null) {
      return () => reply(response, 409, async () => {
        if (context[1] === 'PUT') this.#touchContext(context[2]!);
        else await this.#releaseContext(context[2]!);
      });
    }
    const block =
      /^GET \/v1\/shuffles\/([^/]+)\/([^/]+)\/(\d+)\/(\d+)\/(\d+)(?:\/(\d+))?$/u.exec(route);
    if (block !== null) return () => this.#sendShuffleBlock(response, block);
    const shuffle = /^DELETE \/v1\/shuffles\/([^/]+)\/([^/]+)$/u.exec(route);
    if (shuffle !== null) {
      return () => reply(response, 400, async () => {
        const contextId = decodeURIComponent(shuffle[1]!);
        const shuffleId = decodeURIComponent(shuffle[2]!);
        // A map task that is still being cancelled could recreate the files.
        await this.#cancelTasks(
          (task) => task.contextId === contextId && task.shuffleId === shuffleId,
          'Shuffle was deleted',
        );
        await this.#shuffleStore.deleteShuffle(contextId, shuffleId);
      });
    }
    const broadcast = /^DELETE \/v1\/broadcasts\/([^/]+)(?:\/(\d+))?$/u.exec(route);
    if (broadcast !== null) {
      return () => reply(response, 400, () => {
        const id = broadcast[2] === undefined ? undefined : Number(broadcast[2]);
        if (id !== undefined && !Number.isSafeInteger(id)) {
          throw invalidArgument('Broadcast identifier is invalid');
        }
        this.#deleteBroadcasts(decodeURIComponent(broadcast[1]!), id);
      });
    }
    return undefined;
  }

  async #withBody(
    request: IncomingMessage,
    response: ServerResponse,
    use: (body: Buffer) => Promise<void>,
  ): Promise<void> {
    let body: Buffer;
    try {
      body = await readRequestBody(request, this.#maxRequestBytes);
    } catch (error) {
      sendError(response, 413, describeTaskFailure(error).message);
      return;
    }
    await use(body);
  }

  #storeBroadcast(response: ServerResponse, body: Buffer): Promise<void> {
    return reply(response, 400, () => {
      const broadcast = deserialize(body) as RemoteBroadcastRequest;
      validateBroadcastRequest(broadcast);
      this.#touchContext(broadcast.contextId);
      this.#broadcasts.set(broadcastKey(broadcast.contextId, broadcast.id), body);
      this.#threads.forgetBroadcast(broadcast.contextId, broadcast.id);
      this.#broadcastUploadCount += 1;
    });
  }

  async #storeShuffleBlock(response: ServerResponse, body: Buffer): Promise<void> {
    let block: RemoteShuffleBlockUpload;
    try {
      block = deserialize(body) as RemoteShuffleBlockUpload;
      validateShuffleBlockUpload(block);
      this.#touchContext(block.address.contextId);
    } catch (error) {
      sendError(response, error instanceof SparkError ? 400 : 500,
        describeTaskFailure(error).message);
      return;
    }
    await reply(response, 500, () => this.#shuffleStore.write(block.address, body));
  }

  async #sendShuffleBlock(response: ServerResponse, match: RegExpExecArray): Promise<void> {
    let block: Buffer | undefined;
    try {
      const address = {
        contextId: decodeURIComponent(match[1]!),
        shuffleId: decodeURIComponent(match[2]!),
        mapPartitionId: Number(match[3]),
        attemptNumber: Number(match[4]),
        reducePartitionId: Number(match[5]),
        ...(match[6] === undefined ? {} : { chunkIndex: Number(match[6]) }),
      } satisfies ShuffleBlockAddress;
      validateShuffleBlockAddress(address);
      this.#touchContext(address.contextId);
      block = await this.#shuffleStore.read(address);
    } catch (error) {
      sendError(response, 400, describeTaskFailure(error).message);
      return;
    }
    if (block === undefined) {
      response.writeHead(404);
      response.end();
      return;
    }
    if (block.byteLength > this.#maxResponseBytes) {
      sendError(response, 413, 'Shuffle block exceeds the configured response byte limit');
      return;
    }
    response.writeHead(200, { 'content-type': shuffleBlockContentType });
    response.end(block);
  }

  async #runTask(
    request: IncomingMessage,
    response: ServerResponse,
    body: Buffer,
  ): Promise<void> {
    const controller = new AbortController();
    let contextId: string | undefined;
    let finish: () => void;
    try {
      const owner = taskOwner(request, body);
      contextId = owner.contextId;
      if (contextId !== undefined) this.#touchContext(contextId);
      if (this.#closed) throw new SparkError('CONTEXT_STOPPED', 'Worker server is closing');
      const completion = new Promise<void>((resolve) => { finish = resolve; });
      this.#activeTasks.set(controller, { ...owner, completion });
    } catch (error) {
      const stopped = error instanceof SparkError && error.code === 'CONTEXT_STOPPED';
      sendError(response, stopped ? 503 : 400, describeTaskFailure(error).message);
      return;
    }
    const disconnect = (): void => {
      if (!response.writableEnded) controller.abort(new Error('Client disconnected'));
    };
    response.once('close', disconnect);
    if (response.destroyed) disconnect();
    // HTTP clients give up on a response that stays silent for minutes.
    let paddingByte = runningPadding;
    const pad = (): void => {
      if (!response.headersSent) {
        response.writeHead(200, {
          'content-type': taskContentType,
          ...(paddingByte === queuedPadding ? { [taskQueuedHeader]: '1' } : {}),
        });
      }
      response.write(Buffer.of(paddingByte));
    };
    const padding = setInterval(pad, Math.min(20_000, this.#leaseCheckMs));
    try {
      // The driver learns when the task starts, because waiting for a thread
      // does not count against the task's deadline.
      const result = await this.#threads.run(contextId ?? '', body, controller.signal, (queued) => {
        paddingByte = queued ? queuedPadding : runningPadding;
        pad();
      }).finally(async () => {
        // Close failed writers before the driver can retry or remove the staging directory.
        const upload = this.#uploads.get(controller.signal);
        this.#uploads.delete(controller.signal);
        if (upload) await upload.abort().catch(error => process.emitWarning('Upload abort failed: ' + error));
      });
      controller.signal.throwIfAborted();
      if (response.headersSent && typeof result.body === 'string') {
        response.end(failedTaskReply(new SparkError('INVALID_ARGUMENT', result.body)).body);
      } else if (typeof result.body === 'string') {
        sendError(response, result.status, result.body);
      } else {
        if (!response.headersSent) {
          response.writeHead(result.status, { 'content-type': taskContentType });
        }
        response.end(result.body);
        if (result.status === 200) this.#completedTasks += 1;
      }
    } catch (error) {
      if (response.destroyed) return;
      const { body: failure } = failedTaskReply(controller.signal.aborted
        ? controller.signal.reason : error);
      if (response.headersSent) response.end(failure);
      else if (controller.signal.aborted) {
        sendError(response, 503, describeTaskFailure(controller.signal.reason).message);
      } else {
        response.writeHead(500, { 'content-type': taskContentType });
        response.end(failure);
      }
    } finally {
      clearInterval(padding);
      const streams = this.#streams.get(controller.signal);
      this.#streams.delete(controller.signal);
      if (streams) {
        await Promise.allSettled([...streams.values()].map(async stream => stream.return?.()));
      }
      if (controller.signal.aborted) await this.#deleteOutput(body).catch(() => undefined);
      // A long-running task is active for its entire lifetime, including stream cleanup.
      const lease = contextId === undefined ? undefined : this.#contextLeases.get(contextId);
      if (lease && !lease.expiring) lease.lastSeen = Date.now();
      this.#activeTasks.delete(controller);
      finish!();
    }
  }

  /** Removes what a cancelled map task has written so far. */
  async #deleteOutput(body: Buffer): Promise<void> {
    const { shuffleOutput, partitionId, attemptNumber } = deserialize(body) as RemoteTaskRequest;
    if (shuffleOutput === undefined) return;
    await this.#shuffleStore.deleteMapOutput({
      contextId: shuffleOutput.contextId,
      shuffleId: shuffleOutput.shuffleId,
      mapPartitionId: partitionId,
      attemptNumber,
      reducePartitionId: 0,
    });
  }

  async *#connectorPages(source: ConnectorPartition, signal: AbortSignal) {
    let page: unknown[] = [];
    let target = 1;
    const rows = source.kind === 'delta'
      ? (await import('./delta-source.js')).scanDeltaPartition(source, this.#deltaTables, signal)
      : source.kind === 'lance'
      ? (await import('./lance-source.js')).scanLancePartition(source, this.#lanceDatasets, signal)
      : source.kind === 'kafka'
      ? scanKafkaPartition(source, this.#kafkaClients, signal)
      : scanIcebergPartition(source, this.#icebergCatalogs, signal);
    for await (const row of rows) {
      page.push(row);
      if (page.length === target) {
        yield serialize(page);
        target = Math.min(128, target * 2);
        page = [];
      }
    }
    if (page.length) yield serialize(page);
  }

  async #answerTask(call: ThreadCall, signal: AbortSignal): Promise<Uint8Array | undefined> {
    if (call.kind === 'writeUpload' || call.kind === 'finishUpload') {
      signal.throwIfAborted();
      const upload = this.#uploads.get(signal);
      if (!upload) throw invalidArgument('Worker upload is not open');
      if (call.kind === 'writeUpload') await upload.write(call.bytes);
      else {
        await upload.finish();
        this.#uploads.delete(signal);
      }
      return undefined;
    }
    if (call.kind === 'upload' || call.kind === 'beginUpload') {
      signal.throwIfAborted();
      const { key, path } = parseLocation(call.uri);
      const writer = key ? this.#writers.get(key) : undefined;
      if (!writer || !path || !/\/\.spark-tasks-[a-f0-9-]{36}$/.test(path) ||
        !/^[a-f0-9-]{36}$/.test(call.attempt)) throw invalidArgument('Invalid or unregistered worker writer for ' + key);
      if (call.kind === 'beginUpload') {
        if (!writer.openStage) return undefined;
        const upload = await writer.openStage(path + '/' + call.attempt, signal);
        if (signal.aborted) { await upload.abort(); signal.throwIfAborted(); }
        this.#uploads.set(signal, upload);
        return Uint8Array.of(1);
      }
      if (!writer.stagePart) throw invalidArgument('Expected a streaming worker upload');
      const file = join(this.#shuffleStore.directory, 'output-' + call.attempt);
      await writer.stagePart(path + '/' + call.attempt, {
        name: call.attempt, size: (await stat(file)).size, open: () => createReadStream(file),
      }, signal);
      return undefined;
    }
    if (call.kind === 'file' || call.kind === 'connector') {
      signal.throwIfAborted();
      const streams = this.#streams.get(signal) ?? new Map<number, AsyncIterator<Uint8Array>>();
      this.#streams.set(signal, streams);
      let stream = streams.get(call.id);
      if (call.close) {
        streams.delete(call.id);
        await stream?.return?.();
        return undefined;
      }
      if (!stream && call.kind === 'connector') {
        if (!call.source) throw invalidArgument('Missing connector partition');
        stream = this.#connectorPages(call.source, signal);
        streams.set(call.id, stream);
      } else if (!stream && call.kind === 'file') {
        const { key, path } = parseLocation(call.uri);
        const reader = key && this.#readers.get(key);
        if (!reader || !path) throw invalidArgument('Register a worker reader for ' + key);
        if (call.range && !reader.readRange) throw invalidArgument('Worker reader requires range support');
        const input = call.range ? reader.readRange!(path, ...call.range, signal) : reader.read(path, signal);
        stream = input[Symbol.asyncIterator]();
        streams.set(call.id, stream);
      }
      if (!stream) throw invalidArgument('Missing worker input stream');
      const chunk = await stream.next();
      if (chunk.done) { streams.delete(call.id); return undefined; }
      return new Uint8Array(chunk.value);
    }
    if (call.kind === 'broadcast') {
      return this.#broadcasts.get(broadcastKey(call.contextId, call.id));
    }
    const { source, mapOutput, partition, chunkIndex } = call.request;
    return fetchShuffleBlock({
      endpoint: mapOutput.endpoint,
      contextId: source.contextId,
      shuffleId: source.shuffleId,
      mapPartitionId: mapOutput.mapPartitionId,
      attemptNumber: mapOutput.attemptNumber,
      partition,
      chunkIndex,
      timeoutMs: source.fetchTimeoutMs ?? defaultFetchTimeoutMs,
      maximumBytes: this.#maxResponseBytes,
      authToken: this.#authToken,
    }, signal);
  }
}

/** Reads which driver and shuffle a task belongs to. */
function taskOwner(
  request: IncomingMessage,
  body: Buffer,
): Pick<ActiveTask, 'contextId' | 'shuffleId'> {
  const contextId = request.headers[taskContextHeader];
  if (typeof contextId === 'string') {
    const shuffleId = request.headers[taskShuffleHeader];
    return { contextId, shuffleId: typeof shuffleId === 'string' ? shuffleId : undefined };
  }
  const task = deserialize(body) as RemoteTaskRequest | null;
  return {
    contextId: task?.contextId ?? task?.shuffleOutput?.contextId,
    shuffleId: task?.shuffleOutput?.shuffleId,
  };
}

async function reply(
  response: ServerResponse,
  failureStatus: number,
  action: () => void | Promise<void>,
): Promise<void> {
  try {
    await action();
  } catch (error) {
    sendError(response, failureStatus, describeTaskFailure(error).message);
    return;
  }
  response.writeHead(204);
  response.end();
}

function validateBroadcastRequest(value: RemoteBroadcastRequest): void {
  if (value === null || typeof value !== 'object' ||
    value.__sparkBroadcast !== true || typeof value.contextId !== 'string' ||
    value.contextId.length === 0 || value.contextId.length > 128 ||
    !Number.isSafeInteger(value.id) || value.id < 0 || !('value' in value)) {
    throw invalidArgument('Remote broadcast request is invalid');
  }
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
    ['maxConcurrentTasks', options.maxConcurrentTasks ?? 1],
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
  if (options.allowInsecureHttp !== undefined && typeof options.allowInsecureHttp !== 'boolean') {
    throw invalidArgument('Worker allowInsecureHttp must be a boolean');
  }
  if (options.contextLeaseMs !== undefined &&
    (!Number.isSafeInteger(options.contextLeaseMs) ||
      options.contextLeaseMs < 100 || options.contextLeaseMs > 2_147_483_647)) {
    throw invalidArgument('Worker contextLeaseMs must be between 100 and 2147483647');
  }
  if (options.tls !== undefined && (options.tls === null ||
    typeof options.tls !== 'object' ||
    (options.tls.pfx === undefined && (options.tls.key === undefined || options.tls.cert === undefined)))) {
    throw invalidArgument('Worker TLS requires a key and certificate or a PFX');
  }
  if (options.tls === undefined && !options.allowInsecureHttp &&
    !isLoopbackHost(options.host ?? '127.0.0.1')) {
    throw invalidArgument('Worker HTTP outside loopback requires allowInsecureHttp or TLS');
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
  let chunks: Buffer[] = [];
  let total = 0;
  for await (const chunk of request as AsyncIterable<Buffer>) {
    total += chunk.byteLength;
    if (total <= maximumBytes) chunks.push(chunk);
    // The rest is still read. Answering earlier would break the connection
    // while the client is sending, and it would not see the response.
    else chunks = [];
  }
  if (total > maximumBytes) {
    throw invalidArgument(`Worker request of ${total} bytes exceeds the configured ` +
      `byte limit of ${maximumBytes} (maxRequestBytes)`);
  }
  return Buffer.concat(chunks, total);
}

function sendError(response: ServerResponse, status: number, message: string): void {
  if (response.destroyed) return;
  response.writeHead(status, { 'content-type': 'application/json' });
  response.end(JSON.stringify({ error: message }));
}
