import { deserialize } from 'node:v8';
import { parentPort, workerData } from 'node:worker_threads';
import { SparkError } from './errors.js';
import {
  broadcastKey,
  describeTaskFailure,
  failedTaskReply,
  runRemoteTask,
  type RemoteTaskReply,
  type RemoteTaskServices,
} from './remote-task.js';
import {
  receiveHostReply,
  type HostReply,
  type ThreadCall,
  type ThreadMessage,
  type ThreadOptions,
  type WorkerMessage,
} from './remote-threads.js';
import { RealmGuard } from './realm-guard.js';
import { ShuffleBlockStore } from './shuffle-store.js';

if (parentPort === null) throw new Error('A remote task thread requires a parent port');
const port = parentPort;
const options = workerData as ThreadOptions;
const broadcasts = new Map<string, { readonly value: unknown }>();
const calls = new Map<number, {
  readonly resolve: (bytes: Uint8Array | undefined) => void;
  readonly reject: (error: unknown) => void;
}>();
const realm = new RealmGuard();
let nextCall = 0;
let current: {
  readonly controller: AbortController;
  readonly crash: (error: unknown) => void;
} | undefined;

function send(message: ThreadMessage): void {
  port.postMessage(message);
}

function callHost(call: ThreadCall): Promise<Uint8Array | undefined> {
  const id = nextCall;
  nextCall += 1;
  return new Promise((resolve, reject) => {
    calls.set(id, { resolve, reject });
    send({ type: 'call', id, call });
  });
}

let nextFile = 0;
const services: RemoteTaskServices = {
  async beginUpload(uri, attempt) {
    const ready = await callHost({ kind: 'beginUpload', uri, attempt });
    if (!ready) return undefined;
    return {
      async write(bytes) {
        for (let offset = 0; offset < bytes.length; offset += 256 * 1024) {
          await callHost({ kind: 'writeUpload', bytes: new Uint8Array(bytes.subarray(offset, offset + 256 * 1024)) });
        }
      },
      async finish() { await callHost({ kind: 'finishUpload' }); },
    };
  },
  async upload(uri, attempt) { await callHost({ kind: 'upload', uri, attempt }); },
  async *readConnector(source) {
    const id = nextFile++;
    let done = false;
    try {
      let first = true;
      while (true) {
        const page = await callHost({ kind: 'connector', id, close: false, ...(first && { source }) });
        if (!page) { done = true; return; }
        first = false;
        yield* deserialize(page);
      }
    } finally {
      if (!done) await callHost({ kind: 'connector', id, close: true });
    }
  },
  async *readFile(uri, range) {
    const id = nextFile++;
    let done = false;
    try {
      while (true) {
        const chunk = await callHost({ kind: 'file', id, uri, close: false, ...(range && { range }) });
        if (chunk === undefined) { done = true; return; }
        yield chunk;
      }
    } finally {
      if (!done) await callHost({ kind: 'file', id, uri, close: true });
    }
  },
  store: ShuffleBlockStore.attach(options.shuffleDirectory),
  maxRequestBytes: options.maxRequestBytes,
  maxResponseBytes: options.maxResponseBytes,
  async loadBroadcast({ contextId, id }) {
    const key = broadcastKey(contextId, id);
    let holder = broadcasts.get(key);
    if (holder === undefined) {
      const bytes = await callHost({ kind: 'broadcast', contextId, id });
      if (bytes === undefined) return undefined;
      holder = { value: (deserialize(bytes) as { readonly value: unknown }).value };
      broadcasts.set(key, holder);
    }
    return holder;
  },
  async readBlock(request) {
    return (await callHost({ kind: 'block', request }))!;
  },
};

async function runTask(body: Uint8Array): Promise<void> {
  const controller = new AbortController();
  let retire = false;
  const crashed = new Promise<RemoteTaskReply>((resolve) => {
    current = {
      controller,
      crash(error) {
        retire = true;
        resolve(failedTaskReply(error));
      },
    };
  });
  const reply = await Promise.race([
    runRemoteTask(body, services, controller.signal).catch(failedTaskReply), crashed,
  ]);
  current = undefined;
  send({ type: 'result', reply, retire: retire || !realm.isUnchanged() });
}

function settleCall(id: number, reply: HostReply): void {
  const pending = calls.get(id);
  calls.delete(id);
  try {
    pending?.resolve(receiveHostReply(reply));
  } catch (error) {
    pending?.reject(error);
  }
}

port.on('message', (message: WorkerMessage) => {
  switch (message.type) {
    case 'task':
      void runTask(message.body);
      break;
    case 'abort':
      current?.controller.abort(new SparkError('TASK_FAILED', message.reason));
      break;
    case 'reply':
      settleCall(message.id, message.reply);
      break;
    case 'forget':
      broadcasts.delete(broadcastKey(message.contextId, message.id));
      break;
  }
});

// An error thrown outside the task's own promise chain, such as in a timer,
// would leave the task waiting forever, so the running task reports it.
process.on('uncaughtException', (error) => {
  if (current === undefined) process.emitWarning(describeTaskFailure(error).message);
  else current.crash(error);
});
// The task's result does not depend on a promise that nobody awaited.
process.on('unhandledRejection', (error) => {
  process.emitWarning(
    `A remote task left a rejected promise unhandled: ${describeTaskFailure(error).message}`,
  );
});
