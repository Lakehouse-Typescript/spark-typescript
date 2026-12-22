import { deserialize, serialize } from 'node:v8';
import { parentPort } from 'node:worker_threads';
import { INTERNAL_FACTORY_TOKEN } from './internal.js';
import { isPromiseLike, TaskContext } from './execution.js';
import { createRemoteFunction } from './remote.js';
import { copyShuffleValue } from './shuffle-value.js';
import type { LocalThreadRequest, LocalThreadResponse } from './local-threads.js';

const port = parentPort;
if (port === null) throw new Error('Local worker requires a parent port');

port.on('message', async (message: Uint8Array) => {
  let response: LocalThreadResponse;
  try {
    const request = deserialize(Buffer.from(message)) as LocalThreadRequest;
    const task = TaskContext._create(INTERNAL_FACTORY_TOKEN, {
      ...request.task,
      signal: new AbortController().signal,
    });
    const values = await TaskContext.run(task, async () => {
      const mapper = createRemoteFunction(request.mapper);
      const result: unknown[] = [];
      for (const value of request.values) {
        const pending = mapper(value);
        result.push(isPromiseLike(pending) ? await pending : pending);
      }
      return copyShuffleValue(result);
    });
    response = { ok: true, values };
  } catch (error) {
    response = {
      ok: false,
      message: error instanceof Error ? error.message : String(error),
      ...(error !== null && typeof error === 'object' && 'code' in error ? { code: error.code } : {}),
    };
  }
  port.postMessage(serialize(response));
});
