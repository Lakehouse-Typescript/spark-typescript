import assert from 'node:assert/strict';
import childProcess from 'node:child_process';
import { EventEmitter } from 'node:events';
import fs from 'node:fs/promises';
import { syncBuiltinESMExports } from 'node:module';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { PassThrough, Writable } from 'node:stream';
import test from 'node:test';

import { pipePartition } from '../dist/pipe.js';

async function* items(...values) { yield* values; }
async function collect(values) { for await (const _value of values) {} }
const signal = new AbortController().signal;

test('pipe cleans up when process startup or its streams fail', async (t) => {
  const directory = await fs.mkdtemp(join(tmpdir(), 'spark-pipe-failure-'));
  const cwd = process.cwd();
  const spawn = childProcess.spawn;
  const remove = fs.rm;
  let workingDirectory;
  t.after(async () => {
    childProcess.spawn = spawn; fs.rm = remove; syncBuiltinESMExports();
    process.chdir(cwd);
    if (workingDirectory) await remove(workingDirectory, { recursive: true, force: true });
    await remove(directory, { recursive: true, force: true });
  });
  process.chdir(directory);
  const startError = new Error('start failed');
  const cleanupError = new Error('cleanup failed');
  childProcess.spawn = (_command, _args, options) => { workingDirectory = options.cwd; throw startError; };
  fs.rm = async (path, ...args) => { if (path === workingDirectory) throw cleanupError; return remove(path, ...args); };
  syncBuiltinESMExports();
  await assert.rejects(collect(pipePartition(items(), ['command'], { separateWorkingDir: true }, signal)),
    (error) => error instanceof AggregateError && error.errors[0] === startError && error.errors[1] === cleanupError);
  fs.rm = remove;
  childProcess.spawn = () => {
    const child = new EventEmitter();
    child.stdin = null; child.stdout = null; child.stderr = null;
    child.kill = (sig) => { queueMicrotask(() => child.emit('close', null, sig)); return true; };
    return child;
  };
  syncBuiltinESMExports();
  await assert.rejects(collect(pipePartition(items(), ['command'], { separateWorkingDir: true }, signal)),
    /streams are unavailable/);
});

test('pipe releases blocked writes on stream errors and cancellation', async (t) => {
  const spawn = childProcess.spawn;
  t.after(() => { childProcess.spawn = spawn; syncBuiltinESMExports(); });
  let onWrite;
  let destroyed = false;
  childProcess.spawn = () => {
    const child = new EventEmitter();
    child.exitCode = null; child.signalCode = null;
    child.stdin = new Writable({ highWaterMark: 1, write() { onWrite(this); } });
    child.stdout = new PassThrough(); child.stderr = new PassThrough();
    if (destroyed) child.stdin.destroy();
    child.kill = (sig) => {
      child.signalCode = sig;
      child.stdout.end(); child.stderr.end();
      queueMicrotask(() => child.emit('close', null, sig));
      return true;
    };
    return child;
  };
  syncBuiltinESMExports();
  const error = new Error('write failed');
  onWrite = (stream) => queueMicrotask(() => stream.emit('error', error));
  await assert.rejects(collect(pipePartition(items('input'), ['command'], { bufferSize: 1 }, signal)),
    (value) => value === error);
  const controller = new AbortController();
  onWrite = () => setImmediate(() => controller.abort(new Error('cancelled write')));
  await assert.rejects(collect(pipePartition(items('input'), ['command'], { bufferSize: 1 }, controller.signal)),
    /cancelled write/);
  destroyed = true;
  await assert.rejects(collect(pipePartition(items('input'), ['command'], { bufferSize: 1 }, signal)),
    /closed its input stream/);
});
