import assert from 'node:assert/strict';
import { mkdir, mkdtemp, readdir, rm, symlink, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';

import { pipeCommandArguments, pipePartition } from '../dist/pipe.js';

const signal = new AbortController().signal;
const node = (source) => [process.execPath, '-e', source];
async function* items(...values) { yield* values; }
async function collect(values) {
  const result = [];
  for await (const value of values) result.push(value);
  return result;
}

test('pipe validates commands and streams text with configured encoding', async () => {
  assert.deepEqual(pipeCommandArguments('  command\targ  '), ['command', 'arg']);
  for (const command of ['', '  ', [], ['']]) {
    assert.throws(() => pipeCommandArguments(command), { code: 'INVALID_ARGUMENT' });
  }
  const echo = node('process.stdin.pipe(process.stdout)');
  for (const options of [{ bufferSize: 0 }, { encoding: 'base64' }]) {
    await assert.rejects(collect(pipePartition(items(), echo, options, signal)),
      { code: 'INVALID_ARGUMENT' });
  }
  assert.deepEqual(await collect(pipePartition(items(null, 42, 'hello'), echo, {}, signal)),
    ['null', '42', 'hello']);
  assert.deepEqual(await collect(pipePartition(items('héllo', 'world'), echo,
    { encoding: 'utf16le', bufferSize: 1 }, signal)), ['héllo', 'world']);
});

test('pipe handles backpressure and reports writer failures', async () => {
  const countBytes = node('let n=0;process.stdin.on("data",b=>n+=b.length);process.stdin.on("end",()=>console.log(n))');
  const input = 'x'.repeat(512 * 1024);
  assert.deepEqual(await collect(pipePartition(items(input), countBytes, { bufferSize: 1 }, signal)),
    [String(input.length + 1)]);
  const echo = node('process.stdin.pipe(process.stdout)');
  await assert.rejects(collect(pipePartition(items(1), echo, {
    printRDDElement: (_value, write) => write(1),
  }, signal)), /require string/);
  await assert.rejects(collect(pipePartition(items(), echo, {
    printPipeContext() { throw new Error('context failed'); },
  }, signal)), /context failed/);
  async function* failing() { yield 'first'; throw new Error('input failed'); }
  await assert.rejects(collect(pipePartition(failing(), echo, {}, signal)), /input failed/);
  await assert.rejects(collect(pipePartition(items(), [join(tmpdir(), 'missing-spark-command')], {}, signal)));
});

test('pipe cancels blocked input when a command exits early', async () => {
  const controller = new AbortController();
  controller.abort(new Error('cancelled'));
  await assert.rejects(collect(pipePartition(items(), node(''), {}, controller.signal)), /cancelled/);
  let closed = false;
  const blocked = {
    [Symbol.asyncIterator]() { return this; },
    next() { return new Promise(() => {}); },
    async return() { closed = true; return { done: true }; },
  };
  assert.deepEqual(await collect(pipePartition(blocked, node('process.exit(0)'), {}, signal)), []);
  assert.equal(closed, true);
});

test('separate pipe directories link inputs and clean up after failures', {
  skip: process.platform === 'win32',
}, async (t) => {
  const directory = await mkdtemp(join(tmpdir(), 'spark-pipe-test-'));
  const original = process.cwd();
  t.after(async () => { process.chdir(original); await rm(directory, { recursive: true, force: true }); });
  await mkdir(join(directory, 'folder'));
  await mkdir(join(directory, 'tasks'));
  await writeFile(join(directory, 'file'), 'value');
  await symlink(join(directory, 'file'), join(directory, 'file-link'));
  await symlink(join(directory, 'folder'), join(directory, 'folder-link'));
  process.chdir(directory);
  const inspect = node('const fs=require("node:fs");console.log(fs.readdirSync(".").sort().join(","))');
  assert.deepEqual(await collect(pipePartition(items(), inspect, { separateWorkingDir: true }, signal)),
    ['file,file-link,folder,folder-link']);
  await symlink(join(directory, 'missing'), join(directory, 'broken-link'));
  assert.deepEqual(await collect(pipePartition(items(), inspect, { separateWorkingDir: true }, signal)),
    ['broken-link,file,file-link,folder,folder-link']);
  const temporary = join(directory, 'tasks');
  const { TMPDIR } = process.env;
  process.env.TMPDIR = temporary;
  t.after(() => { if (TMPDIR === undefined) delete process.env.TMPDIR; else process.env.TMPDIR = TMPDIR; });
  await assert.rejects(collect(pipePartition(items(), [join(directory, 'missing')],
    { separateWorkingDir: true }, signal)), { code: 'ENOENT' });
  assert.deepEqual(await readdir(temporary), []);
});
