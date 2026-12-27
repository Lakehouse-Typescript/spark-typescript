import assert from 'node:assert/strict';
import { test } from 'node:test';
import { SparkContext, SparkWorkerServer } from 'spark-typescript';

test('SparkContext forwards stop failures on disposal', async () => {
  const resource = Object.create(SparkContext.prototype);
  const failure = new Error('Cleanup failed');
  let calls = 0;
  resource.stop = async () => {
    calls++;
    throw failure;
  };
  await assert.rejects(resource[Symbol.asyncDispose](), error => error === failure);
  assert.equal(calls, 1);
});

test('SparkWorkerServer forwards close failures on disposal', async () => {
  const resource = Object.create(SparkWorkerServer.prototype);
  const failure = new Error('Cleanup failed');
  let calls = 0;
  resource.close = async () => {
    calls++;
    throw failure;
  };
  await assert.rejects(resource[Symbol.asyncDispose](), error => error === failure);
  assert.equal(calls, 1);
});
