// Run after building with node --expose-gc benchmarks/execution/projection-memory.mjs
import assert from 'node:assert/strict';
import { computedColumnBatches } from 'spark-typescript/execution';

assert.ok(global.gc, 'Use --expose-gc to measure retained heap');
const rows = Number(process.env.ROWS ?? 500_000);
assert.ok(Number.isSafeInteger(rows) && rows > 0 && Number.isSafeInteger(3 * rows * rows));
const read = cursor => cursor.vectors[0].get(cursor.index);
const expressions = [read, c => read(c) + 1, c => read(c) * 2, c => -read(c)];

async function measure(access) {
  let reads = 0;
  async function* input() {
    yield { rowCount: rows, vectors: [{ get(index) { reads++; return index; } }] };
  }
  const stream = computedColumnBatches(input(), expressions, undefined, access);
  const { value: batch } = await stream.next();
  global.gc();
  const before = process.memoryUsage().heapUsed;
  let sum = 0;
  for (let i = 0; i < rows; i++) {
    for (const vector of batch.vectors) sum += vector.get(i);
  }
  global.gc();
  const retainedHeapDeltaBytes = process.memoryUsage().heapUsed - before;
  // Keep the batch live through the second collection.
  assert.equal(batch.vectors[0].get(rows - 1), rows - 1);
  assert.equal(reads, rows);
  assert.equal(sum, 3 * rows * (rows - 1) / 2 + rows);
  await stream.return();
  console.log(JSON.stringify({ access, rows, reads, sum, retainedHeapDeltaBytes }));
}

await measure('random');
await measure('sequential');
