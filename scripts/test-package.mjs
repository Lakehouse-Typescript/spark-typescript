import { execFile as execFileCallback } from 'node:child_process';
import { mkdir, mkdtemp, rm, symlink, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join, resolve } from 'node:path';
import { fileURLToPath } from 'node:url';
import { promisify } from 'node:util';

const execFile = promisify(execFileCallback);
const repositoryRoot = resolve(fileURLToPath(new URL('..', import.meta.url)));
const temporaryRoot = await mkdtemp(join(tmpdir(), 'spark-typescript-package-'));

try {
  const pack = await execFile(
    'npm',
    ['pack', '--json', '--ignore-scripts', '--pack-destination', temporaryRoot],
    { cwd: repositoryRoot, encoding: 'utf8' },
  );
  const [packageInfo] = JSON.parse(pack.stdout);
  if (!packageInfo?.filename) throw new Error('npm pack did not create a tarball');

  const consumer = join(temporaryRoot, 'consumer');
  await mkdir(consumer);
  const tarball = join(temporaryRoot, packageInfo.filename);
  await execFile(
    'npm',
    [
      'install',
      '--no-audit',
      '--no-fund',
      '--prefix',
      consumer,
      tarball,
    ],
    { cwd: consumer, encoding: 'utf8' },
  );
  const workerTypes = join(consumer, 'worker.mts');
  await writeFile(workerTypes, `
import { SparkWorkerServer } from 'spark-typescript';
void SparkWorkerServer.start({ authToken: 'example', kafkaClients: {}, deltaTables: { orders: "/orders" }, lanceDatasets: { items: "/items" } });
`);
  await execFile(process.execPath, [
    join(repositoryRoot, 'node_modules/typescript/bin/tsc'),
    '--noEmit', '--strict', '--module', 'nodenext', '--target', 'es2022',
    '--types', 'node', '--typeRoots', join(repositoryRoot, 'node_modules/@types'), workerTypes,
  ], { cwd: consumer });
  // Exercise the embedded engine before making the optional SQL peer available.
  const embedded = join(consumer, 'embedded.mjs');
  await writeFile(embedded, `
import assert from 'node:assert/strict';
import { registerHooks } from 'node:module';

registerHooks({
  resolve(specifier, context, nextResolve) {
    const result = nextResolve(specifier, context);
    assert.ok(result.url.includes('/spark-typescript/dist/execution/'), result.url);
    return result;
  },
});
const { bigintRange } = await import('spark-typescript/columnar');
const { filterColumnBatches, projectColumns } = await import('spark-typescript/execution');
const input = bigintRange(1n, 5n).batches();
const [batch] = await Array.fromAsync(filterColumnBatches(input, row => row.index % 2 === 1));
assert.equal(batch.rowCount, 2);
assert.equal(projectColumns(batch, [0]).vectors[0].get(1), 4n);
`);
  await execFile(process.execPath, [embedded], { cwd: consumer, encoding: 'utf8' });
  const rddSmoke = join(consumer, 'rdd-provider.mjs');
  await writeFile(rddSmoke, `
import assert from 'node:assert/strict';
import { SparkConf, SparkContext } from 'spark-typescript';
import { rddTableProvider } from 'spark-typescript/execution/rdd';

const context = new SparkContext(new SparkConf().setMaster('local[2]'));
try {
  const rows = context.parallelize([[1], [2], [3]], 2);
  const provider = rddTableProvider(rows, [{ name: 'id', type: 'integer' }]);
  assert.equal(await provider.countRows({}), 3n);
} finally {
  await context.stop();
}
`);
  await execFile(process.execPath, [rddSmoke], { cwd: consumer, encoding: 'utf8' });
  await symlink(
    join(repositoryRoot, 'node_modules', 'spark-sql'),
    join(consumer, 'node_modules', 'spark-sql'),
    process.platform === 'win32' ? 'junction' : 'dir',
  );

  const smoke = join(consumer, 'smoke.mjs');
  await writeFile(smoke, `
import assert from 'node:assert/strict';
import { none, some, SparkContext } from 'spark-typescript';
import { SparkWorkerServer } from 'spark-typescript/worker';
import { SparkSession } from 'spark-typescript/sql';
import { SparkSession as ConnectSparkSession } from 'spark-typescript/connect';
import { connectSparkThrift } from 'spark-typescript/thrift';

const context = new SparkContext();
assert.deepEqual(some(undefined), { _tag: 'Some', value: undefined });
assert.deepEqual(none, { _tag: 'None' });
const accumulator = context.longAccumulator('package-smoke');
const lookup = context.broadcast(new Map([['factor', 2]]));
assert.deepEqual(
  await context.parallelize([1, 2, 3], 2).map((value) => {
    accumulator.add(1n);
    return value * lookup.value.get('factor');
  }).collect(),
  [2, 4, 6],
);
assert.deepEqual(
  await context.parallelize([1, 2, 3], 2).mapInWorkers((value) => value * 2).collect(),
  [2, 4, 6],
);
assert.equal(accumulator.value(), 3n);
await context.stop();
assert.equal(lookup.isDestroyed, true);

const remoteSession = ConnectSparkSession.builder()
  .config('spark.connect.url', 'sc://localhost:15002')
  .getOrCreate();
await remoteSession.stop();
assert.equal(typeof connectSparkThrift, 'function');
assert.equal(typeof SparkWorkerServer.start, 'function');

const session = SparkSession.builder().master('local[1]').getOrCreate();
assert.deepEqual(await session.sql('SELECT 1 AS value').collect(), [[1]]);
await session.stop();
`, 'utf8');
  await execFile('node', [smoke], { cwd: consumer, encoding: 'utf8' });
} finally {
  await rm(temporaryRoot, { recursive: true, force: true });
}
