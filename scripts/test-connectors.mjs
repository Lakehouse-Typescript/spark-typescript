import { execFileSync } from 'node:child_process';
import { copyFile, mkdtemp, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join, resolve } from 'node:path';
import { fileURLToPath } from 'node:url';

const root = fileURLToPath(new URL('..', import.meta.url));
const peers = process.argv.slice(2).map(path => resolve(path));
if (peers.length !== 3) {
  throw new Error('Pass the spark-sql, delta-typescript and lance-typescript tarballs');
}
const consumer = await mkdtemp(join(tmpdir(), 'spark-connectors-'));
try {
  const [spark] = JSON.parse(execFileSync('npm', [
    'pack', '--json', '--ignore-scripts', '--pack-destination', consumer,
  ], {cwd: root, encoding: 'utf8'}));
  await writeFile(join(consumer, 'package.json'), JSON.stringify({private: true, type: 'module'}));
  const options = {cwd: consumer, stdio: 'inherit'};
  execFileSync('npm', [
    'install', '--no-audit', '--no-fund', '--ignore-scripts',
    join(consumer, spark.filename), ...peers, 'apache-arrow@>=21.2.0', 'parquet-typescript@>=0.2.0',
  ], options);
  await writeFile(join(consumer, 'readers.mts'), `
import { SparkWorkerServer } from 'spark-typescript';
import { SparkSession } from 'spark-typescript/sql';
import { DeltaTable } from 'delta-typescript';
import { LanceDataset } from 'lance-typescript';

declare const spark: SparkSession;
declare const delta: DeltaTable;
declare const lance: LanceDataset;
void SparkWorkerServer.start({
  authToken: 'example', deltaTables: { orders: '/orders' }, lanceDatasets: { items: '/items' },
});
spark.read.delta('/orders', {workerTable: 'orders', versionAsOf: 0n}).select('id');
spark.read.lance('/items', {workerDataset: 'items', versionAsOf: 1n}).select('id');
delta.selectFiles(delta.files().map(file => file.path)).scanColumnar();
lance.scanFragmentBatches(0n, [1]);
`);
  execFileSync(process.execPath, [
    join(root, 'node_modules/typescript/bin/tsc'), '--noEmit', '--strict',
    '--module', 'nodenext', '--target', 'es2022', 'readers.mts',
  ], options);
  const tests = [
    'sql-delta', 'sql-lance', 'sql-parquet', 'sql-iceberg', 'remote-iceberg', 'remote-kafka',
  ].map(name => name + '.test.mjs');
  for (const name of tests) await copyFile(join(root, 'test', name), join(consumer, name));
  execFileSync(process.execPath, ['--test', '--test-concurrency=2', ...tests], options);
} finally {
  await rm(consumer, {recursive: true, force: true});
}
