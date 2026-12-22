import assert from 'node:assert/strict';
import { createHash } from 'node:crypto';
import { readFile, writeFile } from 'node:fs/promises';
import { registerHooks } from 'node:module';
import { availableParallelism } from 'node:os';
import { join, resolve } from 'node:path';
import { pathToFileURL } from 'node:url';
import { parseArgs } from 'node:util';

if (process.env.SPARK_SQL_MODULE) {
  const url = pathToFileURL(resolve(process.env.SPARK_SQL_MODULE)).href;
  registerHooks({
    resolve(specifier, context, nextResolve) {
      return specifier === 'spark-sql' ? { url, shortCircuit: true }
        : nextResolve(specifier, context);
    },
  });
}
const { decimal, formatDate, formatDecimal, icebergSource } = await import('spark-sql');
const { SparkSession } = await import('../../dist/sql.js');

const { values, positionals } = parseArgs({
  allowPositionals: true,
  options: {
    warmup: { type: 'string', default: '1' },
    repeat: { type: 'string', default: '3' },
    'working-memory-mib': { type: 'string', default: '2048' },
    report: { type: 'string' },
  },
});
const [directory = '.benchmark/sf1', ...selected] = positionals;
const warmup = Number(values.warmup);
const repeat = Number(values.repeat);
const workingMemoryMiB = values['working-memory-mib'] === 'unlimited'
  ? null : Number(values['working-memory-mib']);
const ids = selected.length
  ? selected.map(Number)
  : Array.from({ length: 22 }, (_, index) => index + 1);
assert(Number.isSafeInteger(warmup) && warmup >= 0, 'Invalid warmup');
assert(Number.isSafeInteger(repeat) && repeat >= 1, 'Invalid repeat');
assert(workingMemoryMiB === null || (Number.isSafeInteger(workingMemoryMiB)
  && workingMemoryMiB > 0 && Number.isSafeInteger(workingMemoryMiB * 1024 ** 2)),
'Invalid working memory');
assert(ids.every((id) => Number.isInteger(id) && id >= 1 && id <= 22)
  && new Set(ids).size === ids.length, 'Select distinct query IDs from 1 to 22');

const target = resolve(directory);
const fixture = JSON.parse(await readFile(join(target, 'iceberg.json'), 'utf8'));
assert(Array.isArray(fixture.tables) && fixture.tables.length === 8
  && fixture.workload === undefined, 'Expected a registered TPC-H fixture');
const modulePath = process.env.ICEBERG_TABLE_MODULE;
const { IcebergTable } = await import(modulePath
  ? pathToFileURL(resolve(modulePath)).href : 'iceberg-typescript/table');
const hash = (value) => createHash('sha256').update(value).digest('hex');
const snapshots = Object.fromEntries(fixture.tables.map(({ name, metadataLocation }) =>
  [name, hash(metadataLocation)]));
const queries = await Promise.all(ids.map(async (id) => {
  const name = `q${String(id).padStart(2, '0')}`;
  const [sql, reference] = await Promise.all([
    readFile(join(target, `${name}.sql`), 'utf8'),
    readFile(join(target, `${name}.json`), 'utf8'),
  ]);
  return { name, sql, expected: JSON.parse(reference),
    inputHash: hash(`${sql}\0${reference}`), samplesMs: [] };
}));

function normalizeDecimal(value) {
  return value.includes('.') ? value.replace(/0+$/, '').replace(/\.$/, '') : value;
}

function compareValue(actual, expected, label) {
  if (typeof actual === 'bigint') {
    assert(typeof expected === 'string' || Number.isSafeInteger(expected), label);
    assert.equal(actual, BigInt(expected), label);
  } else if (actual && typeof actual === 'object' && actual.kind === 'date') {
    assert.equal(formatDate(actual), expected, label);
  } else if (actual && typeof actual === 'object' && actual.kind === 'decimal') {
    if (typeof expected === 'number' && !Number.isInteger(expected)) {
      compareFloat(Number(formatDecimal(actual)), expected, label, 0.5 * 10 ** -actual.scale);
    } else {
      assert(typeof expected === 'string' || Number.isSafeInteger(expected), label);
      assert.equal(normalizeDecimal(formatDecimal(actual)),
        normalizeDecimal(formatDecimal(decimal(String(expected)))), label);
    }
  } else if (typeof actual === 'number' && typeof expected === 'number'
    && !Number.isInteger(expected)) {
    compareFloat(actual, expected, label);
  } else {
    assert.equal(actual, expected, label);
  }
}

function compareFloat(actual, expected, label, rounding = 0) {
  assert(Number.isFinite(actual) && Number.isFinite(expected)
    && Math.abs(actual - expected) <= rounding + 1e-12 * Math.max(1, Math.abs(expected)),
  `${label}: ${actual} differs from ${expected}`);
}

const spark = SparkSession.builder().appName('TPC-H comparison')
  .sqlOptions({ limits: {
    maxWorkingMemoryBytes: workingMemoryMiB === null ? null : workingMemoryMiB * 1024 ** 2,
  } })
  .getOrCreate();
try {
  for (const { name, count, fields, metadataLocation } of fixture.tables) {
    const table = await IcebergTable.fromMetadata(metadataLocation);
    spark.registerTable(name, icebergSource(table, { fields, estimatedRows: count }));
  }
  for (let round = -warmup; round < repeat; round += 1) {
    for (const query of queries) {
      if (query.error !== undefined) continue;
      const { name, sql, expected } = query;
      try {
        const start = performance.now();
        const frame = spark.sql(sql);
        const rows = await frame.collect();
        const elapsed = performance.now() - start;
        assert.equal(rows.length, expected.length, 'Row count');
        if (expected.length && query.columnsChecked !== true) {
          assert.deepEqual(await frame.columns(), Object.keys(expected[0]), 'Column names');
          query.columnsChecked = true;
        }
        for (const [rowIndex, row] of rows.entries()) {
          const reference = expected[rowIndex];
          const columns = Object.keys(reference);
          assert.equal(row.length, columns.length, 'Column count');
          for (const [index, column] of columns.entries()) {
            compareValue(row[index], reference[column], `Row ${rowIndex + 1}, ${column}`);
          }
        }
        if (round >= 0) query.samplesMs.push(elapsed);
        console.log(`${name.toUpperCase()} ${round < 0 ? 'warmup' : `run ${round + 1}`} PASS `
          + `${(elapsed / 1000).toFixed(3)}s (${rows.length} rows)`);
      } catch (error) {
        query.error = error instanceof Error ? error.message : String(error);
        console.error(`${name.toUpperCase()} FAIL ${query.error}`);
      }
    }
  }
} finally {
  await spark.stop();
}
const results = queries.map(({ name, inputHash, samplesMs, error }) => {
  const sorted = [...samplesMs].sort((a, b) => a - b);
  const medianMs = error === undefined && sorted.length === repeat
    ? (sorted[Math.floor((repeat - 1) / 2)] + sorted[Math.floor(repeat / 2)]) / 2 : null;
  return { name, inputHash, samplesMs, medianMs, ...(error !== undefined && { error }) };
});
const passed = results.filter(({ medianMs }) => medianMs !== null).length;
const suiteMedianMs = passed === results.length
  ? results.reduce((sum, { medianMs }) => sum + medianMs, 0) : null;
console.log(`SF${fixture.scale}: ${passed}/${results.length} queries passed`);
if (suiteMedianMs !== null) console.log(`Sum of query medians ${(suiteMedianMs / 1000).toFixed(3)}s`);
if (values.report) {
  await writeFile(values.report, JSON.stringify({
    engine: 'spark-typescript', version: process.version, scale: fixture.scale,
    warmup, repeat, settings: { availableParallelism: availableParallelism(), workingMemoryMiB },
    snapshots, suiteMedianMs, queries: results,
  }, null, 2) + '\n');
}
if (passed !== results.length) process.exitCode = 1;
