import assert from 'node:assert/strict';
import { mkdir } from 'node:fs/promises';
import { join, resolve } from 'node:path';
import { SparkSession } from 'spark-typescript/sql';

if (!process.argv[2]) throw new Error('Supply an output directory for the fixture tables');
const directory = resolve(process.argv[2]);
await mkdir(directory, {recursive: true});
const spark = new SparkSession();
try {
  const frame = spark.range(10_001).select('id', "case id % 2 when 0 then '東京' else 'Hà Nội' end as city");
  for (const format of ['delta', 'iceberg', 'hudi', 'parquet']) {
    if (process.argv.includes('--read-back')) {
      const table = format === 'iceberg' ? join('reference', format) : format;
      const actual = spark.read.format(format).load(join(directory, 'jvm', table)).select('id', 'city');
      const seen = new Uint8Array(10_001);
      for await (const [id, city] of actual.toLocalIterator()) {
        assert.equal(typeof id, 'bigint');
        assert.equal(seen[Number(id)], 0);
        seen[Number(id)] = 1;
        assert.equal(city, id % 2n === 0n ? '東京' : 'Hà Nội');
      }
      assert.ok(seen.every(value => value === 1), format + ' has missing rows');
      console.log(format, seen.length);
      continue;
    }
    const writer = frame.write.format(format);
    if (format === 'hudi') writer.option('recordKey', 'id');
    await writer.save(join(directory, format));
  }
  console.log(directory);
} finally {
  await spark.stop();
}
