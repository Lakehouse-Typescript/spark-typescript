import argparse
import hashlib
import json
import math
import re
from datetime import date
from decimal import Decimal, localcontext
from pathlib import Path
from statistics import median
from time import perf_counter

from pyspark.sql import SparkSession


def compare(actual, expected):
    if isinstance(actual, Decimal):
        if isinstance(expected, float):
            # Spark rounds decimal AVG and division to the result column scale.
            with localcontext() as context:
                context.prec = 80
                expected_decimal = Decimal(str(expected))
                difference = abs(actual - expected_decimal)
                half_unit = Decimal(5).scaleb(actual.as_tuple().exponent - 1)
                return difference <= (
                    half_unit + Decimal('1e-12') * max(1, abs(expected_decimal))
                )
        return isinstance(expected, (str, int)) and actual == Decimal(expected)
    if (
        type(actual) is int
        and isinstance(expected, str)
        and re.fullmatch(r'-?\d+', expected)
    ):
        return actual == int(expected)
    if isinstance(actual, float) and isinstance(expected, (int, float)):
        return math.isclose(actual, expected, rel_tol=1e-12, abs_tol=1e-12)
    if isinstance(actual, date):
        return actual.isoformat() == expected
    return actual == expected


def verify(rows, columns, expected):
    if len(rows) != len(expected):
        raise ValueError(f'Expected {len(expected)} rows, got {len(rows)}')
    if expected and columns != list(expected[0]):
        raise ValueError(
            f'Expected columns {list(expected[0])}, got {columns}')
    for row_number, (row, reference) in enumerate(zip(rows, expected), 1):
        for column, value in zip(columns, row):
            if not compare(value, reference[column]):
                raise ValueError(
                    f'Row {row_number}, {column}, '
                    f'expected {reference[column]!r}, got {value!r}'
                )


def decode_jvm_value(value):
    if set(value) == {'$decimal'}:
        return Decimal(value['$decimal'])
    return value


def main():
    parser = argparse.ArgumentParser(
        description='Check and time TPC-H in Spark on pinned Iceberg metadata.')
    parser.add_argument('directory', type=Path, nargs='?',
                        default=Path('.benchmark/sf1'))
    parser.add_argument('queries', type=int, nargs='*',
                        choices=range(1, 23), metavar='QUERY')
    parser.add_argument('--warmup', type=int, default=0)
    parser.add_argument('--repeat', type=int, default=1)
    parser.add_argument('--report', type=Path)
    parser.add_argument('--jvm-collect', action='store_true',
                        help='Time SQL and collection in the JVM using SparkCollector')
    args = parser.parse_intermixed_args()
    if args.warmup < 0 or args.repeat < 1:
        parser.error('warmup must be nonnegative and repeat must be positive')
    ids = args.queries or list(range(1, 23))
    if len(ids) != len(set(ids)):
        parser.error('select distinct query IDs')

    fixture = json.loads((args.directory / 'iceberg.json').read_text())
    snapshots = {item['name']: item['metadataLocation']
        for item in fixture['tables']}
    queries = {}
    input_hashes = {}
    for query_id in ids:
        name = f'q{query_id:02d}'
        sql_file = args.directory / f'{name}.sql'
        reference_file = args.directory / f'{name}.json'
        input_hashes[name] = hashlib.sha256(
            sql_file.read_bytes() + b'\0' + reference_file.read_bytes()
        ).hexdigest()
        sql = sql_file.read_text()
        # Spark accepts the comma form of the standard Q22 substring expression.
        sql = re.sub(r'\bsubstring\((\w+) FROM (\d+) FOR (\d+)\)',
                     r'substring(\1, \2, \3)', sql, flags=re.I)
        queries[name] = (sql, json.loads(reference_file.read_text()))

    spark = SparkSession.builder.appName(
        'Iceberg SQL TPC-H comparison').getOrCreate()
    try:
        spark.sparkContext.setLogLevel('ERROR')
        version = spark.version
        settings = {
            'master': spark.sparkContext.master,
            'shufflePartitions': spark.conf.get('spark.sql.shuffle.partitions'),
            'adaptiveExecution': spark.conf.get('spark.sql.adaptive.enabled'),
            'collector': 'jvm' if args.jvm_collect else 'pyspark',
        }
        for name, location in snapshots.items():
            spark.read.format('iceberg').load(
                location).createOrReplaceTempView(name)
        results = {
            name: {'name': name, 'inputHash': input_hashes[name], 'samplesMs': []}
            for name in queries
        }
        for round_index in range(-args.warmup, args.repeat):
            for name, (sql, expected) in queries.items():
                result = results[name]
                if 'error' in result:
                    continue
                label = name.upper()
                if round_index < 0:
                    label += ' warmup'
                elif args.repeat > 1:
                    label += f' run {round_index + 1}'
                try:
                    if args.jvm_collect:
                        collected = json.loads(
                            spark._jvm.tpch.SparkCollector.collect(
                                spark._jsparkSession, sql),
                            object_hook=decode_jvm_value,
                        )
                        rows = collected['rows']
                        elapsed = collected['elapsedMs']
                        columns = collected['columns']
                    else:
                        start = perf_counter()
                        frame = spark.sql(sql)
                        rows = frame.collect()
                        elapsed = 1000 * (perf_counter() - start)
                        columns = frame.columns
                    verify(rows, columns, expected)
                    if round_index >= 0:
                        result['samplesMs'].append(elapsed)
                    print(
                        f'{label} PASS {elapsed / 1000:.2f}s '
                        f'({len(rows)} rows)',
                        flush=True,
                    )
                except Exception as error:
                    result['error'] = str(error)
                    print(f'{label} FAIL {error}', flush=True)
    finally:
        spark.stop()

    passed = 0
    for result in results.values():
        result['medianMs'] = None if 'error' in result else median(
            result['samplesMs'])
        passed += int(result['medianMs'] is not None)
    total = sum(result['medianMs'] for result in results.values()
                ) if passed == len(queries) else None
    print(
        f'SF{fixture["scale"]}: {passed}/{len(queries)} queries passed '
        'against the reference'
    )
    if total is not None:
        print(f'Sum of query medians {total / 1000:.2f}s')
    if args.report:
        fingerprints = {
            name: hashlib.sha256(location.encode()).hexdigest()
            for name, location in snapshots.items()
        }
        args.report.write_text(json.dumps({
            'engine': 'spark', 'version': version,
            'settings': settings, 'scale': fixture['scale'],
            'warmup': args.warmup, 'repeat': args.repeat,
            'snapshots': fingerprints,
            'suiteMedianMs': total, 'queries': list(results.values()),
        }, indent=2) + '\n')
    return 0 if total is not None else 1


if __name__ == '__main__':
    raise SystemExit(main())
