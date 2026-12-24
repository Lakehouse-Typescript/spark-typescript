import { invalidArgument, SparkError } from './errors.js';
import { isLoopbackHost } from './network.js';

export function resolveMaster(
  master: string,
  fallback: number,
): { readonly parallelism: number; readonly maxFailures?: number } {
  if (master === 'remote') return { parallelism: fallback };
  if (master === 'local') return { parallelism: 1 };
  const match = /^local\[\s*(\*|\d+)\s*(?:,\s*(\d+)\s*)?\]$/.exec(master);
  if (match === null) {
    throw new SparkError(
      'UNSUPPORTED_MASTER',
      `Master ${master} is not supported by the local Spark runtime`,
    );
  }
  const parallelism = match[1] === '*' ? Math.max(1, fallback) : Number(match[1]);
  validatePartitionCount(parallelism);
  const maxFailures = match[2] === undefined ? undefined : Number(match[2]);
  if (maxFailures !== undefined &&
    (!Number.isSafeInteger(maxFailures) || maxFailures < 1)) {
    throw invalidArgument('Task failure limit must be a positive safe integer');
  }
  return maxFailures === undefined
    ? { parallelism }
    : { parallelism, maxFailures };
}

export function parseExecutorUrls(value: string | undefined, allowInsecureHttp: boolean): string[] {
  if (value === undefined || value.trim().length === 0) return [];
  const endpoints = value.split(',').map((endpoint) => endpoint.trim());
  if (endpoints.some((endpoint) => endpoint.length === 0)) {
    throw invalidArgument('spark.executor.urls contains an empty endpoint');
  }
  const normalized = endpoints.map((endpoint) => {
    let parsed: URL;
    try {
      parsed = new URL(endpoint);
    } catch {
      throw invalidArgument('Invalid spark.executor.urls endpoint');
    }
    if ((parsed.protocol !== 'http:' && parsed.protocol !== 'https:') ||
      parsed.username.length > 0 || parsed.password.length > 0 ||
      parsed.search.length > 0 || parsed.hash.length > 0) {
      throw invalidArgument(
        'Executor URLs must use HTTP(S) without credentials, query parameters, or fragments',
      );
    }
    if (parsed.protocol === 'http:' && !isLoopbackHost(parsed.hostname) && !allowInsecureHttp) {
      throw invalidArgument('Remote executor URLs require HTTPS outside loopback');
    }
    return parsed.toString().replace(/\/$/u, '');
  });
  if (new Set(normalized).size !== normalized.length) {
    throw invalidArgument('spark.executor.urls must not contain duplicate endpoints');
  }
  return normalized;
}

export function validatePartitionCount(count: number): void {
  if (!Number.isSafeInteger(count) || count < 1) {
    throw invalidArgument('Partition count must be a positive safe integer');
  }
}

export function validateNonNegativePartitionCount(count: number): void {
  if (!Number.isSafeInteger(count) || count < 0) {
    throw invalidArgument('RDD partition count must be a non-negative safe integer');
  }
}


/** Returns the first row of a slice when rows are divided as evenly as possible. */
export function sliceStart(length: bigint, slice: number, slices: number): bigint {
  return length * BigInt(slice) / BigInt(slices);
}
