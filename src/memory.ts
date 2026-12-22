import { invalidArgument } from './errors.js';

export function parseMemoryLimitBytes(value: string | undefined): number | undefined {
  if (value === undefined) return undefined;
  const match = /^\s*(\d+(?:\.\d+)?)\s*(b|k|kb|kib|m|mb|mib|g|gb|gib|t|tb|tib)?\s*$/iu.exec(value);
  if (match === null) {
    throw invalidArgument(
      'Configuration spark.memory.limit must be a positive byte count or use B, KiB, MiB, GiB, or TiB units',
    );
  }
  const amount = Number(match[1]);
  const unit = (match[2] ?? 'b').toLowerCase();
  const multiplier = unit === 'b' ? 1
    : unit === 'k' || unit === 'kb' || unit === 'kib' ? 1024
    : unit === 'm' || unit === 'mb' || unit === 'mib' ? 1024 ** 2
    : unit === 'g' || unit === 'gb' || unit === 'gib' ? 1024 ** 3
    : 1024 ** 4;
  const bytes = amount * multiplier;
  if (!Number.isSafeInteger(bytes) || bytes <= 0) {
    throw invalidArgument('Configuration spark.memory.limit must resolve to a positive safe byte count');
  }
  return bytes;
}
