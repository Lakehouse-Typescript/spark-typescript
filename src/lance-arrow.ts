import { invalidArgument } from './errors.js';

interface ArrowTimestampChunk {
  readonly length: number;
  readonly values: ArrayLike<unknown>;
}

/** Read physical ticks without converting Arrow timestamps to milliseconds. */
export function arrowTimestampTicks(
  chunks: readonly ArrowTimestampChunk[], row: number,
): bigint {
  if (!Number.isSafeInteger(row) || row < 0) throw invalidArgument('Invalid Lance timestamp row');
  for (const chunk of chunks) {
    if (row < chunk.length) {
      const ticks = chunk.values[row];
      if (typeof ticks !== 'bigint') throw invalidArgument('Invalid Lance timestamp ticks');
      return ticks;
    }
    row -= chunk.length;
  }
  throw invalidArgument('Missing Lance timestamp row');
}
