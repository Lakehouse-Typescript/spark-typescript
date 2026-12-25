import type { Vector } from 'arrow-typescript';
import { invalidArgument } from './errors.js';

export function arrowTimestampTicks(vector: Pick<Vector, 'length' | 'get'>, row: number): bigint {
  if (!Number.isSafeInteger(row) || row < 0) throw invalidArgument('Invalid Lance timestamp row');
  if (row >= vector.length) throw invalidArgument('Missing Lance timestamp row');
  const ticks = vector.get(row);
  if (typeof ticks !== 'bigint') throw invalidArgument('Invalid Lance timestamp ticks');
  return ticks;
}
