import { invalidArgument } from './errors.js';
import { pushRanked, replaceWorst } from './execution/heap.js';
import { sortInterruptibly } from './execution/ranking.js';
import { compareValues } from './ordering.js';
import { drainRows } from './rows.js';

type Candidate<T> = { value: T; partition: number; position: number };

export function orderedComparator<T>(
  compare: (left: T, right: T) => unknown,
  ascending: boolean,
): (left: T, right: T) => number {
  if (compare === compareValues) return ascending ? compareValues : (a, b) => compareValues(b, a);
  return (left, right) => {
    const result = compare(left, right);
    if (typeof result !== 'number' || !Number.isFinite(result)) {
      throw invalidArgument('Ordered action comparator must return a number that is finite');
    }
    return ascending ? result : -result;
  };
}

/** Break ties by input order, including when partitions finish out of order. */
export function orderedCandidates<T>(limit: number, compare: (left: T, right: T) => number) {
  const heap: Candidate<T>[] = [];
  const rank = (left: Candidate<T>, right: Candidate<T>): number =>
    compare(left.value, right.value) || left.partition - right.partition || left.position - right.position;
  return {
    add(value: T, partition: number, position: number): boolean {
      if (heap.length < limit) {
        pushRanked(heap, { value, partition, position }, rank);
        return true;
      }
      const worst = heap[0]!;
      if ((compare(value, worst.value) || partition - worst.partition || position - worst.position) >= 0) {
        return false;
      }
      // Reuse the displaced entry when the input is already in reverse order.
      worst.value = value;
      worst.partition = partition;
      worst.position = position;
      replaceWorst(heap, worst, rank);
      return true;
    },
    async sorted(signal?: AbortSignal): Promise<T[]> {
      signal?.throwIfAborted();
      if (heap.length > 16_384) await sortInterruptibly(heap, rank, signal);
      else heap.sort(rank);
      signal?.throwIfAborted();
      return heap.map(entry => entry.value);
    },
  };
}

export async function orderedPartition<T>(
  rows: AsyncIterable<T>,
  limit: number,
  compare: (left: T, right: T) => number,
  signal: AbortSignal,
): Promise<T[]> {
  // While every row ranks ahead of its predecessor, the last k rows win.
  // A tie ends this shortcut so the heap can keep the earliest equal rows.
  const tail: T[] = [];
  let next = 0;
  let candidates: ReturnType<typeof orderedCandidates<T>> | undefined;
  let position = 0;
  await drainRows(rows, signal, value => {
    if (!candidates) {
      const previous = next === 0 ? tail.length - 1 : next - 1;
      if (previous < 0 || compare(value, tail[previous]!) < 0) {
        tail[next] = value;
        next = next + 1 === limit ? 0 : next + 1;
        return;
      }
      candidates = orderedCandidates(limit, compare);
      for (let i = 0; i < tail.length; i++) {
        candidates.add(tail[(next + i) % tail.length]!, 0, position++);
      }
      tail.length = 0;
    }
    candidates.add(value, 0, position++);
  });
  if (candidates) return candidates.sorted(signal);
  if (next === 0 || next === tail.length) return tail.reverse();
  return tail.slice(next).concat(tail.slice(0, next)).reverse();
}
