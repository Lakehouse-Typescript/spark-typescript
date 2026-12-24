import { cooperativeYield, cooperativeYieldDue } from './cooperative.js';

export interface WindowParticipant<Row, Order> {
  readonly output: Row;
  readonly position: number;
  readonly order: Order;
}

export async function collectWindowPartitions<Row, Key, Order>(
  rows: readonly Row[],
  partitionKey: (row: Row) => Key,
  orderKey: (row: Row) => Order,
  signal?: AbortSignal,
  reserveOrder?: (order: Order) => void,
  reservePartition?: (key: Key) => void,
): Promise<Map<Key, WindowParticipant<Row, Order>[]>> {
  const groups = new Map<Key, WindowParticipant<Row, Order>[]>();
  for (const [position, output] of rows.entries()) {
    if (cooperativeYieldDue(signal, position + 1)) await cooperativeYield(signal);
    const key = partitionKey(output);
    const order = orderKey(output);
    reserveOrder?.(order);
    let group = groups.get(key);
    if (!group) {
      reservePartition?.(key);
      group = [];
      groups.set(key, group);
    }
    group.push({ output, position, order });
  }
  return groups;
}

export type WindowReader<Value> = (
  position: number,
  peers: readonly [number, number],
  denseRank: number,
) => Value | Promise<Value>;

/** Walk a sorted partition. Peer ranges are half-open and ranks start at one. */
export async function evaluateWindowPartition<Row, Value>(
  rows: readonly Row[],
  peers: ((first: Row, next: Row) => boolean) | undefined,
  evaluate: WindowReader<Value>,
  write: (row: Row, value: Value) => void,
  signal?: AbortSignal,
): Promise<void> {
  let denseRank = 1;
  for (let start = 0; start < rows.length; denseRank++) {
    let end = start + 1;
    if (peers) {
      const first = rows[start]!;
      while (end < rows.length) {
        if (cooperativeYieldDue(signal, end - start)) await cooperativeYield(signal);
        if (!peers(first, rows[end]!)) break;
        end++;
      }
    }
    const bounds = [start, end] as const;
    for (let index = start; index < end; index++) {
      if (cooperativeYieldDue(signal, index + 1)) await cooperativeYield(signal);
      const pending = evaluate(index, bounds, denseRank);
      const result = pending instanceof Promise ? await pending : pending;
      signal?.throwIfAborted();
      write(rows[index]!, result);
    }
    start = end;
  }
}

const rankings = ['row_number', 'rank', 'dense_rank', 'percent_rank', 'cume_dist'] as const;
export type WindowRanking = typeof rankings[number];
const rankingNames = new Set<string>(rankings);

export function isWindowRanking(name: string): name is WindowRanking {
  return rankingNames.has(name);
}

export function windowRanking(name: WindowRanking, length: number): WindowReader<number> {
  return (position, [first, end], dense) => {
    switch (name) {
      case 'row_number': return position + 1;
      case 'rank': return first + 1;
      case 'dense_rank': return dense;
      case 'percent_rank': return length < 2 ? 0 : first / (length - 1);
      case 'cume_dist': return end / length;
    }
  };
}

export function windowNtile(groups: number, length: number): WindowReader<number> {
  if (!Number.isSafeInteger(groups) || groups < 1) {
    throw new RangeError('NTILE requires a positive integer');
  }
  const size = Math.floor(length / groups);
  const larger = length % groups;
  const boundary = larger * (size + 1);
  return (position) => position < boundary
    ? Math.floor(position / (size + 1)) + 1
    : larger + Math.floor((position - boundary) / size) + 1;
}
