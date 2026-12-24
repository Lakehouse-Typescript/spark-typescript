import { cooperativeYield, cooperativeYieldDue } from './cooperative.js';

interface FrameOptions<Row> {
  signal?: AbortSignal | undefined;
  prepare?: ((row: Row) => Promise<boolean>) | undefined;
}

interface FrameAccumulator<Row, State, Value> {
  create(): State;
  add(state: State, row: Row): void;
  finish(state: State): Value;
}

/** Order-preserving segment tree. Delay merge failures until a frame uses that node. */
export async function prepareWindowTree<Row, State extends object, Value>(
  rows: readonly Row[],
  spec: FrameAccumulator<Row, State, Value> & {
    merge(left: State, right: State): State;
  },
  options: FrameOptions<Row> & {
    reserveStates?: (slots: number) => void;
    wrapError?: (error: unknown) => Error;
  } = {},
) {
  const { signal, prepare } = options;
  const empty = spec.create();
  let width = 1;
  while (width < rows.length) {
    width *= 2;
  }
  options.reserveStates?.(width * 2);
  const tree: (State | Error | undefined)[] = new Array(width * 2);
  const stateAt = (index: number) => {
    const value = tree[index];
    if (value === undefined) throw new RangeError('Missing aggregate tree state');
    if (value instanceof Error) {
      throw value;
    }
    return value;
  };
  for (let i = 0; i < width; i++) {
    if (cooperativeYieldDue(signal, i + 1)) {
      await cooperativeYield(signal);
    }
    const row = rows[i];
    const state = i < rows.length ? spec.create() : empty;
    if (i < rows.length && (!prepare || await prepare(row!))) {
      signal?.throwIfAborted();
      spec.add(state, row!);
    }
    tree[width + i] = state;
  }
  for (let i = width - 1; i > 0; i--) {
    if (cooperativeYieldDue(signal, width - i)) {
      await cooperativeYield(signal);
    }
    try {
      tree[i] = spec.merge(stateAt(2 * i), stateAt(2 * i + 1));
    } catch (error) {
      tree[i] = error instanceof Error
        ? error
        : options.wrapError?.(error) ?? new Error(String(error));
    }
  }
  let previousStart = -1,
    previousEnd = -1;
  let value: Value;
  return (start: number, end: number): Value => {
    signal?.throwIfAborted();
    if (previousStart === start && previousEnd === end) {
      return value;
    }
    let left = empty;
    let right = empty;
    for (
      let leftNodeIndex = start + width,
        rightNodeIndex = end + width;
      leftNodeIndex < rightNodeIndex;
      leftNodeIndex = Math.floor(leftNodeIndex / 2),
        rightNodeIndex = Math.floor(rightNodeIndex / 2)
    ) {
      if (leftNodeIndex % 2) {
        left = spec.merge(left, stateAt(leftNodeIndex++));
      }
      if (rightNodeIndex % 2) {
        right = spec.merge(stateAt(--rightNodeIndex), right);
      }
    }
    value = spec.finish(spec.merge(left, right));
    previousStart = start;
    previousEnd = end;
    return value;
  };
}

// Each row contributes at most one, so even a maximum-length array fits uint32.
export async function prepareWindowCounts<Row, State>(
  rows: readonly Row[],
  spec: FrameAccumulator<Row, State, bigint>,
  options: FrameOptions<Row> & { reserveBytes?: (bytes: number) => void } = {},
) {
  const { signal, prepare } = options;
  options.reserveBytes?.(rows.length * Uint32Array.BYTES_PER_ELEMENT);
  const counts = new Uint32Array(rows.length);
  const state = spec.create();
  for (let index = 0; index < rows.length; index++) {
    if (cooperativeYieldDue(signal, index + 1)) await cooperativeYield(signal);
    const row = rows[index]!;
    if (!prepare || await prepare(row)) {
      signal?.throwIfAborted();
      spec.add(state, row);
    }
    counts[index] = Number(spec.finish(state));
  }
  return (start: number, end: number): bigint => {
    signal?.throwIfAborted();
    if (end <= start) return 0n;
    return BigInt(counts[end - 1]! - (start ? counts[start - 1]! : 0));
  };
}

/** Evaluate expanding frames in order, keeping just the running state. */
export function prepareWindowPrefix<Row, State, Value>(
  rows: readonly Row[],
  spec: FrameAccumulator<Row, State, Value>,
  { signal, prepare }: FrameOptions<Row> = {},
) {
  const state = spec.create();
  let cursor = 0;
  let value = spec.finish(state);
  return async (_start: number, end: number) => {
    signal?.throwIfAborted();
    while (cursor < end) {
      if (cooperativeYieldDue(signal, cursor + 1)) await cooperativeYield(signal);
      const row = rows[cursor]!;
      if (!prepare || await prepare(row)) {
        signal?.throwIfAborted();
        spec.add(state, row);
      }
      cursor++;
      value = spec.finish(state);
    }
    return value;
  };
}
