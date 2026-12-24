/// <reference types="node" />
import type { SpillPolicy } from './database.js';
import { createDiskMergeSourceIndex } from './merge-source-index-node.js';

import type { MergeSourceIndex, MergeSourceKey, MergeSourceRow } from '../merge-source.js';
export type { MergeSourceIndex, MergeSourceKey, MergeSourceRow } from '../merge-source.js';

const memoryThreshold = 4 * 1024 * 1024;

function retainedBytes(value: unknown, seen = new Set<object>()): number {
  if (typeof value === 'string') {
    return 32 + 2 * value.length;
  }
  if (typeof value !== 'object' || value === null) {
    return 16;
  }
  if (seen.has(value)) {
    return 8;
  }
  seen.add(value);
  if (value instanceof Uint8Array) {
    return 48 + value.byteLength;
  }
  if (value instanceof Map) {
    let size = 64;
    const entries: Iterable<readonly [unknown, unknown], void, unknown> =
      value;
    for (const [key, item] of entries) {
      size += 32 + retainedBytes(key, seen) + retainedBytes(item, seen);
    }
    return size;
  }
  if (Array.isArray(value)) {
    const items: readonly unknown[] = value;
    return 32 + items.reduce<number>((sum, item) =>
      sum + 8 + retainedBytes(item, seen), 0);
  }
  const entries: [string, unknown][] = Object.entries(value);
  return entries.reduce(
    (sum, [key, item]) => sum + 32 + 2 * key.length + retainedBytes(item, seen),
    64,
  );
}

function spillEntries(
  createDisk: () => MergeSourceIndex | undefined,
  entries: Map<MergeSourceKey, MergeSourceRow[]>,
): MergeSourceIndex | undefined {
  const disk = createDisk();
  if (!disk) {
    return;
  }
  try {
    for (const [key, matches] of entries) {
      for (const match of matches) {
        disk.add(key, match);
      }
    }
  } catch (error) {
    disk.close();
    throw error;
  }
  return disk;
}

export async function createMergeSourceIndex<T>(
  policy: Pick<SpillPolicy<T>, 'workingMemory' | 'error'>,
  signal?: AbortSignal,
): Promise<MergeSourceIndex> {
  let createDisk: (() => MergeSourceIndex | undefined) | undefined;
  const budget = policy.workingMemory(signal);
  if (typeof process !== 'undefined' && process.versions?.node &&
      !process.versions.bun &&
      typeof process.getBuiltinModule === 'function') {
    createDisk = () => createDiskMergeSourceIndex(budget, signal, policy.error);
  }
  const reservation = budget?.reserve('MERGE source');
  const threshold = Math.min(
    memoryThreshold, (budget?.availableBytes ?? Infinity) / 3,
  );
  const entries = new Map<MergeSourceKey, MergeSourceRow[]>();
  let bytes = 0;
  let disk: MergeSourceIndex | undefined;
  let closed = false;
  return {
    get size() { return disk?.size ?? entries.size; },
    add(key, entry) {
      signal?.throwIfAborted();
      if (disk) {
        return disk.add(key, entry);
      }
      const size = 96 + retainedBytes(entry.row) + retainedBytes(entry.values);
      if (createDisk && bytes + size > threshold) {
        disk = spillEntries(createDisk, entries);
        if (disk) {
          entries.clear();
          reservation?.release();
          bytes = 0;
          disk.add(key, entry);
          return;
        }
        createDisk = undefined;
      }
      reservation?.adjust(size);
      bytes += size;
      const matches = entries.get(key);
      if (matches) {
        matches.push(entry);
      }
      else {
        entries.set(key, [entry]);
      }
    },
    get(key) {
      signal?.throwIfAborted();
      return disk ? disk.get(key) : entries.get(key);
    },
    *matches(key) {
      signal?.throwIfAborted();
      if (disk) {
        yield* disk.matches?.(key) ?? disk.get(key) ?? [];
      } else {
        yield* entries.get(key) ?? [];
      }
    },
    *rows() {
      if (disk) {
        yield* disk.rows();
      } else {
        for (const matches of entries.values()) {
          signal?.throwIfAborted();
          yield* matches;
        }
      }
    },
    *representatives() {
      if (disk) {
        yield* disk.representatives();
      } else {
        for (const matches of entries.values()) {
          signal?.throwIfAborted();
          if (matches[0]) {
            yield matches[0];
          }
        }
      }
    },
    finishInput() { disk?.finishInput?.(); },
    close() {
      if (closed) {
        return;
      }
      closed = true;
      try { disk?.close(); }
      finally {
        entries.clear();
        reservation?.release();
      }
    },
  };
}
