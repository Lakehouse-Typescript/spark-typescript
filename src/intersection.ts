import { keyStructure } from './key-map.js';
import { drainRows, filterRows, rowsOf, type RowIterator } from './rows.js';

/** Both inputs are distinct and hash-partitioned alike. Keep the left key and its order. */
export async function intersectDistinctRows<T>(
  left: AsyncIterable<T>,
  right: AsyncIterable<T>,
  signal: AbortSignal,
): Promise<RowIterator<T>> {
  // Only the encoding is needed for object keys. Keep it separate from string keys.
  const identities = new Set<T>();
  const structures = new Set<string>();
  await drainRows(right, signal, key => {
    const structure = keyStructure(key);
    if (structure === undefined) identities.add(key);
    else structures.add(structure);
  });
  return filterRows(rowsOf(left), key => {
    const structure = keyStructure(key);
    return structure === undefined ? identities.has(key) : structures.has(structure);
  }, signal);
}
