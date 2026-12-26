import { keyStructure } from './key-map.js';
import { drainRows } from './rows.js';

/** Index a single partition for intersection or subtraction. */
export async function collectKeySet<T>(
  keys: AsyncIterable<T>,
  signal: AbortSignal,
): Promise<Pick<ReadonlySet<T>, 'has'>> {
  // Only the encoding is needed for object keys. Keep it separate from string keys.
  const identities = new Set<T>();
  const structures = new Set<string>();
  await drainRows(keys, signal, key => {
    const structure = keyStructure(key);
    if (structure === undefined) identities.add(key);
    else structures.add(structure);
  });
  return {
    has(key) {
      const structure = keyStructure(key);
      return structure === undefined ? identities.has(key) : structures.has(structure);
    },
  };
}
