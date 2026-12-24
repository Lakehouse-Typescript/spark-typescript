import type { ColumnarBatch, ColumnVector } from './columnar.js';
import { canonicalScaledInteger } from './scaled-integer.js';

/** Bind standard equality keys to each batch without constructing intermediate rows. */
export function compositeColumnKey<T>(
  slots: readonly number[],
  scales: readonly (number | undefined)[],
  keyPart: (value: T) => string,
) {
  const read = compositeVectorKey(slots, scales, keyPart);
  return ({ vectors }: ColumnarBatch<T>, row: number) => read(vectors, row);
}

export function compositeVectorKey<T>(
  slots: readonly number[],
  scales: readonly (number | undefined)[],
  keyPart: (value: T) => string,
) {
  return (vectors: readonly ColumnVector<T>[], row: number): string | null => {
    let key = '';
    for (let i = 0; i < slots.length; i++) {
      const vector = vectors[slots[i]!];
      if (!vector) throw new RangeError('Missing join key vector');
      const scale = scales[i];
      let part: string;
      if (scale !== undefined && vector.decimalCoefficient) {
        const coefficient = vector.decimalCoefficient(row);
        if (coefficient === null) return null;
        part = 'n' + canonicalScaledInteger(coefficient, scale);
      } else {
        const value = vector.get(row);
        if (value === null) return null;
        part = keyPart(value);
      }
      key += `${part.length}:${part}`;
    }
    return key;
  };
}
