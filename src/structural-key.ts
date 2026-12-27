/**
 * Encodes supported keys by value. Strings and numbers use their values so
 * their representation is independent of the JavaScript engine's storage.
 * Keep helpers inside this function. Approximate counts send its source to workers.
 */
export function structuralKey(value: unknown): string | undefined {
  /** Encodes a short array of strings, numbers and other primitives directly. */
  function encodeTuple(value: unknown): string | undefined {
    if (!Array.isArray(value) || value.length > 16) return undefined;
    const { length } = value;
    // Holes and named properties need the general encoding.
    if (Object.keys(value).length !== length) return undefined;
    let encoded = `a${length}:[`;
    for (let index = 0; index < length; index += 1) {
      const property = Object.getOwnPropertyDescriptor(value, index);
      if (property === undefined || property.get !== undefined || property.set !== undefined) {
        return undefined;
      }
      const item: unknown = property.value;
      if (typeof item === 'string') encoded += `s${item.length}:${item}`;
      else if (typeof item === 'number') encoded += `n${item};`;
      else if (typeof item === 'bigint') encoded += `i${item};`;
      else if (item === null || item === undefined || typeof item === 'boolean') encoded += `${item};`;
      else return undefined;
    }
    return `${encoded}]{}`;
  }

  const ancestors = new Map<object, number>();
  const encode = (item: unknown): string => {
    if (item === null) return 'null;';
    switch (typeof item) {
      case 'undefined': return 'undefined;';
      case 'boolean': return item ? 'true;' : 'false;';
      // Zero has one encoding, matching the equality of scalar keys.
      case 'number': return `n${item};`;
      case 'bigint': return `i${item};`;
      case 'string': return `s${item.length}:${item}`;
      case 'symbol':
      case 'function': throw new TypeError('Unsupported key');
    }
    const ancestor = ancestors.get(item);
    if (ancestor !== undefined) return `r${ancestor};`;
    ancestors.set(item, ancestors.size);
    try {
      if (Array.isArray(item)) {
        const elements = Array.from({ length: item.length }, (_, index) => {
          const descriptor = Object.getOwnPropertyDescriptor(item, index);
          if (descriptor === undefined) return 'hole;';
          if (!('value' in descriptor)) throw new TypeError('Unsupported key');
          return encode(descriptor.value);
        });
        const extra = Object.keys(item).filter((key) =>
          !/^(0|[1-9]\d*)$/u.test(key) || Number(key) >= item.length).sort();
        return `a${item.length}:[${elements.join('')}]${encodeProperties(item, extra)}`;
      }
      const tag = Object.prototype.toString.call(item);
      switch (tag) {
        case '[object Date]': return `d${encode((item as Date).getTime())}`;
        case '[object RegExp]': {
          const expression = item as RegExp;
          return `e${encode(expression.source)}${encode(expression.flags)}`;
        }
        case '[object Map]': {
          const entries = Array.from(item as Map<unknown, unknown>,
            ([key, entry]) => `${encode(key)}${encode(entry)}`);
          return `m${entries.length}:[${entries.join('')}]`;
        }
        case '[object Set]': {
          const entries = Array.from(item as Set<unknown>, encode);
          return `t${entries.length}:[${entries.join('')}]`;
        }
        case '[object ArrayBuffer]':
          return `b${Buffer.from(item as ArrayBuffer).toString('hex')};`;
        case '[object Object]': {
          const prototype = Object.getPrototypeOf(item) as object | null;
          if (prototype !== null && Object.getPrototypeOf(prototype) !== null) {
            throw new TypeError('Unsupported key');
          }
          return `o${encodeProperties(item, Object.keys(item).sort())}`;
        }
        default:
          if (ArrayBuffer.isView(item)) {
            const bytes = Buffer.from(item.buffer, item.byteOffset, item.byteLength);
            const kind = Buffer.isBuffer(item) ? 'Buffer' : tag;
            return `v${encode(kind)}${bytes.toString('hex')};`;
          }
          throw new TypeError('Unsupported key');
      }
    } finally {
      ancestors.delete(item);
    }
  };
  const encodeProperties = (item: object, keys: readonly string[]): string =>
    `{${keys.map((key) => {
      const descriptor = Object.getOwnPropertyDescriptor(item, key);
      if (descriptor === undefined || !('value' in descriptor)) throw new TypeError('Unsupported key');
      return `${encode(key)}${encode(descriptor.value)}`;
    }).join('')}}`;
  try {
    return encodeTuple(value) ?? encode(value);
  } catch {
    // Opaque values retain identity semantics in local keyed operations.
    return undefined;
  }
}

export function hashStructuralKey(key: string): number {
  let hash = 0x811c9dc5;
  for (let index = 0; index < key.length; index += 1) {
    hash = Math.imul(hash ^ key.charCodeAt(index), 0x01000193);
  }
  return hash | 0;
}
