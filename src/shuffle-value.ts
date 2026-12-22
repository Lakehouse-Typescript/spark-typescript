import { SparkError } from './errors.js';

function unsupportedShuffleValue(): never {
  throw new SparkError('UNSUPPORTED_OPERATION',
    'Shuffle values must use plain objects or supported built-ins. Convert custom classes, functions and accessors to plain values first.');
}

/** Copies mutable shuffle values before a consumer can change them. */
export function copyShuffleValue<T>(value: T): T {
  return copyValue(value, false);
}

/** Copies local accumulator state, retaining ordinary class prototypes. */
export function copyLocalAccumulator<T>(value: T): T {
  return copyValue(value, true);
}

function copyValue<T>(value: T, preserveClassPrototypes: boolean): T {
  if (typeof value === 'function') return unsupportedShuffleValue();
  if (value === null || typeof value !== 'object') return value;
  const seen = new Map<object, object>();
  const copy = (item: unknown): unknown => {
    if (typeof item === 'function') return unsupportedShuffleValue();
    if (item === null || typeof item !== 'object') return item;
    const existing = seen.get(item);
    if (existing !== undefined) return existing;

    const tag = Object.prototype.toString.call(item);
    const prototype = Object.getPrototypeOf(item) as object | null;
    let result: object;
    if (Array.isArray(item)) {
      if (prototype !== Array.prototype) return unsupportedShuffleValue();
      result = new Array<unknown>(item.length);
    } else if (tag === '[object Map]') {
      if (prototype !== Map.prototype) return unsupportedShuffleValue();
      const map = new Map<unknown, unknown>();
      seen.set(item, map);
      for (const [key, entry] of item as Map<unknown, unknown>) map.set(copy(key), copy(entry));
      result = map;
    } else if (tag === '[object Set]') {
      if (prototype !== Set.prototype) return unsupportedShuffleValue();
      const set = new Set<unknown>();
      seen.set(item, set);
      for (const entry of item as Set<unknown>) set.add(copy(entry));
      result = set;
    } else if (tag === '[object Date]') {
      if (prototype !== Date.prototype) return unsupportedShuffleValue();
      result = new Date((item as Date).getTime());
    } else if (tag === '[object RegExp]') {
      if (prototype !== RegExp.prototype) return unsupportedShuffleValue();
      const expression = item as RegExp;
      result = new RegExp(expression.source, expression.flags);
    } else if (Buffer.isBuffer(item)) {
      if (prototype !== Buffer.prototype) return unsupportedShuffleValue();
      result = Buffer.from(item);
      seen.set(item, result);
      return result;
    } else if (ArrayBuffer.isView(item) || tag === '[object ArrayBuffer]') {
      if (ArrayBuffer.isView(item) && Object.prototype.toString.call(item.buffer) === '[object SharedArrayBuffer]') {
        return unsupportedShuffleValue();
      }
      result = structuredClone(item);
      if (Object.getPrototypeOf(result) !== prototype) return unsupportedShuffleValue();
      seen.set(item, result);
      return result;
    } else if (tag === '[object Object]') {
      if (!preserveClassPrototypes && prototype !== Object.prototype && prototype !== null) {
        return unsupportedShuffleValue();
      }
      result = Object.create(prototype) as object;
    } else {
      return unsupportedShuffleValue();
    }
    seen.set(item, result);
    for (const key of Reflect.ownKeys(item)) {
      if (Array.isArray(item) && key === 'length') continue;
      const descriptor = Object.getOwnPropertyDescriptor(item, key)!;
      if (!('value' in descriptor)) return unsupportedShuffleValue();
      descriptor.value = copy(descriptor.value);
      Object.defineProperty(result, key, preserveClassPrototypes &&
        (tag === '[object Object]' || Array.isArray(item))
        ? { value: descriptor.value, enumerable: descriptor.enumerable ?? false,
            writable: true, configurable: true }
        : descriptor);
    }
    return result;
  };
  return copy(value) as T;
}
