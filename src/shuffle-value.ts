import { SparkError } from './errors.js';
import { none } from './option.js';
import { generatedRows, type RowIterator } from './rows.js';

function unsupportedShuffleValue(): never {
  throw new SparkError('UNSUPPORTED_OPERATION',
    'Shuffle values must use plain objects or supported built-ins. Convert custom classes, functions and accessors to plain values first.');
}

/** Copies mutable shuffle values before a consumer can change them. */
export function copyShuffleValue<T>(value: T): T {
  return copyValue(value, false, unsupportedShuffleValue);
}

/** Yields independent copies of rows held by a shuffle. */
export function copiedRows<T>(values: readonly T[], signal: AbortSignal): RowIterator<T> {
  return generatedRows(values.length, signal, (index) => copyShuffleValue(values[index]!));
}

/** Copies local accumulator state, retaining ordinary class prototypes. */
export function copyLocalAccumulator<T>(value: T): T {
  return copyValue(value, true, unsupportedShuffleValue);
}

/**
 * Copies a row held by a cache before an action hands it to its caller. Rows
 * with class instances cannot be copied and are passed on.
 */
export function copyCachedRow<T>(value: T): T {
  if (value === null || typeof value !== 'object') return value;
  try {
    return copyValue(value, false, rejectCopy);
  } catch (error) {
    if (error !== uncopyable) throw error;
    return value;
  }
}

/** Thrown for each row that cannot be copied, so it does not record a stack. */
const uncopyable = Symbol('uncopyable');

function rejectCopy(): never {
  throw uncopyable;
}

type ViewConstructor = new (buffer: ArrayBuffer) => ArrayBufferView;

const viewConstructors = new Map<unknown, ViewConstructor>([
  Int8Array, Uint8Array, Uint8ClampedArray, Int16Array, Uint16Array, Int32Array, Uint32Array,
  Float32Array, Float64Array, BigInt64Array, BigUint64Array, DataView,
  ...('Float16Array' in globalThis
    ? [(globalThis as unknown as { Float16Array: ViewConstructor }).Float16Array] : []),
].map((type) => [type.prototype, type as ViewConstructor]));

/** Copies the visible part of a view, which can be a small part of its buffer. */
function copyView(view: ArrayBufferView): ArrayBufferView | undefined {
  const type = viewConstructors.get(Object.getPrototypeOf(view));
  return type && new type(
    (view.buffer as ArrayBuffer).slice(view.byteOffset, view.byteOffset + view.byteLength),
  );
}

const serializablePrototypes = new Set<unknown>([
  Object, Array, Map, Set, Date, RegExp, ArrayBuffer, Boolean, Number, String, BigInt,
  Error, EvalError, RangeError, ReferenceError, SyntaxError, TypeError, URIError,
].map((type) => type.prototype as unknown)).add(null);

/** Rejects values that would lose their class when they are written to a file. */
export function requirePlainValue(root: unknown): void {
  if (root === null || typeof root !== 'object') return;
  const seen = new Set<object>();
  const pending: object[] = [root];
  while (pending.length > 0) {
    const value = pending.pop()!;
    if (ArrayBuffer.isView(value) || seen.has(value)) continue;
    const prototype: unknown = Object.getPrototypeOf(value);
    if (!serializablePrototypes.has(prototype)) {
      throw new SparkError('UNSUPPORTED_OPERATION',
        'Rows written to disk must use plain objects or supported built-ins. Convert custom classes to plain values first.');
    }
    const known = pending.length;
    if (prototype === Array.prototype) {
      for (const item of value as unknown[]) {
        if (item !== null && typeof item === 'object') pending.push(item);
      }
    } else {
      if (prototype === Map.prototype) {
        for (const [key, item] of value as Map<unknown, unknown>) {
          if (key !== null && typeof key === 'object') pending.push(key);
          if (item !== null && typeof item === 'object') pending.push(item);
        }
      } else if (prototype === Set.prototype) {
        for (const item of value as Set<unknown>) {
          if (item !== null && typeof item === 'object') pending.push(item);
        }
      }
      for (const key in value) {
        const item = (value as Record<string, unknown>)[key];
        if (item !== null && typeof item === 'object') pending.push(item);
      }
    }
    // Only values that contain other objects can be part of a cycle.
    if (pending.length > known) seen.add(value);
  }
}

function copyValue<T>(value: T, preserveClassPrototypes: boolean, reject: () => never): T {
  if (typeof value === 'function') return reject();
  if (value === null || typeof value !== 'object') return value;
  if (!preserveClassPrototypes) {
    const flat = copyFlatValue(value);
    if (flat !== undefined) return flat as T;
  }
  const seen = new Map<object, object>();
  const copy = (item: unknown): unknown => {
    if (typeof item === 'function') return reject();
    // Callers compare with the shared `none` value.
    if (item === null || typeof item !== 'object' || item === none) return item;
    const existing = seen.get(item);
    if (existing !== undefined) return existing;

    const tag = Object.prototype.toString.call(item);
    const prototype = Object.getPrototypeOf(item) as object | null;
    let result: object;
    if (Array.isArray(item)) {
      if (prototype !== Array.prototype) return reject();
      result = new Array<unknown>(item.length);
    } else if (tag === '[object Map]') {
      if (prototype !== Map.prototype) return reject();
      const map = new Map<unknown, unknown>();
      seen.set(item, map);
      for (const [key, entry] of item as Map<unknown, unknown>) map.set(copy(key), copy(entry));
      result = map;
    } else if (tag === '[object Set]') {
      if (prototype !== Set.prototype) return reject();
      const set = new Set<unknown>();
      seen.set(item, set);
      for (const entry of item as Set<unknown>) set.add(copy(entry));
      result = set;
    } else if (tag === '[object Date]') {
      if (prototype !== Date.prototype) return reject();
      result = new Date((item as Date).getTime());
    } else if (tag === '[object RegExp]') {
      if (prototype !== RegExp.prototype) return reject();
      const expression = item as RegExp;
      result = new RegExp(expression.source, expression.flags);
    } else if (Buffer.isBuffer(item)) {
      if (prototype !== Buffer.prototype) return reject();
      result = Buffer.from(item);
      seen.set(item, result);
      return result;
    } else if (ArrayBuffer.isView(item) || tag === '[object ArrayBuffer]') {
      if (ArrayBuffer.isView(item) && Object.prototype.toString.call(item.buffer) === '[object SharedArrayBuffer]') {
        return reject();
      }
      const copied = ArrayBuffer.isView(item) ? copyView(item) : structuredClone(item);
      if (copied === undefined || Object.getPrototypeOf(copied) !== prototype) return reject();
      seen.set(item, copied);
      return copied;
    } else if (tag === '[object Object]') {
      if (!preserveClassPrototypes && prototype !== Object.prototype && prototype !== null) {
        return reject();
      }
      result = Object.create(prototype) as object;
    } else {
      return reject();
    }
    seen.set(item, result);
    for (const key of Reflect.ownKeys(item)) {
      if (Array.isArray(item) && key === 'length') continue;
      const descriptor = Object.getOwnPropertyDescriptor(item, key)!;
      if (!('value' in descriptor)) return reject();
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

/**
 * Copies an ordinary array or object that holds only primitive values. Most
 * shuffle rows have this form and need no tracking of shared references.
 */
function copyFlatValue(source: object): object | undefined {
  if (!Object.isExtensible(source) || Object.getOwnPropertySymbols(source).length > 0) {
    return undefined;
  }
  const prototype = Object.getPrototypeOf(source) as object | null;
  if (Array.isArray(source)) {
    if (prototype !== Array.prototype) return undefined;
    const { length } = source;
    // Holes and named properties need the general copy.
    if (Object.keys(source).length !== length) return undefined;
    const result: unknown[] = [];
    for (let index = 0; index < length; index += 1) {
      const value = plainPrimitive(Object.getOwnPropertyDescriptor(source, index));
      if (value === notFlat) return undefined;
      result.push(value);
    }
    return result;
  }
  if (prototype !== Object.prototype) return undefined;
  const result: Record<string, unknown> = {};
  for (const key of Object.getOwnPropertyNames(source)) {
    const value = plainPrimitive(Object.getOwnPropertyDescriptor(source, key));
    if (value === notFlat || key === '__proto__') return undefined;
    result[key] = value;
  }
  return result;
}

const notFlat = Symbol('not-flat');

/** Returns the value of an ordinary data property that holds a primitive. */
function plainPrimitive(property: PropertyDescriptor | undefined): unknown {
  if (property === undefined || property.writable !== true ||
    property.enumerable !== true || property.configurable !== true) return notFlat;
  const value: unknown = property.value;
  return value !== null && (typeof value === 'object' || typeof value === 'function')
    ? notFlat
    : value;
}
