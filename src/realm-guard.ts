interface PropertySnapshot {
  readonly key: PropertyKey;
  readonly value: unknown;
  /** The getter of a property that has one. */
  readonly getter: unknown;
}

interface ObjectSnapshot {
  readonly target: object;
  readonly parent: unknown;
  readonly properties: readonly PropertySnapshot[];
}

// A task can replace these functions, and the check must still work then.
const { getOwnPropertyDescriptor, getPrototypeOf, is } = Object;
const { ownKeys } = Reflect;

/** Returns built-in objects that no global refers to directly. */
function hiddenIntrinsics(): object[] {
  const values: object & { map?(change: (value: unknown) => unknown): object } = [1].values();
  return [
    values, values.map?.((value) => value) ?? values, new Map().entries(), new Set().values(),
    ''[Symbol.iterator](), ''.matchAll(/./gu),
    function* () { yield 1; }, async function* () { yield 1; }, async () => {},
  ].flatMap((sample) => {
    const found: object[] = [];
    // The sample itself is new. The objects that it inherits from are shared.
    let parent = Object.getPrototypeOf(sample) as object | null;
    for (; parent !== null; parent = Object.getPrototypeOf(parent) as object | null) {
      found.push(parent);
      const { value } = Object.getOwnPropertyDescriptor(parent, 'prototype') ?? {};
      if (value !== null && typeof value === 'object') found.push(value as object);
    }
    return found;
  });
}

/**
 * Records the built-in objects of a JavaScript realm. A thread whose built-ins
 * were changed by one task must not run another, which would see the change.
 */
export class RealmGuard {
  readonly #objects: ObjectSnapshot[] = [];
  readonly #recorded = new Set<object>();

  constructor() {
    for (const target of hiddenIntrinsics()) this.#record(target);
    // Reading some globals for the first time makes Node define others.
    const globals = ownValues(globalThis);
    this.#record(globalThis);
    for (const value of globals) {
      this.#recordType(value);
      // Namespaces such as Intl hold further types.
      if (typeof value === 'object') for (const member of ownValues(value)) this.#recordType(member);
    }
  }

  /** Records a class or object, its prototype, and what they inherit from. */
  #recordType(value: object): void {
    const prototype = getOwnPropertyDescriptor(value, 'prototype')?.value as unknown;
    for (const start of [value, prototype]) {
      if (start === null || (typeof start !== 'object' && typeof start !== 'function')) continue;
      let target = start as object | null;
      while (target !== null && !this.#recorded.has(target)) {
        this.#record(target);
        target = getPrototypeOf(target) as object | null;
      }
    }
  }

  #record(target: object): void {
    if (this.#recorded.has(target)) return;
    this.#recorded.add(target);
    this.#objects.push({
      target,
      parent: getPrototypeOf(target),
      properties: ownKeys(target).map((key) => {
        const { value, get } = getOwnPropertyDescriptor(target, key)!;
        // Node replaces some global accessors when they are first read.
        return { key, value, getter: target === globalThis ? undefined : get };
      }),
    });
  }

  /** Uses no iteration, which depends on built-ins that a task can change. */
  isUnchanged(): boolean {
    const objects = this.#objects;
    for (let index = 0; index < objects.length; index += 1) {
      const { target, parent, properties } = objects[index]!;
      if (getPrototypeOf(target) !== parent ||
        ownKeys(target).length !== properties.length) return false;
      for (let position = 0; position < properties.length; position += 1) {
        const { key, value, getter } = properties[position]!;
        if (getter !== undefined) {
          if (getOwnPropertyDescriptor(target, key)?.get !== getter) return false;
        } else if (value !== undefined &&
          !is((target as Record<PropertyKey, unknown>)[key], value)) return false;
      }
    }
    return true;
  }
}

function ownValues(target: object): object[] {
  return Object.values(Object.getOwnPropertyDescriptors(target)).flatMap(({ value }) =>
    value !== null && (typeof value === 'object' || typeof value === 'function')
      ? [value as object] : []);
}
