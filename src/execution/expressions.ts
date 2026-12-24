/** The frontend supplies its value semantics. The same kernels run on rows and column cursors. */
export interface ExpressionPolicy<V, Type> {
  truth(value: V | null): boolean | null;
  boolean(value: V | null): boolean | null;
  promote(value: V, target: Type): V;
  equal(left: V | null, right: V | null): boolean | null;
  compare(left: V, right: V): number;
  day(value: V): number | undefined;
  decimal(value: V | null): { readonly scale: number; readonly coefficient: bigint } | undefined;
}

type Comparison = '=' | '!=' | '<' | '<=' | '>' | '>=' | 'IS DISTINCT FROM' | 'IS NOT DISTINCT FROM';

export function createExpressionKernels<V extends {}, Type>(policy: ExpressionPolicy<V, Type>) {
  type Value = V | null;
  type Read<Input> = (row: Input) => Value;
  const { equal, compare, truth, boolean, promote, day, decimal } = policy;

  function convert(value: Value, target: Type | undefined): Value {
    return value === null || target === undefined ? value : promote(value, target);
  }

  function logical<Input>(op: 'AND' | 'OR', left: Read<Input>, right: Read<Input>) {
    const decisive = op === 'OR';
    return (row: Input) => {
      const a = boolean(left(row));
      if (a === decisive) return decisive;
      const b = boolean(right(row));
      if (b === decisive) return decisive;
      return a === null ? null : b;
    };
  }

  function membership<Input>(left: Read<Input>, values: readonly Read<Input>[], negate: boolean, target?: Type) {
    return (row: Input) => {
      const needle = convert(left(row), target);
      if (needle === null) return null;
      let unknown = false;
      for (const read of values) {
        const match = equal(needle, convert(read(row), target));
        if (match === true) return !negate;
        if (match === null) unknown = true;
      }
      return unknown ? null : negate;
    };
  }

  function comparison<Input>(
    op: Comparison, left: Read<Input>, right: Read<Input>, target?: Type, dates = false,
  ) {
    const distinct = op === 'IS DISTINCT FROM' || op === 'IS NOT DISTINCT FROM';
    return (row: Input) => {
      // Both operands are evaluated before either is coerced.
      const rawLeft = left(row);
      const rawRight = right(row);
      const a = convert(rawLeft, target);
      const b = convert(rawRight, target);
      if (distinct) {
        const same = a === null || b === null ? a === b : equal(a, b) === true;
        return same !== (op === 'IS DISTINCT FROM');
      }
      if (a === null || b === null) return null;
      const x = dates ? day(a) : undefined;
      const y = dates ? day(b) : undefined;
      if (op === '=' || op === '!=') {
        const same = x !== undefined && y !== undefined ? x === y : equal(a, b);
        return op === '=' ? same : !same;
      }
      const order = x !== undefined && y !== undefined ? x - y : compare(a, b);
      switch (op) {
        case '<': return order < 0;
        case '<=': return order <= 0;
        case '>': return order > 0;
        default: return order >= 0;
      }
    };
  }

  function between<Input>(
    value: Read<Input>, lower: Read<Input>, upper: Read<Input>, negate: boolean,
    lowTarget?: Type, highTarget?: Type,
  ) {
    const order = (a: V, b: V, target?: Type) => target === undefined
      ? compare(a, b) : compare(promote(a, target), promote(b, target));
    return (row: Input) => {
      const item = value(row);
      const low = lower(row);
      const high = upper(row);
      if (item === null) return null;
      if ((low !== null && order(item, low, lowTarget) < 0) ||
          (high !== null && order(item, high, highTarget) > 0)) return negate;
      return low === null || high === null ? null : !negate;
    };
  }

  function choose<Input>(
    base: Read<Input> | undefined,
    choices: readonly { when: Read<Input>; value: Read<Input>; target: Type | undefined }[],
    otherwise: Read<Input>, result: (value: Value) => Value,
  ) {
    return (row: Input) => {
      const key = base?.(row) ?? null;
      for (const { when, value, target } of choices) {
        const test = when(row);
        const matches = base ? equal(convert(key, target), convert(test, target)) : truth(test);
        if (matches === true) return result(value(row));
      }
      return result(otherwise(row));
    };
  }

  function decimalConstant<Input>(read: Read<Input>, compute: (value: Value) => Value) {
    let scale: number | undefined;
    let cache: Map<bigint, Value> | undefined = new Map();
    let hits = 0;
    return (row: Input) => {
      const value = read(row);
      const parts = cache && decimal(value);
      if (!cache || !parts) return compute(value);
      scale ??= parts.scale;
      if (scale !== parts.scale) return compute(value);
      const cached = cache.get(parts.coefficient);
      if (cached !== undefined) {
        hits++;
        return cached;
      }
      const result = compute(value);
      if (cache.size < 64) cache.set(parts.coefficient, result);
      else if (hits < 64) cache = undefined;
      return result;
    };
  }

  return { logical, membership, comparison, between, choose, decimalConstant };
}
