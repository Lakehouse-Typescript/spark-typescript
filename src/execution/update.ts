/** Restrict reuse to expressions with no row references or function calls. */
export function isConstantAssignment(
  expression: { readonly type: string },
): boolean {
  switch (expression.type) {
    case 'null':
    case 'boolean':
    case 'integer':
    case 'numeric':
    case 'double':
    case 'string':
    case 'parameter':
      return true;
    default:
      return false;
  }
}

/** Native writers may mutate patches. Only scalar fields can be shared across rows. */
export function constantUpdate<Patch extends Record<string, unknown>>(
  evaluate: () => Patch,
): () => Patch {
  let cached: Patch | undefined;
  return () => {
    if (cached) return { ...cached };
    const patch = evaluate();
    if (Object.values(patch).every(value =>
      value === null || (typeof value !== 'object' && typeof value !== 'function')
    )) {
      cached = patch;
      return { ...patch };
    }
    return patch;
  };
}
