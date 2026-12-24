export function isAsyncIterable<Value>(
  value:
    | Iterable<Value, unknown, unknown>
    | AsyncIterable<Value, unknown, unknown>,
): value is AsyncIterable<Value, unknown, unknown> {
  return Symbol.asyncIterator in Object(value);
}
