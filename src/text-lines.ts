/**
 * Splits text into lines at "\n", "\r\n" and "\r". Other separators, such as
 * U+2028, are ordinary characters in data files.
 */
export class LineSplitter {
  #rest = '';
  #endedWithReturn = false;

  /** Returns the lines that a chunk of text completes. */
  push(chunk: string): string[] {
    if (chunk.length === 0) return [];
    // "\r\n" may be divided between two chunks.
    const text = this.#endedWithReturn && chunk.startsWith('\n') ? chunk.slice(1) : chunk;
    this.#endedWithReturn = text.endsWith('\r');
    const lines = text.includes('\r') ? text.split(/\r\n|\n|\r/u) : text.split('\n');
    lines[0] = this.#rest + lines[0]!;
    this.#rest = lines.pop()!;
    return lines;
  }

  /** Returns the last line if the text does not end with a separator. */
  finish(): string[] {
    const rest = this.#rest;
    this.#rest = '';
    return rest.length === 0 ? [] : [rest];
  }
}

/** Writes a row as text. Values without a text form of their own are written as JSON. */
export function formatTextRow(value: unknown): string {
  if (typeof value === 'string') return value;
  if (value === null || value === undefined) return 'null';
  if (hasTextForm(value, [])) return String(value);
  try {
    return JSON.stringify(value, (_key, item: unknown) =>
      typeof item === 'bigint' ? item.toString()
        : item instanceof Map || item instanceof Set ? [...item]
          : item) ?? String(value);
  } catch {
    return String(value);
  }
}

/** Tells whether `String(value)` shows the content of a value. */
function hasTextForm(value: unknown, parents: readonly object[]): boolean {
  if (value === null || typeof value !== 'object' || parents.includes(value)) return true;
  if (Array.isArray(value) && value.toString === Array.prototype.toString) {
    const nested = [...parents, value];
    return value.every((item) => hasTextForm(item, nested));
  }
  return typeof value.toString === 'function' && value.toString !== Object.prototype.toString;
}
