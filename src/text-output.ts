import { open } from 'node:fs/promises';
import { drainRows } from './rows.js';

export async function writeTextRows<T>(
  path: string,
  values: AsyncIterable<T>,
  stringify: (value: T) => string,
  signal: AbortSignal,
): Promise<void> {
  const output = await open(path, 'wx');
  try {
    await encodeText(values, stringify, signal, bytes => output.writeFile(bytes, { signal }));
  } finally {
    await output.close();
  }
}

export async function encodeText<T>(
  values: AsyncIterable<T>, stringify: (value: T) => string, signal: AbortSignal,
  write: (bytes: Buffer) => Promise<void>,
): Promise<void> {
  let lines: string[] = [];
  let bufferedBytes = 0;
  const flush = async (): Promise<void> => {
    if (lines.length === 0) return;
    const text = lines.join('');
    lines = [];
    bufferedBytes = 0;
    await write(Buffer.from(text));
  };
  await drainRows(values, signal, (value) => {
    const text = `${stringify(value)}\n`;
    lines.push(text);
    bufferedBytes += Buffer.byteLength(text);
    return bufferedBytes >= 64 * 1024 ? flush() : undefined;
  });
  await flush();
}
