const zstdMagic = 0xfd2fb528;
const maxHeaderBytes = 18;

/**
 * Splits compressed data after each zstd frame. Node.js stops decompressing at
 * the end of a frame if the same chunk holds more data, and it does not report
 * a file that ends too early.
 */
export async function* splitZstdFrames(
  input: AsyncIterable<Buffer>,
): AsyncGenerator<Buffer, void, unknown> {
  const header = Buffer.alloc(maxHeaderBytes);
  let headerLength = 0;
  let part: 'frame' | 'block' = 'frame';
  let hasChecksum = false;
  // Bytes to pass on before the next header, and what follows them.
  let content = 0;
  let endsFrame = false;

  for await (const chunk of input) {
    let start = 0;
    let position = 0;
    while (position < chunk.length) {
      if (content > 0) {
        const length = Math.min(content, chunk.length - position);
        content -= length;
        position += length;
      } else {
        header[headerLength] = chunk[position]!;
        headerLength += 1;
        position += 1;
        if (part === 'frame') {
          const frame = readFrameHeader(header.subarray(0, headerLength));
          if (frame === undefined) continue;
          content = frame.content;
          endsFrame = frame.skippable;
          hasChecksum = frame.hasChecksum;
          part = frame.skippable ? 'frame' : 'block';
        } else {
          if (headerLength < 3) continue;
          const block = header.readUIntLE(0, 3);
          const isLast = (block & 1) === 1;
          // A run-length block stores its repeated byte once.
          content = ((block >> 1) & 3) === 1 ? 1 : block >>> 3;
          if (isLast && hasChecksum) content += 4;
          endsFrame = isLast;
          if (isLast) part = 'frame';
        }
        headerLength = 0;
      }
      if (content === 0 && endsFrame) {
        yield chunk.subarray(start, position);
        start = position;
        endsFrame = false;
      }
    }
    if (start < chunk.length) yield chunk.subarray(start);
  }
  if (part === 'block' || headerLength > 0 || content > 0) throw zstdError('unexpected end of file');
}

/** Reads a frame header, or returns `undefined` if more bytes are needed. */
function readFrameHeader(bytes: Buffer): {
  readonly content: number;
  readonly skippable: boolean;
  readonly hasChecksum: boolean;
} | undefined {
  if (bytes.length < 5) return undefined;
  const magic = bytes.readUInt32LE(0);
  if (magic >>> 4 === 0x184d2a5) {
    if (bytes.length < 8) return undefined;
    return { content: bytes.readUInt32LE(4), skippable: true, hasChecksum: false };
  }
  if (magic !== zstdMagic) throw zstdError('incorrect header check');
  const descriptor = bytes[4]!;
  const singleSegment = (descriptor & 0x20) !== 0;
  const contentSizeFlag = descriptor >>> 6;
  const length = 5 + (singleSegment ? 0 : 1) + [0, 1, 2, 4][descriptor & 3]! +
    (contentSizeFlag === 0 ? (singleSegment ? 1 : 0) : 1 << contentSizeFlag);
  if (bytes.length < length) return undefined;
  return { content: 0, skippable: false, hasChecksum: (descriptor & 4) !== 0 };
}

function zstdError(message: string): Error {
  return Object.assign(new Error(message), { code: 'ZSTD_error' });
}
