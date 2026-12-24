import type { StageWriter } from './file-system.js';
import type { SparkS3Client } from './s3-file-system.js';

type Key = { Bucket: string; Key: string };
type Options = { abortSignal: AbortSignal };
type Upload = Key & { UploadId: string };
type Part = Upload & { PartNumber: number };
type Receipt = { ETag?: string | undefined; ChecksumCRC32?: string | undefined };
type Completed = { PartNumber: number; ETag: string; ChecksumCRC32?: string };

export interface MultipartClient {
  createMultipartUpload(key: Key, options: Options): Promise<{ UploadId?: string | undefined }>;
  uploadPart(input: Part & { Body: Uint8Array }, options: Options): Promise<Receipt>;
  uploadPartCopy?(input: Part & { CopySource: string; CopySourceRange: string }, options: Options):
    Promise<{ CopyPartResult?: Receipt | undefined }>;
  completeMultipartUpload(input: Upload & { MultipartUpload: { Parts: Completed[] }; IfNoneMatch: string },
    options: Options): Promise<unknown>;
  abortMultipartUpload(input: Upload): Promise<unknown>;
}

export function supportsMultipart(client: SparkS3Client): client is SparkS3Client & MultipartClient {
  return !!(client.createMultipartUpload && client.uploadPart &&
    client.completeMultipartUpload && client.abortMultipartUpload);
}

export const partBytes = 8 * 1024 * 1024;

// Keep small uploads cheap and reserve larger requests for long streams.
export function targetPartBytes(completed: number, ceiling: number): number {
  return Math.min(ceiling, partBytes * 2 ** Math.floor(completed / 512));
}

async function begin(client: MultipartClient, key: Key, signal: AbortSignal) {
  const options = { abortSignal: signal };
  const { UploadId } = await client.createMultipartUpload(key, options);
  if (!UploadId) throw new Error('Missing S3 multipart upload ID');
  const upload = { ...key, UploadId };
  const parts: Completed[] = [];
  return {
    async add(send: (part: Part) => Promise<Receipt | undefined>) {
      signal.throwIfAborted();
      const PartNumber = parts.length + 1;
      if (PartNumber > 10000) throw new Error('S3 upload exceeds 10000 parts');
      const result = await send({ ...upload, PartNumber });
      if (!result?.ETag) throw new Error('Missing S3 part ETag');
      parts.push({ PartNumber, ETag: result.ETag,
        ...(result.ChecksumCRC32 && { ChecksumCRC32: result.ChecksumCRC32 }) });
    },
    async complete() {
      signal.throwIfAborted();
      await client.completeMultipartUpload({ ...upload, MultipartUpload: { Parts: parts }, IfNoneMatch: '*' }, options);
    },
    async abort() { await client.abortMultipartUpload(upload); },
  };
}

export function streamingUpload(client: SparkS3Client & MultipartClient, key: Key, signal: AbortSignal, ceiling: number): StageWriter {
  const options = { abortSignal: signal };
  let upload: Awaited<ReturnType<typeof begin>> | undefined;
  let pending: Uint8Array[] = [];
  let size = 0;
  let completed = 0;
  let target = partBytes;
  function take() {
    const body = Buffer.concat(pending, size);
    pending = [];
    size = 0;
    return body;
  }
  async function flush() {
    upload ??= await begin(client, key, signal);
    const Body = take();
    await upload.add(part => client.uploadPart({ ...part, Body }, options));
    target = targetPartBytes(++completed, ceiling);
  }
  return {
    async write(bytes) {
      signal.throwIfAborted();
      for (let offset = 0; offset < bytes.length;) {
        const count = Math.min(bytes.length - offset, target - size);
        pending.push(bytes.subarray(offset, offset + count));
        size += count;
        offset += count;
        if (size === target) await flush();
      }
    },
    async finish() {
      signal.throwIfAborted();
      if (!upload) {
        await client.putObject({ ...key, ContentLength: size, Body: take(), IfNoneMatch: '*' }, options);
      } else {
        if (size) await flush();
        await upload.complete();
        upload = undefined;
      }
    },
    async abort() { pending = []; await upload?.abort(); },
  };
}

export async function copyParts(client: MultipartClient, key: Key, CopySource: string, size: number, signal: AbortSignal) {
  if (!client.uploadPartCopy) throw new Error('Large S3 publication requires UploadPartCopy');
  const upload = await begin(client, key, signal);
  const step = Math.max(partBytes, Math.ceil(size / 10000));
  try {
    for (let start = 0; start < size; start += step) {
      const CopySourceRange = `bytes=${start}-${Math.min(size, start + step) - 1}`;
      await upload.add(async part => (await client.uploadPartCopy!(
        { ...part, CopySource, CopySourceRange }, { abortSignal: signal })).CopyPartResult);
    }
    await upload.complete();
  } catch (error) {
    await upload.abort().catch(reason => process.emitWarning('S3 abort failed: ' + reason));
    throw error;
  }
}
