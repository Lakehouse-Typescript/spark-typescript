import { copyParts, partBytes, streamingUpload, supportsMultipart, type MultipartClient } from './s3-multipart.js';
import {
  visibleInputPath, type SparkFileSystem, type SparkOutputFile, type StagedPart, type OutputMarker,
} from './file-system.js';
import type { ReadStream } from 'node:fs';

type ObjectKey = { Bucket: string; Key: string };
type RequestOptions = { abortSignal: AbortSignal };

/** The operations used from the AWS SDK's aggregated S3 client. */
export interface SparkS3Client extends Partial<MultipartClient> {
  listObjectsV2(input: { Bucket: string; Prefix: string; ContinuationToken?: string }, options: RequestOptions):
    Promise<{ Contents?: { Key?: string | undefined }[] | undefined; IsTruncated?: boolean | undefined;
      NextContinuationToken?: string | undefined }>;
  copyObject?(input: ObjectKey & { CopySource: string; IfNoneMatch: string }, options: RequestOptions): Promise<unknown>;
  headObject?(input: ObjectKey, options: RequestOptions): Promise<{ ContentLength?: number | undefined }>;
  getObject(input: ObjectKey & { Range?: string }, options: RequestOptions):
    Promise<{ Body?: unknown; ContentRange?: string | undefined }>;
  putObject(input: ObjectKey & { Body: ReadStream | Uint8Array; ContentLength: number; IfNoneMatch: string },
    options: RequestOptions): Promise<unknown>;
  deleteObject(input: ObjectKey): Promise<unknown>;
}

export function s3FileSystem(
  client: SparkS3Client, bucket: string, options: { maxPartMiB?: number } = {},
): SparkFileSystem {
  const max = options.maxPartMiB ?? 128;
  if (!Number.isInteger(max) || max < 8 || max > 1024) {
    throw new RangeError('maxPartMiB must be an integer from 8 through 1024');
  }
  const ceiling = max * 1024 ** 2;
  const key = (Key: string) => ({ Bucket: bucket, Key });
  async function* keys(prefix: string, signal: AbortSignal) {
    let token: string | undefined;
    do {
      signal.throwIfAborted();
      const page = await client.listObjectsV2({ Bucket: bucket, Prefix: prefix,
        ...(token === undefined ? {} : { ContinuationToken: token }) }, { abortSignal: signal });
      for (const item of page.Contents ?? []) if (item.Key !== undefined) yield item.Key;
      if (!page.IsTruncated) return;
      if (!page.NextContinuationToken || page.NextContinuationToken === token) throw new Error('Invalid S3 listing token');
      token = page.NextContinuationToken;
    } while (token);
  }
  return {
    ...(supportsMultipart(client) && {
      async openStage(path: string, signal: AbortSignal) {
        return streamingUpload(client, key(path.slice(1)), signal, ceiling);
      },
    }),
    ...(client.headObject && {
      async size(path: string, signal: AbortSignal) {
        const result = await client.headObject!(key(path.slice(1)), { abortSignal: signal });
        return result.ContentLength ?? -1;
      },
    }),
    async *readRange(path, start, end, signal) {
      const result = await client.getObject({ ...key(path.slice(1)), Range: `bytes=${start}-${end - 1}` },
        { abortSignal: signal });
      if (!result.ContentRange?.startsWith(`bytes ${start}-${end - 1}/`)) {
        (result.Body as { destroy?(): void } | undefined)?.destroy?.();
        throw new Error('Unexpected S3 byte range');
      }
      yield* result.Body as AsyncIterable<Uint8Array>;
    },
    async list(path, signal, options) {
      const prefix = path.slice(1);
      const directory = prefix ? prefix + '/' : '';
      const files: string[] = [];
      let exists = !prefix;
      for await (const name of keys(prefix, signal)) {
        if (name === prefix) return [path];
        if (!name.startsWith(directory)) continue;
        exists = true;
        const relative = name.slice(directory.length);
        if (relative.split('/').pop() === '_SPARK_WRITING') {
          throw new Error('S3 output publication is incomplete');
        }
        if (!name.endsWith('/') && visibleInputPath(relative, options?.includePartitionDirectories)) {
          files.push('/' + name);
        }
      }
      if (!exists) throw new Error('S3 input does not exist: ' + path);
      return files;
    },
    async *read(path, signal) {
      const { Body } = await client.getObject(key(path.slice(1)), { abortSignal: signal });
      if (!Body || !(Symbol.asyncIterator in Object(Body))) throw new Error('Expected a streaming S3 body');
      yield* Body as AsyncIterable<Uint8Array>;
    },
    async stagePart(path, file, signal) {
      await upload(path.slice(1), file, signal);
    },
    async discardParts(path) {
      for await (const name of keys(path.slice(1) + '/', new AbortController().signal)) {
        await client.deleteObject(key(name));
      }
    },
    async commitParts(path, parts, signal, marker) {
      await publish(path, [...parts, { name: '_SUCCESS', bytes: Buffer.from(marker) }], signal);
    },
    publish,
  };

  async function upload(name: string, file: SparkOutputFile | OutputMarker, signal: AbortSignal) {
    if ('open' in file && file.size >= partBytes && supportsMultipart(client)) {
      const upload = streamingUpload(client, key(name), signal, ceiling);
      try {
        for await (const bytes of file.open()) await upload.write(bytes);
        await upload.finish();
      } catch (error) {
        await upload.abort().catch(reason => process.emitWarning('S3 abort failed: ' + reason));
        throw error;
      }
      return;
    }
    const stream = 'open' in file && file.size ? file.open() : undefined;
    const bytes = 'bytes' in file ? file.bytes : Buffer.alloc(0);
    try {
      await client.putObject({ ...key(name), Body: stream ?? bytes,
        ContentLength: 'size' in file ? file.size : bytes.length, IfNoneMatch: '*' }, { abortSignal: signal });
    } finally { stream?.destroy(); }
  }

  async function publish(path: string, files: readonly (SparkOutputFile | StagedPart | OutputMarker)[], signal: AbortSignal) {
    const prefix = path.slice(1);
    const lock = prefix + '/_SPARK_WRITING';
    for await (const name of keys(prefix, signal)) {
      if (name === prefix || name.startsWith(prefix + '/')) throw new Error('Output already exists: ' + path);
    }
    const options = { abortSignal: signal };
    await client.putObject({ ...key(lock), Body: Buffer.alloc(0), ContentLength: 0, IfNoneMatch: '*' }, options);
    // Recheck under the claim in case another writer finished after the first listing.
    let publishing = false;
    const written: string[] = [];
    try {
      for await (const name of keys(prefix + '/', signal)) {
        if (name !== lock) throw new Error('Output already exists: ' + path);
      }
      publishing = true;
      for (const file of files) {
        signal.throwIfAborted();
        const name = prefix + '/' + file.name;
        if ('stagedPath' in file) {
          if (!client.copyObject) throw new Error('Worker writes require S3 CopyObject');
          const CopySource = bucket + file.stagedPath.split('/').map(encodeURIComponent).join('/');
          const size = (await client.headObject?.(key(file.stagedPath.slice(1)), options))?.ContentLength;
          if (size !== undefined && size > partBytes && supportsMultipart(client) && client.uploadPartCopy) {
            await copyParts(client, key(name), CopySource, size, signal);
          } else await client.copyObject({ ...key(name), CopySource, IfNoneMatch: '*' }, options);
        } else await upload(name, file, signal);
        written.push(name);
      }
    } catch (error) {
      if (publishing) {
        // A failed PUT can have reached storage. Preserve the claim on an
        // ambiguous outcome so readers never see a partial directory.
        const remaining = new Set(written);
        for await (const name of keys(prefix + '/', new AbortController().signal)) {
          if (name !== lock && !remaining.has(name)) throw error;
        }
        for (const name of written) await client.deleteObject(key(name));
      }
      await client.deleteObject(key(lock));
      throw error;
    }
    await client.deleteObject(key(lock));
  }
}
