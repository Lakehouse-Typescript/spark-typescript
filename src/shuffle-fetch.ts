import { SparkError } from './errors.js';

export interface ShuffleFetchFailure {
  readonly contextId: string;
  readonly shuffleId: string;
  readonly mapPartitionId: number;
  readonly attemptNumber: number;
  readonly endpoint: string;
}

export class ShuffleFetchError extends SparkError {
  readonly failure: ShuffleFetchFailure;

  constructor(failure: ShuffleFetchFailure, message: string, options?: ErrorOptions) {
    super('TASK_FAILED', message, options);
    this.name = 'ShuffleFetchError';
    this.failure = failure;
  }
}

export function isShuffleFetchFailure(value: unknown): value is ShuffleFetchFailure {
  if (value === null || typeof value !== 'object') return false;
  const failure = value as Partial<ShuffleFetchFailure>;
  return typeof failure.contextId === 'string' && typeof failure.shuffleId === 'string' &&
    typeof failure.endpoint === 'string' && Number.isSafeInteger(failure.mapPartitionId) &&
    failure.mapPartitionId! >= 0 && Number.isSafeInteger(failure.attemptNumber) &&
    failure.attemptNumber! >= 0;
}

export interface ShuffleBlockFetch {
  readonly endpoint: string;
  readonly contextId: string;
  readonly shuffleId: string;
  readonly mapPartitionId: number;
  readonly attemptNumber: number;
  readonly partition: number;
  readonly chunkIndex: number;
  /** How long the other worker may stay silent. */
  readonly timeoutMs: number;
  readonly maximumBytes: number;
  readonly authToken: string;
}

/** Reads one stored block from the worker that wrote it. */
export async function fetchShuffleBlock(
  request: ShuffleBlockFetch,
  signal: AbortSignal,
): Promise<Buffer> {
  signal.throwIfAborted();
  const { endpoint, contextId, shuffleId, mapPartitionId, attemptNumber, timeoutMs } = request;
  const failure = { contextId, shuffleId, mapPartitionId, attemptNumber, endpoint };
  const path = [
    'v1/shuffles',
    encodeURIComponent(contextId),
    encodeURIComponent(shuffleId),
    mapPartitionId,
    attemptNumber,
    request.partition,
    ...(request.chunkIndex === 0 ? [] : [request.chunkIndex]),
  ].join('/');
  // A frozen worker accepts connections but never answers. Without its own
  // limit, that would use up the deadline of the task that needs the block.
  const silence = new AbortController();
  const restartTimer = (): NodeJS.Timeout => setTimeout(() => silence.abort(new Error(
    `No data arrived for ${timeoutMs} ms`,
  )), timeoutMs);
  let timer = restartTimer();
  const read = async (): Promise<Buffer> => {
    let response: Response;
    try {
      response = await fetch(new URL(path, `${endpoint}/`), {
        headers: { authorization: `Bearer ${request.authToken}` },
        signal: AbortSignal.any([signal, silence.signal]),
      });
    } catch (error) {
      signal.throwIfAborted();
      throw new ShuffleFetchError(failure, `Shuffle worker ${endpoint} is unavailable`, {
        cause: error,
      });
    }
    if (!response.ok) {
      await response.body?.cancel().catch(() => undefined);
      const message = `Shuffle block ${mapPartitionId}/${request.partition} returned HTTP ${response.status}`;
      if (response.status === 404 || response.status >= 500) {
        throw new ShuffleFetchError(failure, message);
      }
      throw new SparkError('TASK_FAILED', message);
    }
    if (!(response.headers.get('content-type') ?? '').startsWith(shuffleBlockContentType)) {
      throw new SparkError('INVALID_ARGUMENT',
        'Shuffle worker returned an invalid block content type');
    }
    const tooLarge = (): SparkError => new SparkError('INVALID_ARGUMENT',
      'Shuffle response exceeds the configured byte limit');
    if (Number(response.headers.get('content-length') ?? 0) > request.maximumBytes) {
      throw tooLarge();
    }
    const chunks: Uint8Array[] = [];
    let total = 0;
    try {
      for await (const chunk of response.body ?? []) {
        clearTimeout(timer);
        timer = restartTimer();
        total += chunk.byteLength;
        if (total > request.maximumBytes) throw tooLarge();
        chunks.push(chunk);
      }
    } catch (error) {
      signal.throwIfAborted();
      if (error instanceof SparkError) throw error;
      throw new ShuffleFetchError(failure, 'Shuffle block could not be read', { cause: error });
    }
    return Buffer.concat(chunks, total);
  };
  try {
    return await read();
  } finally {
    clearTimeout(timer);
  }
}

export const shuffleBlockContentType = 'application/vnd.spark-typescript.shuffle-block';
