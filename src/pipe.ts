import { spawn } from 'node:child_process';
import { mkdtemp, readdir, rm, stat, symlink } from 'node:fs/promises';
import type { Socket } from 'node:net';
import { join } from 'node:path';
import { tmpdir } from 'node:os';
import type { Writable } from 'node:stream';
import { invalidArgument, SparkError } from './errors.js';
import { flatMapRows, rowsOf, RowStream, type MaybePromise } from './rows.js';
import { formatTextRow, LineSplitter } from './text-lines.js';

export interface PipeOptions<T> {
  readonly env?: Readonly<Record<string, string>>;
  readonly printPipeContext?: (
    writeLine: (line: string) => Promise<void>,
  ) => MaybePromise<void>;
  readonly printRDDElement?: (
    value: T,
    writeLine: (line: string) => Promise<void>,
  ) => MaybePromise<void>;
  readonly separateWorkingDir?: boolean;
  readonly bufferSize?: number;
  readonly encoding?: PipeTextEncoding;
}

export type PipeTextEncoding =
  | 'utf8'
  | 'utf-8'
  | 'ascii'
  | 'latin1'
  | 'binary'
  | 'ucs2'
  | 'ucs-2'
  | 'utf16le'
  | 'utf-16le';

/**
 * How long background processes of a finished command may be silent before they
 * are stopped. The first limit applies when the command left its input unread.
 */
const unreadInputGraceMs = 1_000;
const backgroundGraceMs = 10_000;

const textEncodings = new Set<string>([
  'utf8', 'utf-8', 'ascii', 'latin1', 'binary', 'ucs2', 'ucs-2',
  'utf16le', 'utf-16le',
]);

export function pipeCommandArguments(
  command: string | readonly string[],
): readonly [string, ...string[]] {
  const argumentsList = typeof command === 'string'
    ? command.split(/[\t\n\r\f ]+/).filter(Boolean)
    : [...command];
  if (argumentsList.length === 0 || argumentsList[0] === '') {
    throw invalidArgument('pipe() requires a non-empty command');
  }
  return argumentsList as [string, ...string[]];
}

/** Runs a command that reads the rows of a partition and returns the lines it writes. */
export function pipePartition<T>(
  values: AsyncIterable<T>,
  command: readonly [string, ...string[]],
  options: PipeOptions<T>,
  signal: AbortSignal,
): RowStream<string> {
  return new RowStream(flatMapRows(
    rowsOf(pipeLines(values, command, options, signal)), (lines) => lines, signal,
  ));
}

async function* pipeLines<T>(
  values: AsyncIterable<T>,
  command: readonly [string, ...string[]],
  options: PipeOptions<T>,
  signal: AbortSignal,
): AsyncGenerator<string[], void, unknown> {
  const bufferSize = options.bufferSize ?? 8192;
  if (!Number.isSafeInteger(bufferSize) || bufferSize < 1) {
    throw invalidArgument('pipe() bufferSize must be a positive safe integer');
  }
  const encoding = options.encoding ?? 'utf8';
  if (!textEncodings.has(encoding) || !Buffer.isEncoding(encoding)) {
    throw invalidArgument(`pipe() does not support encoding ${encoding}`);
  }

  signal.throwIfAborted();
  const workingDirectory = options.separateWorkingDir
    ? await createSeparateWorkingDirectory()
    : undefined;
  let child: ReturnType<typeof spawn>;
  try {
    child = spawn(command[0], command.slice(1), {
      ...(workingDirectory === undefined ? {} : { cwd: workingDirectory }),
      env: { ...process.env, ...options.env },
      shell: false,
      detached: process.platform !== 'win32',
      stdio: ['pipe', 'pipe', 'pipe'],
    });
  } catch (error) {
    if (workingDirectory !== undefined) {
      try {
        await rm(workingDirectory, { recursive: true, force: true });
      } catch (cleanupError) {
        throw new AggregateError(
          [error, cleanupError],
          'Piped process failed to start and its working directory could not be removed',
          { cause: error },
        );
      }
    }
    throw error;
  }
  const closed = new Promise<{
    readonly code: number | null;
    readonly signal: NodeJS.Signals | null;
  }>((resolve) => {
    child.once('close', (code, closeSignal) =>
      resolve({ code, signal: closeSignal }),
    );
  });
  const input = child.stdin;
  const output = child.stdout as Socket | null;
  const errorOutput = child.stderr;
  if (input === null || output === null || errorOutput === null) {
    child.kill('SIGKILL');
    await closed;
    if (workingDirectory !== undefined) {
      await rm(workingDirectory, { recursive: true, force: true });
    }
    throw new SparkError('TASK_FAILED', 'Piped process streams are unavailable');
  }

  output.setEncoding(encoding);
  errorOutput.setEncoding(encoding);
  let stderr = '';
  errorOutput.on('data', (chunk: string) => {
    stderr = (stderr + chunk).slice(-8192);
  });

  let processError: Error | undefined;
  child.on('error', (error) => {
    processError = error;
  });
  let inputError: Error | undefined;
  input.on('error', (error) => {
    inputError = error;
  });
  const writeController = new AbortController();
  const writeSignal = AbortSignal.any([signal, writeController.signal]);
  const commandExited = new SparkError('TASK_FAILED', 'Piped command exited');
  let inputIterator: AsyncIterator<T> | undefined;
  let writerError: unknown;
  let writerFinished = false;
  let stopWriter = false;
  let killTimer: NodeJS.Timeout | undefined;
  /** Signals the command and its descendants. Returns whether any was found. */
  const signalProcess = (signalName: NodeJS.Signals | 0): boolean => {
    try {
      if (process.platform !== 'win32' && child.pid !== undefined) {
        return process.kill(-child.pid, signalName);
      }
      return child.exitCode === null && child.signalCode === null && child.kill(signalName);
    } catch (error) {
      if (error === null || typeof error !== 'object' || !('code' in error) ||
        error.code !== 'ESRCH') throw error;
      return false;
    }
  };
  const terminate = (): void => {
    signalProcess('SIGTERM');
    if (killTimer === undefined) {
      killTimer = setTimeout(() => signalProcess('SIGKILL'), 1000);
      killTimer.unref();
    }
  };
  let exitTimer: NodeJS.Timeout | undefined;
  const stopDescendants = (): void => {
    if (!writerFinished) {
      stopWriter = true;
      writeController.abort(commandExited);
      void inputIterator?.return?.()?.catch(() => undefined);
    }
    if (process.platform !== 'win32') terminate();
  };
  // Background processes of a finished command may still be writing its last
  // output, but one that never ends must not keep the task waiting.
  let awaitingOutput = true;
  let backgroundStopped = false;
  let finished = false;
  const watchBackground = (): void => {
    clearTimeout(exitTimer);
    exitTimer = setTimeout(() => {
      if (!awaitingOutput || output.readableLength > 0) {
        watchBackground();
        return;
      }
      // After a busy period, output that arrived long ago may still be unread.
      // It is received before the next callback runs.
      const received = output.bytesRead;
      setImmediate(() => {
        if (finished || output.readableEnded) return;
        if (!awaitingOutput || output.bytesRead !== received) watchBackground();
        else stopBackground();
      });
    }, writerFinished ? backgroundGraceMs : unreadInputGraceMs);
  };
  const stopBackground = (): void => {
    process.emitWarning(`pipe() stopped background processes of ${command[0]} that kept its output open`);
    backgroundStopped = true;
    stopDescendants();
    output.destroy();
    errorOutput.destroy();
  };
  child.once('exit', (code) => {
    if (code !== 0) stopDescendants();
    else watchBackground();
  });
  const abortProcess = (): void => {
    terminate();
    // A descendant in another process group survives and keeps the streams open.
    input.destroy();
    output.destroy();
    errorOutput.destroy();
  };
  signal.addEventListener('abort', abortProcess, { once: true });
  if (signal.aborted) abortProcess();

  const writer = (async (): Promise<void> => {
    let buffer = '';
    let bufferedBytes = 0;
    const flush = async (): Promise<void> => {
      writeSignal.throwIfAborted();
      if (buffer.length === 0) return;
      if (input.destroyed) {
        throw inputError ??= new SparkError(
          'TASK_FAILED',
          'Piped process closed its input stream',
        );
      }
      const chunk = buffer;
      buffer = '';
      bufferedBytes = 0;
      if (!input.write(chunk, encoding)) await waitForDrain(input, writeSignal);
    };
    const writeLine = async (line: string): Promise<void> => {
      if (typeof line !== 'string') {
        throw invalidArgument('pipe() line writers require string values');
      }
      writeSignal.throwIfAborted();
      const row = `${line}\n`;
      buffer += row;
      bufferedBytes += Buffer.byteLength(row, encoding);
      if (bufferedBytes >= bufferSize) await flush();
    };

    try {
      await options.printPipeContext?.(writeLine);
      inputIterator = values[Symbol.asyncIterator]();
      while (!stopWriter) {
        writeSignal.throwIfAborted();
        const next = await nextWithSignal(inputIterator, writeSignal);
        if (next.done) break;
        if (options.printRDDElement === undefined) {
          await writeLine(formatTextRow(next.value));
        } else {
          await options.printRDDElement(next.value, writeLine);
        }
      }
      await flush();
      input.end();
    } catch (error) {
      input.destroy();
      void inputIterator?.return?.()?.catch(() => undefined);
      // A command may close its input early and still finish its work. The stream
      // also closes when the command exits, whose exit code is checked below.
      if (error !== inputError || !(isClosedPipe(error) || child.exitCode !== null)) {
        writerError = error;
        terminate();
      }
    } finally {
      writerFinished = true;
    }
  })();

  let completed = false;
  try {
    const lines = new LineSplitter();
    try {
      for await (const text of output as AsyncIterable<string>) {
        signal.throwIfAborted();
        awaitingOutput = false;
        yield lines.push(text);
        awaitingOutput = true;
        exitTimer?.refresh();
      }
    } catch (error) {
      signal.throwIfAborted();
      if (!backgroundStopped) throw error;
    }
    yield lines.finish();
    const result = await closed;
    if (!writerFinished) {
      writeController.abort(new SparkError(
        'TASK_FAILED',
        'Piped process closed before all input was written',
      ));
      stopWriter = true;
      void inputIterator?.return?.()?.catch(() => undefined);
      terminate();
    } else {
      await writer;
    }
    signal.throwIfAborted();
    if (processError !== undefined) throw processError;
    if (writerError !== undefined && writerError !== commandExited) throw writerError;
    if (result.code !== 0) {
      const detail = stderr.trim();
      throw new SparkError(
        'TASK_FAILED',
        `Piped command ${command.join(' ')} exited with code ${String(result.code)}${
          result.signal === null ? '' : ` (${result.signal})`
        }${detail.length === 0 ? '' : `: ${detail}`}`,
      );
    }
    completed = true;
  } finally {
    signal.removeEventListener('abort', abortProcess);
    if (!completed) {
      stopWriter = true;
      writeController.abort(new SparkError('TASK_FAILED', 'Pipe output was closed'));
      abortProcess();
      void inputIterator?.return?.()?.catch(() => undefined);
      await closed;
    }
    finished = true;
    clearTimeout(exitTimer);
    // Descendants can outlive the command without holding its output open.
    if (signalProcess(0)) {
      terminate();
      // One that ignores the request to stop is killed even if the driver ends.
      killTimer?.ref();
    } else {
      clearTimeout(killTimer);
    }
    if (workingDirectory !== undefined) {
      await rm(workingDirectory, { recursive: true, force: true });
    }
  }
}

function isClosedPipe(error: unknown): boolean {
  return error instanceof Error && 'code' in error &&
    (error.code === 'EPIPE' || error.code === 'EOF');
}

async function waitForDrain(
  stream: Writable,
  signal: AbortSignal,
): Promise<void> {
  signal.throwIfAborted();
  await new Promise<void>((resolve, reject) => {
    const cleanup = (): void => {
      stream.removeListener('drain', onDrain);
      stream.removeListener('error', onError);
      signal.removeEventListener('abort', onAbort);
    };
    const onDrain = (): void => {
      cleanup();
      resolve();
    };
    const onError = (error: Error): void => {
      cleanup();
      reject(error);
    };
    const onAbort = (): void => {
      cleanup();
      reject(signal.reason ?? new SparkError('TASK_FAILED', 'Pipe task aborted'));
    };
    stream.once('drain', onDrain);
    stream.once('error', onError);
    signal.addEventListener('abort', onAbort, { once: true });
    if (signal.aborted) onAbort();
  });
}

async function nextWithSignal<T>(
  iterator: AsyncIterator<T>,
  signal: AbortSignal,
): Promise<IteratorResult<T>> {
  signal.throwIfAborted();
  return new Promise<IteratorResult<T>>((resolve, reject) => {
    const cleanup = (): void => signal.removeEventListener('abort', onAbort);
    const onAbort = (): void => {
      cleanup();
      reject(signal.reason ?? new SparkError('TASK_FAILED', 'Pipe input aborted'));
    };
    signal.addEventListener('abort', onAbort, { once: true });
    Promise.resolve().then(() => iterator.next()).then(
      (result) => {
        cleanup();
        resolve(result);
      },
      (error: unknown) => {
        cleanup();
        reject(error);
      },
    );
    if (signal.aborted) onAbort();
  });
}

async function createSeparateWorkingDirectory(): Promise<string> {
  const sourceDirectory = process.cwd();
  const workingDirectory = await mkdtemp(join(tmpdir(), 'spark-pipe-'));
  try {
    const entries = await readdir(sourceDirectory, { withFileTypes: true });
    for (const entry of entries) {
      if (entry.name === 'tasks') continue;
      const source = join(sourceDirectory, entry.name);
      const destination = join(workingDirectory, entry.name);
      // A link without a target is recreated as it is.
      const metadata = entry.isSymbolicLink()
        ? await stat(source).catch(() => undefined)
        : undefined;
      const isDirectory = entry.isDirectory() || metadata?.isDirectory() === true;
      const linkType = isDirectory
        ? process.platform === 'win32' ? 'junction' : 'dir'
        : 'file';
      await symlink(source, destination, linkType);
    }
    return workingDirectory;
  } catch (error) {
    await rm(workingDirectory, { recursive: true, force: true });
    throw error;
  }
}
