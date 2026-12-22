import { lstat, mkdir, mkdtemp, readFile, readdir, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join, resolve } from 'node:path';
import { invalidArgument } from './errors.js';

/** Creates a directory with an ownership marker for cleanup after a crash. */
export async function createOwnedTemporaryDirectory(
  baseDirectory: string | undefined,
  prefix: string,
): Promise<string> {
  if (baseDirectory !== undefined &&
    (typeof baseDirectory !== 'string' || baseDirectory.trim().length === 0)) {
    throw invalidArgument('Temporary directory must be a non-empty path');
  }
  const base = baseDirectory === undefined ? tmpdir() : resolve(baseDirectory);
  await mkdir(base, { recursive: true });
  await removeAbandonedDirectories(base, prefix);
  const directory = await mkdtemp(join(base, prefix));
  try {
    await writeFile(join(directory, '.owner.json'), JSON.stringify({ version: 1, pid: process.pid }), {
      flag: 'wx', mode: 0o600,
    });
    return directory;
  } catch (error) {
    await rm(directory, { recursive: true, force: true });
    throw error;
  }
}

async function removeAbandonedDirectories(base: string, prefix: string): Promise<void> {
  const entries = await readdir(base, { withFileTypes: true });
  for (const entry of entries) {
    if (!entry.isDirectory() || !entry.name.startsWith(prefix)) continue;
    const directory = join(base, entry.name);
    try {
      const metadata = await lstat(directory);
      if (!metadata.isDirectory() ||
        (process.getuid !== undefined && metadata.uid !== process.getuid())) continue;
      const marker = join(directory, '.owner.json');
      if (!(await lstat(marker)).isFile()) continue;
      const owner = JSON.parse(await readFile(marker, 'utf8')) as { version?: unknown; pid?: unknown };
      if (owner.version !== 1 || typeof owner.pid !== 'number' ||
        !Number.isSafeInteger(owner.pid) || owner.pid < 1) continue;
      try {
        process.kill(owner.pid, 0);
      } catch (error) {
        if (error !== null && typeof error === 'object' && 'code' in error && error.code === 'ESRCH') {
          await rm(directory, { recursive: true, force: true });
        }
      }
    } catch {
      // Leave unrelated or incomplete directories untouched.
    }
  }
}
