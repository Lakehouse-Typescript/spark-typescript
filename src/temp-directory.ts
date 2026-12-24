import { lstat, mkdir, mkdtemp, readFile, readdir, readlink, rm, writeFile } from 'node:fs/promises';
import { hostname, tmpdir } from 'node:os';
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
    const owner = { version: 2, pid: process.pid, system: await processSystem() };
    await writeFile(join(directory, '.owner.json'), JSON.stringify(owner), {
      flag: 'wx', mode: 0o600,
    });
    return directory;
  } catch (error) {
    await rm(directory, { recursive: true, force: true });
    throw error;
  }
}

/** Names the system in which this process ID is valid. Containers have their own IDs. */
async function processSystem(): Promise<string> {
  const namespace = await readlink('/proc/self/ns/pid').catch(() => '');
  return `${hostname()} ${namespace}`.trim();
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
      const owner = JSON.parse(await readFile(marker, 'utf8')) as {
        version?: unknown; pid?: unknown; system?: unknown;
      };
      // Version 1 markers do not name the system.
      const isLocal = owner.version === 1 ||
        (owner.version === 2 && owner.system === await processSystem());
      if (!isLocal || typeof owner.pid !== 'number' ||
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
