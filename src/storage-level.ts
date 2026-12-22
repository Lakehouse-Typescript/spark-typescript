/** Controls where an RDD keeps its persisted partitions. */
export class StorageLevel {
  static readonly NONE = new StorageLevel('NONE', false, false);
  static readonly MEMORY_ONLY = new StorageLevel('MEMORY_ONLY', true, false);
  static readonly DISK_ONLY = new StorageLevel('DISK_ONLY', false, true);
  static readonly MEMORY_AND_DISK = new StorageLevel('MEMORY_AND_DISK', true, true);

  private constructor(
    readonly name: string,
    readonly useMemory: boolean,
    readonly useDisk: boolean,
  ) {
    Object.freeze(this);
  }

  /** @internal */
  static _isSupported(value: unknown): value is StorageLevel {
    return value === StorageLevel.NONE || value === StorageLevel.MEMORY_ONLY ||
      value === StorageLevel.DISK_ONLY || value === StorageLevel.MEMORY_AND_DISK;
  }
}
