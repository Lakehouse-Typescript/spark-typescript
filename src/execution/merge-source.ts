export type MergeSourceKey = string | number | bigint | boolean | null | symbol;

export interface MergeSourceRow {
  values: unknown[];
  row: Record<string, unknown>;
  matched: boolean;
  matchable: boolean;
  patchKeys?: string[];
}

export interface MergeSourceIndex {
  readonly size: number;
  add(key: MergeSourceKey, entry: MergeSourceRow): void;
  get(key: MergeSourceKey): MergeSourceRow[] | undefined;
  matches?(key: MergeSourceKey): Iterable<MergeSourceRow, void, unknown>;
  rows(): Iterable<MergeSourceRow, void, unknown>;
  representatives(): Iterable<MergeSourceRow, void, unknown>;
  finishInput?(): void;
  close(): void;
}
