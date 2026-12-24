export interface LancePartition {
  readonly kind: 'lance';
  readonly outputPartitionId: number;
  readonly dataset: string;
  readonly version: bigint;
  readonly branch?: string;
  readonly fragmentId: bigint;
  readonly digest: string;
  readonly columns: readonly string[];
  readonly batchSize: number;
  readonly predicate?: {
    readonly fieldId: number;
    readonly operator: 'eq' | 'lt' | 'lte' | 'gt' | 'gte';
    readonly value: string | number | bigint;
  };
}
