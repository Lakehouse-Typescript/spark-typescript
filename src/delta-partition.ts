type Literal = string | number | boolean | bigint;
export type DeltaFilter =
  | { op: 'and'; predicates: DeltaFilter[] }
  | { op: 'or'; predicates: DeltaFilter[] }
  | { op: 'eq' | 'neq' | 'lt' | 'lte' | 'gt' | 'gte'; column: readonly string[]; value: Literal }
  | { op: 'in'; column: readonly string[]; values: readonly Literal[] }
  | { op: 'is-null' | 'not-null'; column: readonly string[] };

export interface DeltaPartition {
  readonly kind: 'delta';
  readonly outputPartitionId: number;
  readonly table: string;
  readonly version: bigint;
  readonly start: number;
  readonly end: number;
  readonly digest: string;
  readonly columns: readonly string[];
  readonly batchSize: number;
  readonly where?: DeltaFilter;
}
