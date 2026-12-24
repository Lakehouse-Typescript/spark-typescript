interface Partition { readonly topic: string; readonly partition: number }
export interface KafkaRecord extends Partition {
  readonly offset: bigint;
  readonly timestamp: bigint;
  readonly key: Uint8Array | null;
  readonly value: Uint8Array | null;
  readonly headers: readonly { readonly key: string; readonly value: Uint8Array | null }[];
}

export interface KafkaReadClient {
  readonly admin: { readonly topics: {
    fetchOffsetBounds(topic: string): Promise<readonly {
      partition: number; low: bigint; high: bigint;
    }[]>;
  } };
  consumer(options: {
    enableAutoCommit: false; autoOffsetReset: 'none'; maxPollRecords: number;
    isolationLevel: 'read_uncommitted';
  }): {
    assign(partitions: readonly Partition[]): Promise<void>;
    seek(partition: Partition, offset: bigint): Promise<void>;
    poll(options: { signal: AbortSignal }): Promise<readonly KafkaRecord[]>;
    position(partition: Partition, options: { signal: AbortSignal }): Promise<bigint>;
    close(): Promise<void>;
  };
}

export interface OffsetRange {
  readonly target: Partition;
  readonly start: bigint;
  readonly end: bigint;
}

export interface KafkaPartition extends OffsetRange {
  readonly kind: 'kafka';
  readonly outputPartitionId: number;
  readonly clientName: string;
  readonly batchSize: number;
  readonly columns: readonly string[];
}
