import { invalidArgument } from './errors.js';

/** Catalog handles are resolved once per action, before partition reads start. */
export interface IcebergCatalog {
  loadTable(
    identifier: { namespace: readonly string[]; name: string },
    options: { signal: AbortSignal },
  ): Promise<object>;
}

export interface IcebergRowTable<Task, Row, Options> {
  planFiles?(options: Options): Promise<readonly Task[]>;
  scan(options: Options, tasks?: readonly Task[]): AsyncIterable<Row, unknown, unknown>;
}

export function rowTable<Task, Row, Options>(table: object): IcebergRowTable<Task, Row, Options> {
  if (!('scan' in table) || typeof table.scan !== 'function' ||
      ('planFiles' in table && table.planFiles !== undefined && typeof table.planFiles !== 'function')) {
    throw invalidArgument('The Iceberg catalog table must support row scans');
  }
  return table as IcebergRowTable<Task, Row, Options>;
}

export function catalogIdentifier(identifier: string) {
  const parts: string[] = [];
  let position = 0;
  while (position < identifier.length) {
    const token = /(?:`((?:[^`]|``)+)`|([^.`\s]+))(?:\.|$)/y;
    token.lastIndex = position;
    const match = token.exec(identifier);
    if (!match || match[0].endsWith('.') && token.lastIndex === identifier.length) {
      throw invalidArgument('Invalid Iceberg table identifier');
    }
    parts.push(match[1]?.replaceAll('``', '`') ?? match[2]!);
    position = token.lastIndex;
  }
  if (parts.length < 2) throw invalidArgument('Expected catalog.namespace.table or catalog.table');
  return { catalog: parts[0]!, id: { namespace: parts.slice(1, -1), name: parts.at(-1)! } };
}

export interface IcebergPartition {
  readonly kind: 'iceberg';
  readonly identifier: string;
  readonly outputPartitionId: number;
  readonly options: Record<string, unknown>;
  readonly paths?: readonly string[];
  readonly metadataLocation?: string;
  readonly uuid?: string;
}

function filePath(task: unknown): string {
  const path = (task as {file?: {path?: unknown}} | null)?.file?.path;
  if (typeof path !== 'string' || !path) throw invalidArgument('Iceberg file plan requires file.path');
  return path;
}

function tableVersion(table: object) {
  const handle = table as { metadataLocation?: string; uuid?(): string | undefined };
  return { location: handle.metadataLocation, uuid: handle.uuid?.() };
}

export async function planIcebergPartitions(
  identifier: string, table: object, settings: object, partitions: number,
): Promise<IcebergPartition[]> {
  const options: Record<string, unknown> = { ...settings };
  for (const key of Object.keys(options)) {
    if (!['columns', 'where', 'snapshotId', 'ref', 'asOf', 'caseSensitive', 'useSnapshotSchema'].includes(key)) {
      throw invalidArgument('Unsupported remote Iceberg scan option: ' + key);
    }
  }
  const { location, uuid } = tableVersion(table);
  if (options.snapshotId === undefined && options.ref === undefined && options.asOf === undefined &&
      'currentSnapshot' in table && typeof table.currentSnapshot === 'function') {
    const snapshot = table.currentSnapshot();
    if (snapshot?.['snapshot-id'] !== undefined) options.snapshotId = snapshot['snapshot-id'];
  }
  if (options.snapshotId === undefined && !location) {
    throw invalidArgument('Remote Iceberg reads require a snapshot ID or a stable metadata location');
  }
  const handle = rowTable<unknown, unknown, object>(table);
  const tasks = await handle.planFiles?.(options);
  const paths = tasks && [...new Set(tasks.map(filePath))];
  return Array.from({ length: partitions }, (_, outputPartitionId) => ({
    kind: 'iceberg', identifier, options, outputPartitionId,
    ...(uuid && { uuid }),
    ...(options.snapshotId === undefined && location && { metadataLocation: location }),
    ...(paths && { paths: paths.slice(Math.floor(outputPartitionId * paths.length / partitions),
      Math.floor((outputPartitionId + 1) * paths.length / partitions)) }),
  }));
}

export async function* scanIcebergPartition(
  source: IcebergPartition, catalogs: ReadonlyMap<string, IcebergCatalog>, signal: AbortSignal,
) {
  if (source.paths ? !source.paths.length : source.outputPartitionId !== 0) return;
  const { catalog, id } = catalogIdentifier(source.identifier);
  const loader = catalogs.get(catalog);
  if (!loader) throw invalidArgument('Register a worker Iceberg catalog for ' + catalog);
  signal.throwIfAborted();
  const table = await loader.loadTable(id, { signal });
  signal.throwIfAborted();
  const version = tableVersion(table);
  if ((source.metadataLocation && version.location !== source.metadataLocation) ||
      (source.uuid && version.uuid !== source.uuid)) {
    throw invalidArgument('Iceberg table version changed during the distributed scan');
  }
  const handle = rowTable<unknown, unknown, object>(table);
  let selected: unknown[] | undefined;
  if (source.paths) {
    if (!handle.planFiles) throw invalidArgument('Worker Iceberg table requires file planning');
    const tasks = await handle.planFiles(source.options);
    signal.throwIfAborted();
    const requested = new Set(source.paths);
    selected = tasks.filter(task => requested.has(filePath(task)));
    if (new Set(selected.map(filePath)).size !== requested.size) {
      throw invalidArgument('Worker Iceberg plan is missing assigned files');
    }
  }
  const request = { ...source.options, signal };
  const rows = selected ? handle.scan(request, selected) : handle.scan(request);
  for await (const row of rows) {
    signal.throwIfAborted();
    yield row;
  }
}
