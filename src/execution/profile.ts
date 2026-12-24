import type { RowBatch } from './batches.js';
import { isAsyncIterable } from './async-iterable.js';
import { linkAbortSignal, disposeLinkedAbortSignal } from './linked-abort-signal.js';

export interface ProfileHooks {
  inherit(signal: AbortSignal, parent?: AbortSignal): { readonly peakBytes: number } | undefined;
  checkResultRows(limit: number, actual: number): void;
}

function requiredProfile<T>(value: T | undefined, message: string): T {
  if (value === undefined) throw new Error(message);
  return value;
}

export interface PlanStep {
  readonly operator: string;
  readonly detail?: string | undefined;
  readonly inputs?: readonly PlanStep[];
}

export interface ScanTelemetry {
  readonly readObserver: (path: string, bytes: number) => void;
  readonly dataFileObserver: (path: string) => void;
  readonly metricsReporter: (report: {
    skippedDataFiles: number;
    skippedDataFilesInManifests?: number;
    unknownPrunedDataFiles?: true;
  }) => void;
  readonly partitionRows?: (rows: bigint) => void;
}

interface ScanProfile {
  bytesRead: bigint;
  pathsRead: Set<string>;
  dataPaths: Set<string>;
  filesPruned?: bigint;
  unknownPrunedFiles?: boolean;
  reported: boolean;
}

interface OperatorProfile {
  elapsedMs: number;
  rows: bigint;
  loops: bigint;
  scan?: ScanProfile;
}

const profiles = new WeakMap<AbortSignal, Map<PlanStep, OperatorProfile>>();
const repeatedPlans = new WeakMap<PlanStep, PlanStep>();

export function inheritProfile(signal: AbortSignal, parent: AbortSignal) {
  const profile = profiles.get(parent);
  if (profile) {
    profiles.set(signal, profile);
  }
}

export function profileRepeatedPlan(
  plan: PlanStep,
  template: PlanStep,
  signal?: AbortSignal,
): void {
  if (!signal || !profiles.has(signal)) {
    return;
  }
  const bind = (current: PlanStep, original: PlanStep): void => {
    if (current === original || current.operator !== original.operator) {
      return;
    }
    repeatedPlans.set(current, original);
    current.inputs?.forEach((child, index) => {
      const originalChild = original.inputs?.[index];
      if (originalChild) {
        bind(child, originalChild);
      }
    });
  };
  bind(plan, template);
}

function operatorProfile(
  plan: PlanStep,
  signal?: AbortSignal,
): OperatorProfile | undefined {
  const profile = signal && profiles.get(signal);
  if (!profile) {
    return;
  }
  for (
    let original = repeatedPlans.get(plan);
    original;
    original = repeatedPlans.get(plan)
  ) {
    plan = original;
  }
  let operator = profile.get(plan);
  if (!operator) {
    operator = { elapsedMs: 0, rows: 0n, loops: 0n };
    profile.set(plan, operator);
  }
  return operator;
}

export function scanTelemetry(
  plan: PlanStep,
  signal?: AbortSignal,
): ScanTelemetry | undefined {
  const operator = operatorProfile(plan, signal);
  if (!operator) {
    return;
  }
  const scan = (operator.scan ??= {
    bytesRead: 0n,
    pathsRead: new Set(),
    dataPaths: new Set(),
    reported: false,
  });
  return {
    readObserver(path, bytes) {
      scan.reported = true;
      scan.bytesRead += BigInt(bytes);
      if (bytes) {
        scan.pathsRead.add(path);
      }
    },
    dataFileObserver(path) {
      scan.reported = true;
      scan.dataPaths.add(path);
    },
    metricsReporter({
      skippedDataFiles,
      skippedDataFilesInManifests,
      unknownPrunedDataFiles,
    }) {
      scan.reported = true;
      scan.unknownPrunedFiles ||= unknownPrunedDataFiles === true;
      scan.filesPruned =
        (scan.filesPruned ?? 0n) +
        BigInt(skippedDataFiles + (skippedDataFilesInManifests ?? 0));
    },
  };
}

export function measureRows<T>(
  plan: PlanStep,
  input: AsyncIterable<T, unknown, unknown>,
  signal?: AbortSignal,
  count?: (value: T) => bigint,
): AsyncIterable<T, unknown, unknown> {
  const metrics = operatorProfile(plan, signal);
  if (!metrics) {
    return input;
  }
  return (async function* () {
    metrics.loops++;
    const iterator = input[Symbol.asyncIterator]();
    let completed = false;
    try {
      for (;;) {
        const started = performance.now();
        const next = await iterator.next().finally(() => {
          metrics.elapsedMs += performance.now() - started;
        });
        if (next.done) {
          completed = true;
          return;
        }
        metrics.rows += count ? count(next.value) : 1n;
        yield next.value;
      }
    } finally {
      if (!completed && iterator.return) {
        await iterator.return();
      }
    }
  })();
}

export async function measurePartitionScan<T>(
  plan: PlanStep,
  steps: readonly PlanStep[] | undefined,
  signal: AbortSignal | undefined,
  run: (telemetry?: ScanTelemetry) => Promise<readonly T[] | undefined>,
): Promise<readonly T[] | undefined> {
  const telemetry = scanTelemetry(plan, signal);
  if (!telemetry) {
    return run();
  }
  const start = performance.now();
  let rows = 0n;
  const result = await run({
    ...telemetry,
    partitionRows: (count) => { rows += count; },
  });
  if (result) {
    const elapsedMs = performance.now() - start;
    for (const step of [plan, ...steps ?? []]) {
      const profile = requiredProfile(
        operatorProfile(step, signal),
        'Missing partition scan profile',
      );
      profile.loops++;
      profile.rows += rows;
      profile.elapsedMs += elapsedMs;
    }
  }
  return result;
}

export function measureBatches<T>(
  plan: PlanStep,
  batches: AsyncIterable<RowBatch<T>, unknown, unknown>,
  signal?: AbortSignal,
): AsyncIterable<RowBatch<T>, unknown, unknown> {
  const metrics = operatorProfile(plan, signal);
  if (!metrics) {
    return batches;
  }
  const input = measureRows(plan, batches, signal, () => 0n);
  return (async function* () {
    for await (const batch of input) {
      if (isAsyncIterable(batch)) {
        yield (async function* () {
          const iterator = batch[Symbol.asyncIterator]();
          let complete = false;
          try {
            for (;;) {
              const start = performance.now();
              const next = await iterator.next();
              metrics.elapsedMs += performance.now() - start;
              if (next.done) {
                complete = true;
                return;
              }
              metrics.rows++;
              yield next.value;
            }
          } finally {
            if (!complete) {
              await iterator.return?.();
            }
          }
        })();
      } else {
        yield {
          *[Symbol.iterator]() {
            const iterator = batch[Symbol.iterator]();
            let complete = false;
            try {
              for (;;) {
                const start = performance.now();
                const next = iterator.next();
                metrics.elapsedMs += performance.now() - start;
                if (next.done) {
                  complete = true;
                  return;
                }
                metrics.rows++;
                yield next.value;
              }
            } finally {
              if (!complete) {
                iterator.return?.();
              }
            }
          },
        };
      }
    }
  })();
}

export async function measureWork<T>(
  plan: PlanStep,
  signal: AbortSignal | undefined,
  run: () => Promise<T>,
): Promise<T> {
  const profile = operatorProfile(plan, signal);
  if (!profile) {
    return run();
  }
  profile.loops++;
  const start = performance.now();
  try {
    return await run();
  } finally {
    profile.elapsedMs += performance.now() - start;
  }
}

export interface AnalyzedPlanStep extends Omit<PlanStep, 'inputs'> {
  readonly elapsedMs: number;
  readonly outputRows: bigint;
  readonly loops: bigint;
  readonly filesRead?: bigint | undefined;
  readonly filesPruned?: bigint | undefined;
  readonly bytesRead?: bigint;
  readonly storagePathsRead?: bigint;
  readonly peakWorkingMemoryBytes?: number;
  readonly planningMs?: number;
  readonly executionMs?: number;
  readonly firstRowMs?: number;
  readonly inputs?: readonly AnalyzedPlanStep[];
}

export async function analyzePlan(
  relation: {
    readonly plan: PlanStep;
    rows(signal: AbortSignal): AsyncIterable<unknown, unknown, unknown>;
  },
  hooks: ProfileHooks,
  signal?: AbortSignal,
  planningMs?: number,
  maxResultRows?: number,
): Promise<AnalyzedPlanStep> {
  const profile = new Map<PlanStep, OperatorProfile>();
  const scoped = linkAbortSignal(signal);
  const memory = hooks.inherit(scoped, signal);
  profiles.set(scoped, profile);
  try {
    scoped.throwIfAborted();
    const root = requiredProfile(
      operatorProfile(relation.plan, scoped),
      'Missing root plan profile',
    );
    let outputRows = 0n;
    let firstRowMs: number | undefined;
    const started = performance.now();
    for await (const _ of relation.rows(scoped)) {
      scoped.throwIfAborted();
      firstRowMs ??= performance.now() - started;
      outputRows++;
      if (maxResultRows !== undefined) {
        hooks.checkResultRows(maxResultRows, Number(outputRows));
      }
    }
    scoped.throwIfAborted();
    const executionMs = performance.now() - started;
    root.rows = outputRows;
    if (!root.loops) {
      root.loops = 1n;
      root.elapsedMs = executionMs;
    }
    const build = (node: PlanStep): AnalyzedPlanStep => {
      const { inputs, ...plan } = node;
      const profileNode = profile.get(node);
      const scan = profileNode?.scan;
      let filesRead: bigint | undefined;
      if (scan?.reported) {
        filesRead = 0n;
        for (const path of scan.dataPaths) {
          if (scan.pathsRead.has(path)) {
            filesRead++;
          }
        }
      }
      return {
        ...plan,
        elapsedMs: profileNode?.elapsedMs ?? 0,
        outputRows: profileNode?.rows ?? 0n,
        loops: profileNode?.loops ?? 0n,
        ...(scan?.reported && {
          filesRead,
          filesPruned: scan.unknownPrunedFiles ? undefined : scan.filesPruned,
          bytesRead: scan.bytesRead,
          storagePathsRead: BigInt(scan.pathsRead.size),
        }),
        ...(inputs && { inputs: inputs.map(build) }),
      };
    };
    return {
      ...build(relation.plan),
      ...(memory && { peakWorkingMemoryBytes: memory.peakBytes }),
      ...(planningMs !== undefined && { planningMs }),
      executionMs,
      ...(firstRowMs !== undefined && { firstRowMs }),
    };
  } finally {
    profiles.delete(scoped);
    disposeLinkedAbortSignal(scoped);
  }
}

