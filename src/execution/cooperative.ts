export const cooperativeYieldInterval = 1_024;

const disabledSignals = new WeakSet<AbortSignal>();
const browserResolvers: (() => void)[] = [];
type ImmediateScheduler = (callback: () => void) => unknown;

function isImmediateScheduler(value: unknown): value is ImmediateScheduler {
  return typeof value === 'function';
}

const immediateScheduler: unknown = Reflect.get(globalThis, 'setImmediate');
const setImmediateFn = isImmediateScheduler(immediateScheduler)
  ? immediateScheduler
  : undefined;
const browserChannel =
  setImmediateFn || typeof MessageChannel === 'undefined'
    ? undefined
    : new MessageChannel();

if (browserChannel) {
  Reflect.set(browserChannel.port1, 'onmessage', () => {
    for (const resolve of browserResolvers.splice(0)) {
      resolve();
    }
  });
}

export function disableCooperativeYields(signal: AbortSignal): void {
  disabledSignals.add(signal);
}

export function inheritCooperativeYields(
  signal: AbortSignal,
  parent?: AbortSignal,
): void {
  if (parent && disabledSignals.has(parent)) {
    disabledSignals.add(signal);
  }
}

export function cooperativeYieldsEnabled(
  signal: AbortSignal | undefined,
): signal is AbortSignal {
  return signal !== undefined && !disabledSignals.has(signal);
}

export function cooperativeYieldDue(
  signal: AbortSignal | undefined,
  work: number,
): boolean {
  if (!signal) {
    return false;
  }
  if (
    work % cooperativeYieldInterval === 0 && cooperativeYieldsEnabled(signal)
  ) {
    return true;
  }
  signal.throwIfAborted();
  return false;
}

export function cooperativeYieldsDisabled(signal: AbortSignal): boolean {
  return disabledSignals.has(signal);
}

function yieldToEventLoop(): Promise<void> {
  if (setImmediateFn) {
    return new Promise((resolve) => setImmediateFn(resolve));
  }
  if (browserChannel) {
    return new Promise((resolve) => {
      browserResolvers.push(resolve);
      if (browserResolvers.length === 1) {
        browserChannel.port2.postMessage(undefined);
      }
    });
  }
  return new Promise((resolve) => setTimeout(resolve, 0));
}

export async function cooperativeYield(signal?: AbortSignal): Promise<void> {
  signal?.throwIfAborted();
  if (!cooperativeYieldsEnabled(signal)) {
    return;
  }
  await yieldToEventLoop();
  signal?.throwIfAborted();
}
