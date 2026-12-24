const linkedSignalDisposers = new WeakMap<AbortSignal, () => void>();

export function linkAbortSignal(parent?: AbortSignal): AbortSignal {
  const controller = new AbortController();
  if (!parent) {
    return controller.signal;
  }
  if (parent.aborted) {
    controller.abort(parent.reason);
    return controller.signal;
  }
  const abort = () => controller.abort(parent.reason);
  parent.addEventListener('abort', abort, { once: true });
  linkedSignalDisposers.set(controller.signal, () => {
    parent.removeEventListener('abort', abort);
  });
  return controller.signal;
}

export function disposeLinkedAbortSignal(signal?: AbortSignal): void {
  if (!signal) {
    return;
  }
  const dispose = linkedSignalDisposers.get(signal);
  if (dispose) {
    linkedSignalDisposers.delete(signal);
    dispose();
  }
}
