import { SparkError } from './errors.js';
import { isInternalFactoryToken } from './internal.js';

/** A read-only value shared by tasks. */
export class Broadcast<T> {
  readonly id: number;
  #value: T | undefined;
  #destroyed = false;
  readonly #onDestroy: () => void;
  readonly #onUnpersist: () => void;

  /** @internal */
  static _create<T>(
    token: symbol,
    id: number,
    value: T,
    onDestroy: () => void,
    onUnpersist: () => void,
  ): Broadcast<T> {
    if (!isInternalFactoryToken(token)) {
      throw new SparkError(
        'INVALID_ARGUMENT',
        'Create broadcast variables with SparkContext.broadcast()',
      );
    }
    return new Broadcast(token, id, value, onDestroy, onUnpersist);
  }

  private constructor(
    token: symbol,
    id: number,
    value: T,
    onDestroy: () => void,
    onUnpersist: () => void,
  ) {
    if (!isInternalFactoryToken(token)) {
      throw new SparkError(
        'INVALID_ARGUMENT',
        'Create broadcast variables with SparkContext.broadcast()',
      );
    }
    this.id = id;
    this.#value = value;
    this.#onDestroy = onDestroy;
    this.#onUnpersist = onUnpersist;
  }

  get value(): T {
    if (this.#destroyed) {
      throw new SparkError(
        'BROADCAST_DESTROYED',
        `Broadcast ${this.id} has been destroyed`,
      );
    }
    return this.#value as T;
  }

  get isDestroyed(): boolean {
    return this.#destroyed;
  }

  /** Releases executor copies after active tasks finish. */
  unpersist(): this {
    if (!this.#destroyed) this.#onUnpersist();
    return this;
  }

  destroy(): void {
    if (this.#destroyed) return;
    this.#destroyed = true;
    this.#value = undefined;
    this.#onDestroy();
  }

  /** @internal */
  _destroyFromContext(): void {
    this.destroy();
  }
}
