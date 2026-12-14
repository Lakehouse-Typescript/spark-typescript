import { SparkError } from './errors.js';
import { isInternalFactoryToken } from './internal.js';

/** A read-only value shared by all tasks in this local runtime. */
export class Broadcast<T> {
  readonly id: number;
  #value: T | undefined;
  #destroyed = false;
  readonly #onDestroy: () => void;

  /** @internal */
  static _create<T>(
    token: symbol,
    id: number,
    value: T,
    onDestroy: () => void,
  ): Broadcast<T> {
    if (!isInternalFactoryToken(token)) {
      throw new SparkError(
        'INVALID_ARGUMENT',
        'Create broadcast variables with SparkContext.broadcast()',
      );
    }
    return new Broadcast(token, id, value, onDestroy);
  }

  private constructor(
    token: symbol,
    id: number,
    value: T,
    onDestroy: () => void,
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

  /** Keeps the value available for later tasks in the local runtime. */
  unpersist(): this {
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
