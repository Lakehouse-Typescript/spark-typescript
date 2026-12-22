import { invalidArgument } from './errors.js';

export interface SparkConfOptions {
  readonly appName?: string;
  readonly master?: string;
  readonly defaultParallelism?: number;
  readonly taskTimeoutMs?: number;
  readonly executorUrls?: readonly string[];
  readonly executorToken?: string;
  readonly allowInsecureHttp?: boolean;
  readonly executorHeartbeatIntervalMs?: number;
}

/** Mutable Spark configuration with chainable setters. */
export class SparkConf {
  readonly #settings = new Map<string, string>();

  constructor(options: SparkConfOptions = {}) {
    this.#settings.set('spark.app.name', options.appName ?? 'spark-typescript');
    this.#settings.set('spark.master', options.master ?? 'local[*]');
    if (options.defaultParallelism !== undefined) {
      this.set('spark.default.parallelism', String(options.defaultParallelism));
    }
    if (options.taskTimeoutMs !== undefined) {
      this.set('spark.task.timeoutMs', String(options.taskTimeoutMs));
    }
    if (options.executorUrls !== undefined) {
      this.set('spark.executor.urls', options.executorUrls.join(','));
    }
    if (options.executorToken !== undefined) {
      this.set('spark.executor.token', options.executorToken);
    }
    if (options.allowInsecureHttp !== undefined) {
      this.set('spark.executor.allowInsecureHttp', String(options.allowInsecureHttp));
    }
    if (options.executorHeartbeatIntervalMs !== undefined) {
      this.set('spark.executor.heartbeatIntervalMs', String(options.executorHeartbeatIntervalMs));
    }
  }

  setAppName(name: string): this {
    if (name.trim().length === 0) {
      throw invalidArgument('Application name must not be empty');
    }
    return this.set('spark.app.name', name);
  }

  setMaster(master: string): this {
    if (master.trim().length === 0) {
      throw invalidArgument('Master URL must not be empty');
    }
    return this.set('spark.master', master);
  }

  setExecutors(urls: readonly string[], authToken: string): this {
    if (urls.length === 0 || urls.some((url) => url.trim().length === 0)) {
      throw invalidArgument('setExecutors() requires at least one non-empty URL');
    }
    if (authToken.trim().length < 16) {
      throw invalidArgument('Executor auth token must contain at least 16 characters');
    }
    this.set('spark.executor.urls', urls.join(','));
    this.set('spark.executor.token', authToken);
    return this;
  }

  set(key: string, value: string): this {
    if (key.trim().length === 0) {
      throw invalidArgument('Configuration key must not be empty');
    }
    this.#settings.set(key, value);
    return this;
  }

  get(key: string): string | undefined;
  get(key: string, defaultValue: string): string;
  get(key: string, defaultValue?: string): string | undefined {
    return this.#settings.get(key) ?? defaultValue;
  }

  getInt(key: string, defaultValue: number): number {
    const configured = this.#settings.get(key);
    if (configured === undefined) return defaultValue;
    const value = Number(configured);
    if (!Number.isSafeInteger(value)) {
      throw invalidArgument(`Configuration ${key} must be a safe integer`);
    }
    return value;
  }

  getAll(): readonly (readonly [string, string])[] {
    return [...this.#settings.entries()];
  }

  clone(): SparkConf {
    const copy = new SparkConf();
    copy.#settings.clear();
    for (const [key, value] of this.#settings) copy.#settings.set(key, value);
    return copy;
  }
}
