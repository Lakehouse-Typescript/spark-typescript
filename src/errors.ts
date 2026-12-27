export type SparkErrorCode =
  | 'INVALID_ARGUMENT'
  | 'CONTEXT_STOPPED'
  | 'UNSUPPORTED_MASTER'
  | 'UNSUPPORTED_OPERATION'
  | 'EMPTY_RDD'
  | 'TASK_FAILED'
  | 'BROADCAST_DESTROYED';

export class SparkError extends Error {
  readonly code: SparkErrorCode;

  constructor(code: SparkErrorCode, message: string, options?: ErrorOptions) {
    super(message, options);
    this.name = 'SparkError';
    this.code = code;
  }
}

export function isSparkErrorCode(value: unknown): value is SparkErrorCode {
  return value === 'INVALID_ARGUMENT' || value === 'CONTEXT_STOPPED' ||
    value === 'UNSUPPORTED_MASTER' || value === 'UNSUPPORTED_OPERATION' ||
    value === 'EMPTY_RDD' || value === 'TASK_FAILED' || value === 'BROADCAST_DESTROYED';
}

export function invalidArgument(message: string): SparkError {
  return new SparkError('INVALID_ARGUMENT', message);
}

/** Match SparkError and optionally narrow its code. */
export function isSparkError<
  Value extends SparkError['code'],
>(
  error: unknown, code: Value, ...others: Value[]
): error is SparkError & { readonly code: Value };
export function isSparkError(
  error: unknown, ...codes: SparkError['code'][]
): error is SparkError;
export function isSparkError(
  error: unknown, ...codes: SparkError['code'][]
): error is SparkError {
  return error instanceof SparkError &&
    (codes.length === 0 || codes.includes(error.code));
}
