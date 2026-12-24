export interface MemoryAccounting<Value> {
  valueBytes(value: Value): number;
  rowBytes(row: readonly Value[]): number;
  exceeded(limit: number, actual: number, operator: string): Error;
}

export class WorkingMemory<Value> {
  readonly #limit: number;
  #bytes = 0;
  #peakBytes = 0;

  constructor(limit: number, readonly accounting: MemoryAccounting<Value>) {
    if (!Number.isSafeInteger(limit) || limit < 0) throw new RangeError('Invalid working memory limit');
    this.#limit = limit;
  }

  get peakBytes(): number {
    return this.#peakBytes;
  }

  get availableBytes(): number {
    return this.#limit - this.#bytes;
  }

  adjust(bytes: number, operator: string): void {
    if (!Number.isSafeInteger(bytes)) {
      throw new RangeError('Working memory adjustment must be a safe integer');
    }
    const actual = this.#bytes + bytes;
    if (actual < 0) {
      throw new RangeError('Working memory usage cannot be negative');
    }
    if (actual > this.#limit) {
      throw this.accounting.exceeded(this.#limit, actual, operator);
    }
    this.#bytes = actual;
    this.#peakBytes = Math.max(this.#peakBytes, actual);
  }

  reserve(operator: string): MemoryReservation<Value> {
    return new MemoryReservation(this, operator);
  }
}

export class MemoryReservation<Value> {
  readonly #budget: WorkingMemory<Value>;
  readonly #operator: string;
  #bytes = 0;

  constructor(budget: WorkingMemory<Value>, operator: string) {
    this.#budget = budget;
    this.#operator = operator;
  }

  adjust(bytes: number): void {
    const actual = this.#bytes + bytes;
    if (!Number.isSafeInteger(actual) || actual < 0) {
      throw new RangeError('Memory reservation usage cannot be negative');
    }
    this.#budget.adjust(bytes, this.#operator);
    this.#bytes = actual;
  }

  row(row: readonly Value[], overhead: number): void {
    this.adjust(this.#budget.accounting.rowBytes(row) + overhead);
  }

  tryRow(row: readonly Value[], overhead: number): boolean {
    const bytes = this.#budget.accounting.rowBytes(row) + overhead;
    if (bytes > this.#budget.availableBytes) return false;
    this.adjust(bytes);
    return true;
  }

  value(value: Value, overhead: number): void {
    this.adjust(this.#budget.accounting.valueBytes(value) + overhead);
  }

  tryValue(value: Value, overhead: number): boolean {
    const bytes = this.#budget.accounting.valueBytes(value) + overhead;
    if (bytes > this.#budget.availableBytes) return false;
    this.adjust(bytes);
    return true;
  }

  release(): void {
    this.adjust(-this.#bytes);
  }
}

