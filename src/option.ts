export interface Some<T> {
  readonly _tag: 'Some';
  readonly value: T;
}

export interface None {
  readonly _tag: 'None';
}

export type Option<T> = Some<T> | None;

export const none: None = Object.freeze({ _tag: 'None' });

export function some<T>(value: T): Some<T> {
  return Object.freeze({ _tag: 'Some', value });
}
