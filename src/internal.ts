/** @internal */
export const INTERNAL_FACTORY_TOKEN = Symbol('Spark internal factory');

/** @internal */
export function isInternalFactoryToken(token: unknown): boolean {
  return token === INTERNAL_FACTORY_TOKEN;
}
