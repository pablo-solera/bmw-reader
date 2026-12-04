import { ApplicationError, ConflictError, NotAvailableError, UpstreamError, type ApplicationErrorCode } from "@pablosla/core-reader/domain/errors";

/** The code of an application error, or INTERNAL_ERROR for anything else. */
export function errorCodeOf(error: unknown): ApplicationErrorCode {
  return error instanceof ApplicationError ? error.code : "INTERNAL_ERROR";
}

export class TypekeyOidFailuresError extends UpstreamError {
  constructor(message: string) {
    super(message);
    this.name = "TypekeyOidFailures";
  }
}

export class TypekeyCancelledByRequestError extends ConflictError {
  constructor(message: string) {
    super(message);
    this.name = "TypekeyCancelledByRequest";
  }
}

export const TYPEKEY_UNAVAILABLE_CODE = "CGWATB0085";
export const EMPTY_CATALOG_CODE = "EMPTY_CATALOG";

export class TypekeyUnavailableError extends NotAvailableError {
  readonly bmwCode = TYPEKEY_UNAVAILABLE_CODE;
  constructor(readonly typekey: string) {
    super(`Typekey ${typekey} no disponible en BMW Flat Rates (${TYPEKEY_UNAVAILABLE_CODE})`, { typekey, code: TYPEKEY_UNAVAILABLE_CODE });
    this.name = "TypekeyUnavailable";
  }
}

export type CatalogProblem = "not-a-list" | "empty" | "no-parts-groups" | "no-labour-entries";

export function emptyCatalogMessage(typekeys: string[]) {
  return typekeys.length === 1
    ? `Typekey ${typekeys[0]} no tiene entradas en el catálogo de BMW Flat Rates: no se extraerá ningún dato`
    : `Typekeys ${typekeys.join(", ")} no tienen entradas en el catálogo de BMW Flat Rates: no se extraerá ningún dato`;
}

/** BMW answered, but the catalogue has nothing to extract (an empty list, a 404 or an unexpected body). */
export class TypekeyCatalogEmptyError extends NotAvailableError {
  constructor(readonly typekey: string, readonly problem: CatalogProblem) {
    super(emptyCatalogMessage([typekey]), { typekey, code: EMPTY_CATALOG_CODE, reason: problem });
    this.name = "TypekeyCatalogEmpty";
  }
}
