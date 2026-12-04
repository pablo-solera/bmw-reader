import { NotAvailableError } from "@pablosla/core-reader/domain/errors";
import type { CatalogCache } from "../ports/catalog-cache.js";
import { catalogProblem } from "../bmw/parse.js";
import { EMPTY_CATALOG_CODE, TYPEKEY_UNAVAILABLE_CODE, TypekeyUnavailableError, emptyCatalogMessage } from "../../domain/labour/errors.js";
import { mapConcurrent } from "@pablosla/core-reader/shared/concurrency";

export type TypekeyAvailability = "available" | "unavailable" | "unknown";
export type TypekeyAvailabilityReason = typeof TYPEKEY_UNAVAILABLE_CODE | typeof EMPTY_CATALOG_CODE;
export type TypekeyInspection = { status: TypekeyAvailability; reason?: TypekeyAvailabilityReason };

export type TypekeyAvailabilityDependencies = {
  cache: CatalogCache;
  fetchCatalog(typekey: string, language: string): Promise<unknown>;
};

/** Availability plus why a typekey is unavailable: BMW refuses it, or its catalogue has no entries to extract. */
export async function inspectTypekeyAvailability(typekey: string, language: string, dependencies: TypekeyAvailabilityDependencies): Promise<TypekeyInspection> {
  const { cache } = dependencies;
  try {
    if (await cache.isUnavailable(typekey, language)) return { status: "unavailable", reason: TYPEKEY_UNAVAILABLE_CODE };
    const cached = await cache.getCatalog(typekey, language);
    if (cached !== undefined && !catalogProblem(cached)) return { status: "available" };
  } catch { /* the cache is an optimisation; fall through to BMW */ }
  try {
    const catalog = await dependencies.fetchCatalog(typekey, language);
    if (catalogProblem(catalog)) return { status: "unavailable", reason: EMPTY_CATALOG_CODE };
    await cache.setCatalog(typekey, language, catalog).catch(() => undefined);
    return { status: "available" };
  } catch (error) {
    if (error instanceof TypekeyUnavailableError) {
      await cache.markUnavailable(typekey, language).catch(() => undefined);
      return { status: "unavailable", reason: TYPEKEY_UNAVAILABLE_CODE };
    }
    return { status: "unknown" };
  }
}

export async function checkTypekeyAvailability(typekey: string, language: string, dependencies: TypekeyAvailabilityDependencies): Promise<TypekeyAvailability> {
  return (await inspectTypekeyAvailability(typekey, language, dependencies)).status;
}

function unavailableTypekeysMessage(typekeys: string[]) {
  return typekeys.length === 1
    ? `Typekey ${typekeys[0]} no disponible en BMW Flat Rates (${TYPEKEY_UNAVAILABLE_CODE})`
    : `Typekeys ${typekeys.join(", ")} no disponibles en BMW Flat Rates (${TYPEKEY_UNAVAILABLE_CODE})`;
}

export async function assertTypekeysAvailable(typekeys: string[], language: string, dependencies: TypekeyAvailabilityDependencies, concurrency = 3) {
  const unique = [...new Set(typekeys)];
  const results = await mapConcurrent(unique, concurrency, async typekey => ({ typekey, ...await inspectTypekeyAvailability(typekey, language, dependencies) }));
  const refused = results.filter(item => item.reason === TYPEKEY_UNAVAILABLE_CODE).map(item => item.typekey);
  const empty = results.filter(item => item.reason === EMPTY_CATALOG_CODE).map(item => item.typekey);
  if (!refused.length && !empty.length) return;
  const message = [refused.length ? unavailableTypekeysMessage(refused) : "", empty.length ? emptyCatalogMessage(empty) : ""].filter(Boolean).join(". ");
  throw new NotAvailableError(message, {
    typekeys: [...refused.map(typekey => ({ typekey, code: TYPEKEY_UNAVAILABLE_CODE })), ...empty.map(typekey => ({ typekey, code: EMPTY_CATALOG_CODE }))],
  });
}
