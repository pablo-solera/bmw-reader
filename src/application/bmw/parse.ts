import type { CatalogProblem } from "../../domain/labour/errors.js";
export type CatalogEntry = { id: string; number: string; text: string; entries?: CatalogEntry[] };
export type Flatrate = { awSheetOID?: string };
export type FlatrateGroup = {
  catalogPaths?: string[];
  containsValidityExpression?: boolean;
  flatrates?: Flatrate[];
  klammerText?: string;
  lackFlaeche?: number;
  lackStufe?: number;
  orderNumber?: string;
  rubrikText?: string;
  solrId?: string;
  sonderAw?: boolean;
  text?: string;
  valid?: boolean;
};

export function catalogItems(value: unknown): CatalogEntry[] {
  if (!Array.isArray(value)) return [];
  return value.filter((item): item is CatalogEntry => !!item && typeof item === "object" && !Array.isArray(item));
}

export function catalogHgNumbers(catalog: CatalogEntry[]): string[] {
  return [...new Set(catalog.flatMap(item => {
    const number: unknown = item.number;
    if (typeof number !== "string" && typeof number !== "number") return [];
    const hg = String(number);
    return /^[A-Za-z0-9_-]+$/.test(hg) ? [hg] : [];
  }))];
}

/** Why a catalogue gives nothing to extract, or undefined when it has at least one valid parts group. */
export function catalogProblem(value: unknown): CatalogProblem | undefined {
  if (!Array.isArray(value)) return "not-a-list";
  if (value.length === 0) return "empty";
  return catalogHgNumbers(catalogItems(value)).length ? undefined : "no-parts-groups";
}

export function flatrateGroups(value: unknown): FlatrateGroup[] {
  if (!value || typeof value !== "object") return [];
  const groups = (value as { flatrateGroups?: unknown }).flatrateGroups;
  return Array.isArray(groups) ? groups.filter((group): group is FlatrateGroup => !!group && typeof group === "object" && !Array.isArray(group)) : [];
}

export function findAwSheetGroups(groupsByHg: Map<string, FlatrateGroup[]>) {
  const result = new Map<string, Set<string>>();
  for (const [hg, groups] of groupsByHg) for (const group of groups) for (const rate of group.flatrates ?? []) {
    if (!rate || typeof rate !== "object" || typeof rate.awSheetOID !== "string" || !/^[A-Za-z0-9_-]+$/.test(rate.awSheetOID)) continue;
    const hgs = result.get(rate.awSheetOID) ?? new Set<string>();
    hgs.add(hg);
    result.set(rate.awSheetOID, hgs);
  }
  return result;
}
