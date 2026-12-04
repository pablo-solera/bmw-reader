import { buildExtractionManifest, manifestFileName, parseExtractionManifest, type ExtractionManifest, type ManifestFile } from "@pablosla/core-reader/contract/manifest";

export type TypekeyCompletedRequest = { requestId: string; axCode: string | null; edition: string | null; at: string; reused: boolean };

/** BMW-specific content of the manifest `details`. */
export type TypekeyManifestDetails = {
  group: string;
  series: string;
  family: string;
  model: string;
  typekey: string;
  hgs: number;
  awSheetOIDs: number;
  inklusivPositionenFiles: number;
  umfasstTexteFiles: number;
  requests: TypekeyCompletedRequest[];
};

export type TypekeyManifestInput = {
  manufacturer: string;
  group: string;
  path: string;
  series: string;
  family: string;
  model: string;
  typekey: string;
  date: string;
  hgs: number;
  awSheetOIDs: number;
  inklusivPositionenFiles: number;
  umfasstTexteFiles: number;
  startedAt: string;
  completedAt: string;
  language?: string | null;
  requestId: string;
  axCode?: string | null;
  edition?: string | null;
  requests: TypekeyCompletedRequest[];
  /** Keys relative to the typekey folder, exactly as stored. */
  files: string[];
};

const typekeyManifestName = (typekey: string) => manifestFileName(typekey);

/** Maps a stored file (relative to the typekey folder) to its manifest role. */
function classifyTypekeyFile(typekey: string, name: string): ManifestFile {
  if (name === `${typekey}_catalog.json`) return { name, role: "catalog" };
  if (name === `${typekey}_awSheetOIDsAndGroups.json`) return { name, role: "awSheetOIDsAndGroups" };
  const nested = /^([^/]+)\/([^/]+)$/.exec(name);
  if (nested) {
    const [, hg, file] = nested as unknown as [string, string, string];
    if (file === `${typekey}_${hg}.json`) return { name, role: "hg", unit: hg };
    const inklusiv = /^(.+)_inklusivpositionen\.json$/.exec(file);
    if (inklusiv) return { name, role: "inklusivPositionen", unit: inklusiv[1]! };
    const umfasst = /^(.+)_umfassttexte\.json$/.exec(file);
    if (umfasst) return { name, role: "umfasstTexte", unit: umfasst[1]! };
  }
  return { name, role: "other" };
}

function validDate(value: string | undefined, fallback: string) {
  return value && Number.isFinite(Date.parse(value)) ? new Date(value).toISOString() : fallback;
}

export function buildTypekeyManifest(input: TypekeyManifestInput): ExtractionManifest {
  const completedAt = validDate(input.completedAt, new Date().toISOString());
  const startedAt = validDate(input.startedAt, completedAt);
  const files = [...new Set(input.files)].filter(name => name !== typekeyManifestName(input.typekey)).sort().map(name => classifyTypekeyFile(input.typekey, name));
  const details: TypekeyManifestDetails = {
    group: input.group, series: input.series, family: input.family, model: input.model, typekey: input.typekey,
    hgs: input.hgs, awSheetOIDs: input.awSheetOIDs, inklusivPositionenFiles: input.inklusivPositionenFiles, umfasstTexteFiles: input.umfasstTexteFiles,
    requests: input.requests,
  };
  return buildExtractionManifest({
    schemaVersion: 2,
    manufacturer: input.manufacturer,
    resource: "labour",
    unit: input.typekey,
    path: input.path,
    date: input.date,
    requestId: input.requestId,
    ...(input.axCode ? { axCode: input.axCode } : {}),
    ...(input.edition ? { edition: input.edition } : {}),
    ...(input.language ? { language: input.language } : {}),
    dataVersion: null,
    startedAt,
    completedAt,
    durationMs: Math.max(0, Date.parse(completedAt) - Date.parse(startedAt)),
    files,
    counts: { hgs: input.hgs, awSheetOIDs: input.awSheetOIDs, inklusivPositionenFiles: input.inklusivPositionenFiles, umfasstTexteFiles: input.umfasstTexteFiles, files: files.length },
    details,
  });
}

/** A marker that says 0 groups or 0 sheets: written by an earlier version when BMW had nothing to extract. It must never be reused. */
export function isEmptyMarker(raw: unknown): boolean {
  const parsed = parseExtractionManifest(raw);
  if (!parsed.ok) return false;
  const counts = (parsed.version === 2 ? parsed.manifest.counts : parsed.manifest) as Record<string, unknown> | undefined;
  return counts?.hgs === 0 || counts?.awSheetOIDs === 0;
}

/** The language a stored marker was extracted in, when it records one. */
export function markerLanguage(raw: unknown): string | undefined {
  const parsed = parseExtractionManifest(raw);
  if (!parsed.ok) return undefined;
  const language = (parsed.manifest as { language?: unknown }).language;
  return typeof language === "string" && language ? language : undefined;
}

export function manifestRequests(manifest: ExtractionManifest): TypekeyCompletedRequest[] {
  const requests = (manifest.details as { requests?: unknown } | undefined)?.requests;
  return Array.isArray(requests) ? requests as TypekeyCompletedRequest[] : [];
}

export function addCompletedRequest(manifest: ExtractionManifest, request: TypekeyCompletedRequest): ExtractionManifest {
  const requests = manifestRequests(manifest);
  if (requests.some(existing => existing.requestId === request.requestId)) return manifest;
  return { ...manifest, details: { ...manifest.details, requests: [...requests, request] } };
}

type MarkerDefaults = { manufacturer: string; series: string; model: string; family: string; typekey: string; date: string; path: string; language: string; requestId: string; axCode: string | null; edition: string | null };

/**
 * Reads a stored completion marker. Version 2 is returned as is; a version 1 marker (written before the manifest existed)
 * is upgraded in memory, taking the file list from what is stored in the folder.
 */
export function readStoredMarker(raw: unknown, defaults: MarkerDefaults, files: string[]): ExtractionManifest | undefined {
  const parsed = parseExtractionManifest(raw);
  if (!parsed.ok) return undefined;
  if (parsed.version === 2) return parsed.manifest;
  const legacy = parsed.manifest as Record<string, unknown>;
  const text = (value: unknown, fallback: string) => typeof value === "string" ? value : fallback;
  const nullable = (value: unknown, fallback: string | null) => typeof value === "string" ? value : value === null ? null : fallback;
  const count = (value: unknown) => typeof value === "number" && Number.isFinite(value) ? value : 0;
  const completedAt = text(legacy.completedAt, new Date().toISOString());
  return buildTypekeyManifest({
    manufacturer: text(legacy.manufacturer, defaults.manufacturer),
    group: text(legacy.group, "BMW"),
    path: text(legacy.path, defaults.path),
    series: text(legacy.series, defaults.series),
    family: text(legacy.family, defaults.family),
    model: text(legacy.model, defaults.model),
    typekey: text(legacy.typekey, defaults.typekey),
    date: text(legacy.date, defaults.date),
    hgs: count(legacy.hgs),
    awSheetOIDs: count(legacy.awSheetOIDs),
    inklusivPositionenFiles: count(legacy.inklusivPositionenFiles),
    umfasstTexteFiles: count(legacy.umfasstTexteFiles),
    startedAt: text(legacy.startedAt, completedAt),
    completedAt,
    language: text(legacy.language, defaults.language),
    requestId: text(legacy.requestId, defaults.requestId),
    axCode: nullable(legacy.axCode, defaults.axCode),
    edition: nullable(legacy.edition, defaults.edition),
    requests: Array.isArray(legacy.requests) ? legacy.requests as TypekeyCompletedRequest[] : [],
    files,
  });
}
