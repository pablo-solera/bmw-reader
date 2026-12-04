import type { BmwLabourApi } from "../ports/bmw-labour-api.js";
import type { TypekeyArtifactStore } from "../ports/typekey-artifact-store.js";
import type { TypekeyProgressStore } from "../ports/typekey-progress-store.js";
import { parseExtractionManifest, type ExtractionManifest } from "@pablosla/core-reader/contract/manifest";
import { addCompletedRequest, buildTypekeyManifest, isEmptyMarker, markerLanguage, readStoredMarker } from "../../domain/labour/typekey-completion.js";
import { ConflictError } from "@pablosla/core-reader/domain/errors";
import { TypekeyCancelledByRequestError, TypekeyCatalogEmptyError, TypekeyOidFailuresError } from "../../domain/labour/errors.js";
import { catalogItems, catalogHgNumbers, catalogProblem, flatrateGroups, findAwSheetGroups } from "../bmw/parse.js";
import { normalizeModelSeries } from "../../domain/labour/series.js";
import { relativeTypekeyPath } from "../typekey-path.js";
import type { TypekeyExtractionInput, LabourState } from "../../domain/labour/labour-state.js";
import { flatRateFetchConcurrency, fetchAwSheetDetails, isUpstreamOutage, loadFlatRateGroups, processAwSheets } from "./aw-sheets.js";

// Re-exported for the callers and tests that have always imported them from here.
export { flatRateFetchConcurrency, fetchAwSheetDetails, isUpstreamOutage };

const dateStamp = (date = new Date()) => date.toISOString().slice(0, 10).replace(/-/g, "");

export type FetchTypekeyServices = TypekeyArtifactStore & {
  progressStore: TypekeyProgressStore;
  settings: { BMW_AW_SHEET_CONCURRENCY: number; API_LANGUAGE: string; BMW_5XX_RETRY_WINDOW_MS: number; BMW_RATE_LIMIT_PER_SEC: number };
};

export type TypekeyProgressEvent = { stage: string; completed: number; total: number; detail?: string; failed?: number; hgs?: number };
export type FetchTypekeyRequest = {
  client: BmwLabourApi;
  input: TypekeyExtractionInput;
  typekey: string;
  requestId: string;
  date?: Date;
  onProgress?: (event: TypekeyProgressEvent) => void | Promise<void>;
  resume?: boolean;
  shouldStop?: () => boolean;
  forceRestart?: boolean;
};

export function createFetchTypekey(services: FetchTypekeyServices) {
  return (request: FetchTypekeyRequest) => fetchTypekey({ ...request, services });
}
async function finalizeTypekeyProgress(
  completionKey: string,
  completion: ExtractionManifest,
  progressStore: TypekeyProgressStore,
  writeJson: (key: string, value: unknown) => Promise<void>,
) {
  await writeJson(completionKey, completion);
  await progressStore.clear(completion.path);
}
async function fetchTypekey({
  client,
  input,
  typekey,
  requestId,
  services,
  date = new Date(),
  onProgress,
  resume = false,
  shouldStop = () => false,
  forceRestart = false,
}: FetchTypekeyRequest & { services: FetchTypekeyServices }) {
  const { progressStore, settings } = services;
  const series = normalizeModelSeries(input.series ?? "");
  const relativeRoot = relativeTypekeyPath("BMW", input.manufacturer, series, input.family, dateStamp(date), typekey);
  const root = services.objectKey(...relativeRoot.split("/"));
  const completionKey = `${root}/${typekey}_completed.json`;
  let storedMarker = await services.getJsonIfExists<unknown>(completionKey);
  if (storedMarker !== undefined && isEmptyMarker(storedMarker)) {
    await services.deletePrefix(root);
    await progressStore.clear(relativeRoot);
    storedMarker = undefined;
  }
  const folderFiles = async () => (await services.listObjects(`${root}/`)).map(key => key.slice(root.length + 1));
  const requestLanguage = input.language ?? settings.API_LANGUAGE;
  const storedLanguage = storedMarker === undefined ? undefined : markerLanguage(storedMarker);
  if (storedLanguage && storedLanguage !== requestLanguage) {
    throw new ConflictError(`Typekey ${typekey} is already extracted for ${dateStamp(date)} in ${storedLanguage}; request ${requestLanguage} on another date or use the same language`, { typekey, date: dateStamp(date), extractedLanguage: storedLanguage, requestedLanguage: requestLanguage });
  }
  const storedVersion = storedMarker === undefined ? undefined : parseExtractionManifest(storedMarker);
  const completedMarker = storedMarker === undefined ? undefined : readStoredMarker(storedMarker, {
    manufacturer: input.manufacturer, series, model: input.model ?? "", family: input.family, typekey, date: dateStamp(date), path: relativeRoot,
    language: input.language ?? settings.API_LANGUAGE, requestId, axCode: input.axCode ?? null, edition: input.edition ?? null,
  }, storedVersion?.ok && storedVersion.version === 1 ? await folderFiles() : []);
  if (completedMarker) {
    const updated = addCompletedRequest(completedMarker, { requestId, axCode: input.axCode ?? null, edition: input.edition ?? null, at: new Date().toISOString(), reused: true });
    const upgraded = storedVersion?.ok === true && storedVersion.version === 1;
    if (updated !== completedMarker || upgraded) await services.putJsonCompact(completionKey, updated);
    await progressStore.clear(relativeRoot);
    const hgs = updated.counts?.hgs ?? 0;
    const awSheetOIDs = updated.counts?.awSheetOIDs ?? 0;
    return { typekey, root, relativeRoot, hgs, awSheetOIDs, completedAwSheetOIDs: awSheetOIDs, remainingAwSheetOIDs: 0, failedOids: {}, requestId };
  }
  const cancellationMarker = await progressStore.cancellationMarker(relativeRoot);
  if (cancellationMarker) {
    if (!forceRestart && cancellationMarker.cancelledByRequestId === requestId) {
      throw new TypekeyCancelledByRequestError(`${cancellationMarker.message}. Submit a new POST /labours request to retry this typekey.`);
    }
    await services.deletePrefix(root);
    await progressStore.clear(relativeRoot);
  }
  const progress = await progressStore.initialize(relativeRoot, { requestId, axCode: input.axCode, edition: input.edition, language: requestLanguage, forceRestart });
  // Progress saved by earlier versions holds a flag ("0"/"1") where the language should be: only a real language counts.
  if (/^[A-Za-z]{2}(-[A-Za-z]{2})?$/.test(progress.language ?? "") && progress.language !== requestLanguage) {
    throw new ConflictError(`Typekey ${typekey} has a partial extraction in ${progress.language}; finish it in that language before requesting ${requestLanguage}`, { typekey, extractedLanguage: progress.language, requestedLanguage: requestLanguage });
  }
  const canResume = resume;
  let rawCatalog: unknown;
  let catalogNeedsWrite = false;
  if (canResume) {
    rawCatalog = await services.getJsonIfExists<unknown>(`${root}/${typekey}_catalog.json`);
    if (rawCatalog === undefined || catalogProblem(rawCatalog)) { rawCatalog = await client.catalog(typekey); catalogNeedsWrite = true; }
  } else { rawCatalog = await client.catalog(typekey); catalogNeedsWrite = true; }
  const problem = catalogProblem(rawCatalog);
  if (problem) throw new TypekeyCatalogEmptyError(typekey, problem);
  const catalog = catalogItems(rawCatalog);
  if (catalogNeedsWrite) await services.putJson(`${root}/${typekey}_catalog.json`, rawCatalog);
  const hgs = catalogHgNumbers(catalog);
  await onProgress?.({ stage: "catalog", completed: 1, total: 1, detail: `${hgs.length} HG groups found`, hgs: hgs.length });
  const groupsByHg = await loadFlatRateGroups(client, typekey, hgs, root, canResume, services, onProgress);
  const awSheets = findAwSheetGroups(groupsByHg);
  if (awSheets.size === 0) throw new TypekeyCatalogEmptyError(typekey, "no-labour-entries");
  const generatedManifest = Object.fromEntries([...awSheets].map(([oid, groups]) => [oid, { groups: [...groups] }]));
  const storedManifest = await services.getJsonIfExists<Record<string, { groups: string[] }>>(`${root}/${typekey}_awSheetOIDsAndGroups.json`);
  if (!storedManifest) await services.putJson(`${root}/${typekey}_awSheetOIDsAndGroups.json`, generatedManifest);
  const outcome = await processAwSheets({ client, typekey, requestId, root, relativeRoot, hgs: hgs.length, awSheets, canResume, services, onProgress, shouldStop });
  if (outcome.paused) return outcome;
  const completedCount = outcome.completedAwSheetOIDs;
  if (completedCount === awSheets.size) {
    const completedAt = new Date().toISOString();
    const currentMeta = await progressStore.metadata(relativeRoot);
    const completionBase = buildTypekeyManifest({
      manufacturer: input.manufacturer, group: "BMW", path: relativeRoot, series, model: input.model ?? "", family: input.family, typekey, date: dateStamp(date),
      hgs: hgs.length, awSheetOIDs: awSheets.size, inklusivPositionenFiles: currentMeta.inklusivPositionenFiles, umfasstTexteFiles: currentMeta.umfasstTexteFiles,
      startedAt: currentMeta.startedAt, completedAt, language: currentMeta.language, requestId: currentMeta.requestId, axCode: currentMeta.axCode, edition: currentMeta.edition,
      requests: [], files: (await services.listObjects(`${root}/`)).map(key => key.slice(root.length + 1)),
    });
    const completion = addCompletedRequest(completionBase, { requestId, axCode: input.axCode ?? null, edition: input.edition ?? null, at: completedAt, reused: false });
  await finalizeTypekeyProgress(completionKey, completion, progressStore, services.putJsonCompact);
  }
  return outcome;
}
