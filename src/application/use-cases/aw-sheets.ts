import type { BmwLabourApi } from "../ports/bmw-labour-api.js";
import { mapConcurrent } from "@pablosla/core-reader/shared/concurrency";
import { TypekeyOidFailuresError } from "../../domain/labour/errors.js";
import { flatrateGroups } from "../bmw/parse.js";
import type { FetchTypekeyServices, TypekeyProgressEvent } from "./fetch-typekey.js";

const arrayValue = (value: unknown): unknown[] => Array.isArray(value) ? value : [];

/** How many flat-rate requests run at once: as many as the shared limiter lets through per second. */
export function flatRateFetchConcurrency(rateLimitPerSecond: number): number {
  return Math.max(1, rateLimitPerSecond);
}

export function isUpstreamOutage(outcomes: boolean[], threshold = 3) {
  return outcomes.slice(-threshold).length === threshold && outcomes.slice(-threshold).every(success => !success);
}

type AwSheetClient = Pick<BmwLabourApi, "inklusivPositionen" | "umfasstTexte">;

export async function fetchAwSheetDetails(
  client: AwSheetClient,
  typekey: string,
  oid: string,
  groups: Set<string>,
  root: string,
  writeJson: (key: string, value: unknown) => Promise<void>,
  concurrency: number,
) {
  const [inclusive, surrounding] = await Promise.all([
    client.inklusivPositionen(typekey, oid),
    client.umfasstTexte(typekey, oid),
  ]);
  const writes = [...[...groups].flatMap(hg => [
    ...(arrayValue(inclusive).length ? [{ key: `${root}/${hg}/${oid}_inklusivpositionen.json`, payload: inclusive }] : []),
    ...(arrayValue(surrounding).length ? [{ key: `${root}/${hg}/${oid}_umfassttexte.json`, payload: surrounding }] : []),
  ])];
  await mapConcurrent(writes, Math.max(1, concurrency * 2), write => writeJson(write.key, write.payload));
  return { inclusiveCount: arrayValue(inclusive).length, umfasstCount: arrayValue(surrounding).length, inclusive, surrounding };
}

export async function loadFlatRateGroups(
  client: BmwLabourApi,
  typekey: string,
  hgs: string[],
  root: string,
  canResume: boolean,
  services: FetchTypekeyServices,
  onProgress?: (event: TypekeyProgressEvent) => void | Promise<void>,
) {
  const groupsByHg = new Map<string, ReturnType<typeof flatrateGroups>>();
  const { settings } = services;
  if (canResume) {
    let loaded = 0;
    const loadedRows = await mapConcurrent(hgs, 8, async hg => {
      const key = `${root}/${hg}/${typekey}_${hg}.json`;
      const raw = await services.getJsonIfExists<unknown>(key);
      if (raw !== undefined) loaded++;
      return { hg, raw };
    });
    for (const { hg, raw } of loadedRows) if (raw !== undefined) groupsByHg.set(hg, flatrateGroups(raw));
    await onProgress?.({ stage: "flat-rates-cache", completed: loaded, total: hgs.length });
    const missingHgs = loadedRows.filter(row => row.raw === undefined).map(row => row.hg);
    let completed = 0;
    await mapConcurrent(missingHgs, flatRateFetchConcurrency(settings.BMW_RATE_LIMIT_PER_SEC), async hg => {
      const raw = await client.flatRates(typekey, hg);
      await services.putJson(`${root}/${hg}/${typekey}_${hg}.json`, raw);
      groupsByHg.set(hg, flatrateGroups(raw));
      completed++;
      await onProgress?.({ stage: "flat-rates", completed, total: missingHgs.length, detail: hg });
    });
    return groupsByHg;
  }

  let completed = 0;
  await mapConcurrent(hgs, flatRateFetchConcurrency(settings.BMW_RATE_LIMIT_PER_SEC), async hg => {
    const raw = await client.flatRates(typekey, hg);
    groupsByHg.set(hg, flatrateGroups(raw));
    await services.putJson(`${root}/${hg}/${typekey}_${hg}.json`, raw);
    completed++;
    await onProgress?.({ stage: "flat-rates", completed, total: hgs.length, detail: hg });
  });
  return groupsByHg;
}

export async function processAwSheets(options: {
  client: BmwLabourApi;
  typekey: string;
  requestId: string;
  root: string;
  relativeRoot: string;
  hgs: number;
  awSheets: Map<string, Set<string>>;
  canResume: boolean;
  services: FetchTypekeyServices;
  onProgress?: (event: TypekeyProgressEvent) => void | Promise<void>;
  shouldStop: () => boolean;
}) {
  const { client, typekey, requestId, root, relativeRoot, hgs, awSheets, canResume, services, onProgress, shouldStop } = options;
  const { progressStore, settings } = services;
  const completedOids = new Set<string>(canResume ? await progressStore.completed(relativeRoot) : []);
  const failedOids = new Map<string, string>(Object.entries(await progressStore.failures(relativeRoot)));
  for (const oid of completedOids) if (!awSheets.has(oid)) completedOids.delete(oid);
  let processedThisBatch = 0;
  let outageDetected = false;
  const settledResults: boolean[] = [];

  await onProgress?.({ stage: "aw-sheet-details", completed: completedOids.size, total: awSheets.size, failed: failedOids.size, hgs });
  const runOid = async ([oid, groups]: [string, Set<string>], retry = false) => {
    if (shouldStop()) return;
    try {
      const details = await fetchAwSheetDetails(client, typekey, oid, groups, root, services.putJson, settings.BMW_AW_SHEET_CONCURRENCY);
      const inclusiveFiles = details.inclusiveCount ? groups.size : 0;
      const umfasstFiles = details.umfasstCount ? groups.size : 0;
      await progressStore.recordCompleted(relativeRoot, oid, inclusiveFiles, umfasstFiles);
      completedOids.add(oid);
      failedOids.delete(oid);
      if (!retry) settledResults.push(true);
    } catch (error) {
      if (!(error instanceof Error && "retryWindowExhausted" in error && error.retryWindowExhausted === true)) throw error;
      failedOids.set(oid, error.message);
      await progressStore.recordFailed(relativeRoot, oid, error.message);
      settledResults.push(false);
      if (settledResults.length > 3) settledResults.shift();
      const recent = settledResults.slice(-3);
      outageDetected = isUpstreamOutage(recent);
      console.error(JSON.stringify({ event: "typekey_oid_deferred", requestId, typekey, oid, consecutiveFailures: recent.filter(success => !success).length, error: error.message }));
    } finally {
      processedThisBatch++;
      if (processedThisBatch >= 25 || shouldStop() || outageDetected) {
        processedThisBatch = 0;
        await onProgress?.({ stage: "aw-sheet-details", completed: completedOids.size, total: awSheets.size, failed: failedOids.size, hgs });
      }
    }
  };
  await mapConcurrent([...awSheets.entries()].filter(([oid]) => !completedOids.has(oid)), settings.BMW_AW_SHEET_CONCURRENCY, item => runOid(item), () => !shouldStop() && !outageDetected);
  if (processedThisBatch > 0) {
    processedThisBatch = 0;
    await onProgress?.({ stage: "aw-sheet-details", completed: completedOids.size, total: awSheets.size, failed: failedOids.size, hgs });
  }
  if (failedOids.size && !outageDetected && !shouldStop()) {
    const retryRows = [...failedOids.keys()].flatMap(oid => awSheets.has(oid) ? [[oid, awSheets.get(oid)!] as [string, Set<string>]] : []);
    await mapConcurrent(retryRows, settings.BMW_AW_SHEET_CONCURRENCY, async item => {
      const oid = item[0];
      failedOids.delete(oid);
      try { await runOid(item, true); }
      catch (error) { failedOids.set(oid, error instanceof Error ? error.message : String(error)); }
    }, () => !shouldStop() && !outageDetected);
  }
  if (outageDetected) {
    throw new TypekeyOidFailuresError(`BMW appears unavailable after 3 consecutive OID failures for typekey ${typekey}; checkpoint saved`);
  }
  const completedAwSheetOIDs = completedOids.size;
  const result = {
    typekey,
    root,
    relativeRoot,
    hgs,
    awSheetOIDs: awSheets.size,
    completedAwSheetOIDs,
    remainingAwSheetOIDs: awSheets.size - completedAwSheetOIDs,
    failedOids: Object.fromEntries(failedOids),
    requestId,
    paused: false,
  };
  if (shouldStop()) return { ...result, paused: true };
  if (failedOids.size) {
    throw new TypekeyOidFailuresError(`Typekey ${typekey} still has failed OIDs: ${[...failedOids.entries()].map(([oid, message]) => `${oid} (${message})`).join("; ")}`);
  }
  return result;
}

