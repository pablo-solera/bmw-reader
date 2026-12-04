import { afterEach, describe, expect, test, spyOn } from "bun:test";
import { TokenError } from "@pablosla/core-reader/infrastructure/auth/token-pool";
import { BmwClient, type BmwClientOptions } from "../src/infrastructure/bmw/client.js";
import { createFetchTypekey, flatRateFetchConcurrency, type FetchTypekeyServices } from "../src/application/use-cases/fetch-typekey.js";
import { createBmwRateLimiter } from "../src/infrastructure/bmw/rate-limit.js";
import { loadConfig } from "../src/config.js";
import type { TypekeyProgressStore } from "../src/application/ports/typekey-progress-store.js";
import type { TypekeyExtractionInput } from "../src/domain/labour/labour-state.js";
import { buildExtractionManifest, parseExtractionManifest } from "@pablosla/core-reader/contract/manifest";
import { TypekeyCatalogEmptyError, errorCodeOf } from "../src/domain/labour/errors.js";
import { isUnrecoverableTypekeyFailure } from "../src/application/use-cases/process-labour-typekey.js";
import { mapConcurrent } from "@pablosla/core-reader/shared/concurrency";

const originalFetch = globalThis.fetch;

afterEach(() => {
  globalThis.fetch = originalFetch;
});

describe("BMW HTTP client and shared limiter", () => {
  function client(options: { onRateLimitChange?: BmwClientOptions["onRateLimitChange"]; getAccessToken?: () => Promise<string>; renewAccessToken?: (rejected?: string) => Promise<string>; retryWindowMs?: string; rateLimitWindowMs?: string } = {}) {
    const env = {
      BMW_API_CLIENT_ID: "test-client",
      BMW_API_CLIENT_SECRET: "test-secret",
    };
    const settings = loadConfig({ ...env, BMW_API_TIMEOUT_MS: "500", BMW_5XX_RETRY_WINDOW_MS: options.retryWindowMs ?? "1", ...(options.rateLimitWindowMs ? { BMW_RATE_LIMIT_RETRY_WINDOW_MS: options.rateLimitWindowMs } : {}) });
    let token = "token-one";
    const tokenProvider = {
      getAccessToken: options.getAccessToken ?? (async () => token),
      renewAccessToken: options.renewAccessToken ?? (async (rejected?: string) => { expect(rejected).toBe("token-one"); token = "token-two"; return token; }),
    };
    const limiter = {
      acquire: async () => undefined,
      report429: async () => ({ waitMs: 0, count: 1 }),
    };
    return new BmwClient({ settings, language: "en-GB", onRateLimitChange: options.onRateLimitChange, tokenProvider: tokenProvider as never, rateLimiter: limiter });
  }

  test("sends typeCode and maps BMW 404 to an empty collection", async () => {
    const request = spyOn(globalThis, "fetch").mockResolvedValue(new Response("not found", { status: 404 }));
    expect(await client().catalog("21EH")).toEqual([]);
    const [url, init] = request.mock.calls[0]!;
    expect(new URL(String(url)).searchParams.get("typeCode")).toBe("21EH");
    expect(new URL(String(url)).searchParams.get("language")).toBe("en-GB");
    expect((init?.headers as Record<string, string>).Authorization).toBe("Bearer token-one");
  });

  test("retries a transient token failure inside the retry window instead of failing the attempt", async () => {
    let calls = 0;
    spyOn(globalThis, "fetch").mockResolvedValue(new Response(JSON.stringify([{ number: "001" }]), { status: 200 }));
    const result = await client({ retryWindowMs: "60000", getAccessToken: async () => {
      if (++calls < 3) throw new TokenError("BMW token endpoint returned HTTP 503: unavailable", 503);
      return "token-one";
    } }).catalog("11EH");
    expect(result).toEqual([{ number: "001" }]);
    expect(calls).toBe(3);
  });

  test("does not retry rejected credentials and reports an exhausted window for a token outage", async () => {
    let calls = 0;
    await expect(client({ getAccessToken: async () => { calls++; throw new TokenError("BMW token endpoint returned HTTP 401: invalid_client", 401); } }).catalog("11EH")).rejects.toMatchObject({ name: "TokenError", status: 401 });
    expect(calls).toBe(1);
    await expect(client({ getAccessToken: async () => { throw new TokenError("BMW token request failed: network", undefined); } }).catalog("11EH")).rejects.toMatchObject({ retryWindowExhausted: true });
  });

  test("renews once after 401 and retries with the refreshed token", async () => {
    const seenTokens: string[] = [];
    const request = spyOn(globalThis, "fetch").mockImplementation((async (_input, init) => {
      seenTokens.push((init?.headers as Record<string, string>).Authorization);
      return seenTokens.length === 1
        ? new Response(null, { status: 401 })
        : new Response(JSON.stringify([{ number: "001" }]), { status: 200, headers: { "content-type": "application/json" } });
    }) as typeof fetch);
    expect(await client().catalog("11EH")).toEqual([{ number: "001" }]);
    expect(request).toHaveBeenCalledTimes(2);
    expect(seenTokens).toEqual(["Bearer token-one", "Bearer token-two"]);
  });

  test("a 429 that keeps coming back ends as an exhausted window instead of holding the job forever", async () => {
    const request = spyOn(globalThis, "fetch").mockResolvedValue(new Response("slow down", { status: 429 }));
    const error = await client({ rateLimitWindowMs: "20" }).catalog("11EH").catch(value => value);
    expect(error).toMatchObject({ name: "BmwApiError", status: 429, retryWindowExhausted: true, code: "UPSTREAM_ERROR" });
    expect(request.mock.calls.length).toBeGreaterThanOrEqual(2);
  });

  test("a request timeout (408) is retried like a gateway error", async () => {
    let calls = 0;
    spyOn(globalThis, "fetch").mockImplementation((async () => ++calls === 1 ? new Response("timeout", { status: 408 }) : new Response(JSON.stringify([{ number: "001" }]), { status: 200 })) as unknown as typeof fetch);
    expect(await client({ retryWindowMs: "60000" }).catalog("11EH")).toEqual([{ number: "001" }]);
    expect(calls).toBe(2);
  });

  test("a transient failure while renewing the token after a 401 is retried inside the window", async () => {
    let renewals = 0;
    let calls = 0;
    spyOn(globalThis, "fetch").mockImplementation((async () => ++calls === 1 ? new Response(null, { status: 401 }) : new Response(JSON.stringify([{ number: "001" }]), { status: 200 })) as unknown as typeof fetch);
    const result = await client({ retryWindowMs: "60000", renewAccessToken: async () => { if (++renewals === 1) throw new TokenError("BMW token request failed: network", undefined); return "token-two"; } }).catalog("11EH");
    expect(result).toEqual([{ number: "001" }]);
    expect(renewals).toBe(1);
  });

  test("marks a 5xx retry window as exhausted for the job policy", async () => {
    const request = spyOn(globalThis, "fetch").mockResolvedValue(new Response("upstream down", { status: 502 }));
    await expect(client().catalog("11EH")).rejects.toMatchObject({ name: "BmwApiError", retryWindowExhausted: true });
    expect(request).toHaveBeenCalledTimes(1);
  });

  test("uses Redis Lua for shared rate reservations and 429 cooldown reporting", async () => {
    const calls: Array<{ script: string; keys: string[]; args: Array<string | number> }> = [];
    let acquireResults = [5, 0];
    const redis = {
      async eval(script: string, keyCount: number, ...args: Array<string | number>) {
        calls.push({ script, keys: args.slice(0, keyCount).map(String), args: args.slice(keyCount) });
        if (keyCount === 6) return acquireResults.shift() ?? 0;
        if (keyCount === 3) return [500, 2, 1];
        return 1;
      },
    };
    const limiter = createBmwRateLimiter(redis, { BMW_RATE_LIMIT_PER_SEC: 3, BMW_RATE_LIMIT_MAX_COOLDOWN_MS: 1800000, BMW_RATE_LIMIT_MIN_TIME_MS: 25 });
    await limiter.acquire(undefined, "interactive");
    expect(calls.slice(0, 2).every(call => call.keys[0] === "bmw-reader:rate:cooldown")).toBe(true);
    expect(calls[0]?.keys[4]).toBe("bmw-reader:rate:waiters");
    expect(calls[0]?.keys[5]).toBe("bmw-reader:rate:waiters-seen");
    expect(calls[0]?.script).toContain("ZRANGEBYSCORE");
    expect(calls[0]?.args[2]).toBe("interactive");
    expect(calls[0]?.script).toContain("redis.call('TIME')");
    expect(calls[0]?.script).toContain("ZREMRANGEBYSCORE");
    expect(calls[0]?.script).toContain("priority * 10000000000000 + now");
    expect(await limiter.report429(1200)).toEqual({ waitMs: 500, count: 2 });
    expect(calls[2]?.keys).toEqual(["bmw-reader:rate:cooldown", "bmw-reader:rate:429-count", "bmw-reader:rate:last-log"]);
  });
});

describe("rate limiter scripts by SHA", () => {
  const settings = { BMW_RATE_LIMIT_PER_SEC: 3, BMW_RATE_LIMIT_MAX_COOLDOWN_MS: 1800000, BMW_RATE_LIMIT_MIN_TIME_MS: 25 };

  test("sends only the SHA once Redis knows the script and loads it again after NOSCRIPT", async () => {
    const used: string[] = [];
    let known = false;
    const redis = {
      async eval() { used.push("eval"); known = true; return 0; },
      async evalsha(sha: string) {
        used.push(`evalsha:${sha.length}`);
        if (!known) throw new Error("NOSCRIPT No matching script. Please use EVAL.");
        return 0;
      },
    };
    const limiter = createBmwRateLimiter(redis, settings);
    await limiter.acquire();
    await limiter.acquire();
    expect(used).toEqual(["evalsha:40", "eval", "evalsha:40"]);
  });

  test("does not hide other Redis errors behind the fallback", async () => {
    const redis = { async eval() { return 0; }, async evalsha() { throw new Error("READONLY You can't write against a read only replica."); } };
    await expect(createBmwRateLimiter(redis, settings).acquire()).rejects.toThrow("READONLY");
  });
});

describe("fetchTypekey pipeline", () => {
  test("uses the configured request rate for concurrent HG downloads", async () => {
    let active = 0;
    let maximum = 0;
    const hgNumbers = ["001", "002", "003", "004", "005", "006"];
    await mapConcurrent(hgNumbers, flatRateFetchConcurrency(4), async () => {
      active++;
      maximum = Math.max(maximum, active);
      await new Promise(resolve => setTimeout(resolve, 2));
      active--;
    });
    expect(maximum).toBe(4);
    expect(flatRateFetchConcurrency(1)).toBe(1);
  });

  test("fetches catalog, HG rates and OID details, then writes the marker last", async () => {
    const objects = new Map<string, unknown>();
    const writes: Array<{ kind: string; key: string }> = [];
    const completed = new Set<string>();
    let cleared = false;
    let cancellationMarker: { cancelledByRequestId: string; message: string } | null = null;
    let progressRequestId = "request-1";
    let deletedPrefixes = 0;
    const progressStore: TypekeyProgressStore = {
      initialize: async (path, request) => { progressRequestId = request.requestId; return { path, startedAt: "2026-10-09T00:00:00.000Z", requestId: progressRequestId, axCode: null, edition: null, language: "en-GB", inklusivPositionenFiles: 0, umfasstTexteFiles: 0 }; },
      metadata: async path => ({ path, startedAt: "2026-10-09T00:00:00.000Z", requestId: progressRequestId, axCode: null, edition: null, language: "en-GB", inklusivPositionenFiles: 1, umfasstTexteFiles: 1 }),
      completed: async () => [...completed],
      failures: async () => ({}),
      cancellationMarker: async () => cancellationMarker,
      recordCompleted: async (_path, oid) => { completed.add(oid); return true; },
      recordFailed: async () => undefined,
      recordIncompleteFailure: async (_path, cancelledByRequestId, message) => { cancellationMarker = { cancelledByRequestId, message }; },
      clear: async () => { cleared = true; cancellationMarker = null; writes.push({ kind: "checkpoint-clear", key: "progress" }); },
    };
    const settings = loadConfig({});
    const services: FetchTypekeyServices = {
      settings,
      progressStore,
      objectKey: (...parts) => parts.join("/"),
      putJson: async (key, value) => { objects.set(key, value); writes.push({ kind: "json", key }); },
      putJsonCompact: async (key, value) => { objects.set(key, value); writes.push({ kind: "marker", key }); },
      getJsonIfExists: async <T>(key: string) => objects.get(key) as T | undefined,
      listObjects: async prefix => [...objects.keys()].filter(key => key.startsWith(prefix)),
      deletePrefix: async () => { deletedPrefixes++; return 0; },
    };
    const calls: string[] = [];
    const fakeClient = {
      catalog: async () => { calls.push("catalog"); return [{ id: "catalog-1", number: "001", text: "Engine", displayType: "Sedan", catalogPaths: ["path-one", "path-two"] }]; },
      flatRates: async () => { calls.push("flat-rates"); return { flatrateGroups: [{ flatrates: [{ awSheetOID: "OID-1" }] }] }; },
      inklusivPositionen: async () => { calls.push("inklusivpositionen"); return [{ code: "P1" }]; },
      umfasstTexte: async () => { calls.push("umfassttexte"); return [{ text: "T1" }]; },
    } as unknown as BmwClient;
    const input: TypekeyExtractionInput = { manufacturer: "BMW", series: "7'", family: "G70", edition: "20261009" };

    const result = await createFetchTypekey(services)({ client: fakeClient, input, typekey: "11EH", requestId: "request-1", date: new Date("2026-10-09T00:00:00.000Z"), resume: false });

    expect(result).toMatchObject({ typekey: "11EH", hgs: 1, awSheetOIDs: 1, completedAwSheetOIDs: 1, remainingAwSheetOIDs: 0 });
    expect(calls).toEqual(["catalog", "flat-rates", "inklusivpositionen", "umfassttexte"]);
    const markerIndex = writes.findIndex(write => write.kind === "marker");
    expect(markerIndex).toBeGreaterThan(0);
    expect(writes[markerIndex]?.key).toBe("BMW/BMW/labour/7/G70/20261009/11EH/11EH_completed.json");
    expect(writes.at(-1)).toEqual({ kind: "checkpoint-clear", key: "progress" });
    expect(cleared).toBe(true);
    expect(objects.has("BMW/BMW/labour/7/G70/20261009/11EH/001/OID-1_inklusivpositionen.json")).toBe(true);
    expect(objects.has("BMW/BMW/labour/7/G70/20261009/11EH/001/OID-1_umfassttexte.json")).toBe(true);
    const parsed = parseExtractionManifest(objects.get("BMW/BMW/labour/7/G70/20261009/11EH/11EH_completed.json"));
    expect(parsed.ok && parsed.version).toBe(2);
    if (!parsed.ok || parsed.version !== 2) throw new Error("expected a manifest v2");
    expect(parsed.manifest).toMatchObject({
      schemaVersion: 2, manufacturer: "BMW", resource: "labour", unit: "11EH", path: "BMW/BMW/labour/7/G70/20261009/11EH", date: "20261009", requestId: "request-1", language: "en-GB", dataVersion: null,
      counts: { hgs: 1, awSheetOIDs: 1, inklusivPositionenFiles: 1, umfasstTexteFiles: 1, files: 5 },
      details: { group: "BMW", series: "7", family: "G70", model: "", typekey: "11EH", hgs: 1, awSheetOIDs: 1, requests: [{ requestId: "request-1", reused: false }] },
    });
    expect(parsed.manifest.files).toEqual([
      { name: "001/11EH_001.json", role: "hg", unit: "001" },
      { name: "001/OID-1_inklusivpositionen.json", role: "inklusivPositionen", unit: "OID-1" },
      { name: "001/OID-1_umfassttexte.json", role: "umfasstTexte", unit: "OID-1" },
      { name: "11EH_awSheetOIDsAndGroups.json", role: "awSheetOIDsAndGroups" },
      { name: "11EH_catalog.json", role: "catalog" },
    ]);
    expect(objects.get("BMW/BMW/labour/7/G70/20261009/11EH/11EH_catalog.json")).toEqual([{ id: "catalog-1", number: "001", text: "Engine", displayType: "Sedan", catalogPaths: ["path-one", "path-two"] }]);

    objects.delete("BMW/BMW/labour/7/G70/20261009/11EH/11EH_completed.json");
    completed.clear();
    calls.length = 0;
    await createFetchTypekey(services)({ client: fakeClient, input, typekey: "11EH", requestId: "request-2", date: new Date("2026-10-09T00:00:00.000Z"), resume: true });
    expect(calls).toEqual(["inklusivpositionen", "umfassttexte"]);

    const requestsBeforeMissingSeries = calls.length;
    await expect(createFetchTypekey(services)({ client: fakeClient, input: { ...input, series: undefined }, typekey: "11EH", requestId: "request-1", date: new Date("2026-10-09T00:00:00.000Z") })).rejects.toThrow("series contains invalid path characters");
    expect(calls).toHaveLength(requestsBeforeMissingSeries);

    objects.delete("BMW/BMW/labour/7/G70/20261009/11EH/11EH_completed.json");
    completed.clear();
    cancellationMarker = { cancelledByRequestId: "request-old", message: "previous cancellation cleanup failed" };
    progressRequestId = "request-old";
    const deletesBeforeRestart = deletedPrefixes;
    calls.length = 0;
    await createFetchTypekey(services)({ client: fakeClient, input, typekey: "11EH", requestId: "request-new", date: new Date("2026-10-09T00:00:00.000Z") });
    expect(deletedPrefixes).toBe(deletesBeforeRestart + 1);
    expect(calls).toContain("catalog");
    expect(cancellationMarker).toBeNull();

    objects.delete("BMW/BMW/labour/7/G70/20261009/11EH/11EH_completed.json");
    cancellationMarker = { cancelledByRequestId: "request-same", message: "same request remains cancelled" };
    progressRequestId = "request-same";
    calls.length = 0;
    const deletesBeforeRejectedRetry = deletedPrefixes;
    await expect(createFetchTypekey(services)({ client: fakeClient, input, typekey: "11EH", requestId: "request-same", date: new Date("2026-10-09T00:00:00.000Z") })).rejects.toThrow("same request remains cancelled");
    expect(deletedPrefixes).toBe(deletesBeforeRejectedRetry);
    expect(calls).toEqual([]);
  });
});

describe("typekey completion marker reuse", () => {
  const root = "BMW/BMW/labour/7/G70/20261009/11EH";
  const markerKey = `${root}/11EH_completed.json`;
  const input: TypekeyExtractionInput = { manufacturer: "BMW", series: "7'", family: "G70", edition: "20261009" };
  const v1Marker = {
    schemaVersion: 1, path: root, group: "BMW", manufacturer: "BMW", series: "7", model: "", family: "G70", typekey: "11EH", date: "20261009", hgs: 2, awSheetOIDs: 3,
    inklusivPositionenFiles: 1, umfasstTexteFiles: 1, startedAt: "2026-10-09T00:00:00.000Z", completedAt: "2026-10-09T00:01:00.000Z", durationMs: 60000, language: "en-GB",
    requestId: "request-1", axCode: null, edition: null, requests: [{ requestId: "request-1", axCode: null, edition: null, at: "2026-10-09T00:01:00.000Z", reused: false }],
  };

  function setup(marker: unknown) {
    const objects = new Map<string, unknown>([[markerKey, marker], [`${root}/11EH_catalog.json`, []], [`${root}/001/11EH_001.json`, {}]]);
    const cleared: string[] = [];
    const progressStore = { clear: async (path: string) => { cleared.push(path); } } as unknown as TypekeyProgressStore;
    const services: FetchTypekeyServices = {
      settings: loadConfig({}), progressStore,
      objectKey: (...parts) => parts.join("/"),
      putJson: async (key, value) => { objects.set(key, value); },
      putJsonCompact: async (key, value) => { objects.set(key, value); },
      getJsonIfExists: async <T>(key: string) => objects.get(key) as T | undefined,
      listObjects: async prefix => [...objects.keys()].filter(key => key.startsWith(prefix)),
      deletePrefix: async () => 0,
    };
    return { objects, cleared, services };
  }
  const run = (services: FetchTypekeyServices, requestId: string) => createFetchTypekey(services)({ client: {} as never, input, typekey: "11EH", requestId, date: new Date("2026-10-09T00:00:00.000Z") });

  test("reuses a version 1 marker and upgrades it to version 2 keeping its counts and requests", async () => {
    const { objects, cleared, services } = setup(v1Marker);
    expect(await run(services, "request-2")).toMatchObject({ hgs: 2, awSheetOIDs: 3, completedAwSheetOIDs: 3, remainingAwSheetOIDs: 0 });
    const parsed = parseExtractionManifest(objects.get(markerKey));
    expect(parsed.ok && parsed.version).toBe(2);
    if (!parsed.ok || parsed.version !== 2) throw new Error("expected a manifest v2");
    expect(parsed.manifest).toMatchObject({ requestId: "request-1", startedAt: "2026-10-09T00:00:00.000Z", completedAt: "2026-10-09T00:01:00.000Z", durationMs: 60000 });
    expect((parsed.manifest.details as { requests: Array<{ requestId: string; reused: boolean }> }).requests.map(item => [item.requestId, item.reused])).toEqual([["request-1", false], ["request-2", true]]);
    expect(parsed.manifest.files.map(file => file.role)).toEqual(["hg", "catalog"]);
    expect(cleared).toEqual([root]);
  });

  test("a marker extracted in another language is not reused: the request is refused with a conflict", async () => {
    const { services } = setup(v1Marker);
    const error = await createFetchTypekey(services)({ client: {} as never, input: { ...input, language: "de-DE" }, typekey: "11EH", requestId: "request-2", date: new Date("2026-10-09T00:00:00.000Z") }).catch(value => value);
    expect(error).toMatchObject({ code: "CONFLICT", details: { extractedLanguage: "en-GB", requestedLanguage: "de-DE" } });
    expect(isUnrecoverableTypekeyFailure(error)).toBe(true);
  });

  test("reuses a version 2 marker without rewriting it for a request it already lists", async () => {
    const first = setup(v1Marker);
    await run(first.services, "request-2");
    const upgraded = first.objects.get(markerKey);
    const { objects, services } = setup(upgraded);
    await run(services, "request-2");
    expect(objects.get(markerKey)).toBe(upgraded);
  });
});

describe("typekeys with nothing to extract", () => {
  const root = "BMW/BMW/labour/7/G70/20261009/5991";
  const markerKey = `${root}/5991_completed.json`;
  const input: TypekeyExtractionInput = { manufacturer: "BMW", series: "7'", family: "G70", edition: "20261009" };
  const date = new Date("2026-10-09T00:00:00.000Z");
  const withHg = [{ id: "1", number: "001", text: "Engine" }];

  function setup(stored: Array<[string, unknown]> = []) {
    const objects = new Map<string, unknown>(stored);
    const deleted: string[] = [];
    const metadata = (path: string) => ({ path, startedAt: "2026-10-09T00:00:00.000Z", requestId: "request-1", axCode: null, edition: null, language: "en-GB", inklusivPositionenFiles: 0, umfasstTexteFiles: 0 });
    const progressStore: TypekeyProgressStore = {
      initialize: async path => metadata(path), metadata: async path => metadata(path), completed: async () => [], failures: async () => ({}),
      cancellationMarker: async () => null, recordCompleted: async () => true, recordFailed: async () => undefined, recordIncompleteFailure: async () => undefined, clear: async () => undefined,
    };
    const services: FetchTypekeyServices = {
      settings: loadConfig({}), progressStore,
      objectKey: (...parts) => parts.join("/"),
      putJson: async (key, value) => { objects.set(key, value); },
      putJsonCompact: async (key, value) => { objects.set(key, value); },
      getJsonIfExists: async <T>(key: string) => objects.get(key) as T | undefined,
      listObjects: async prefix => [...objects.keys()].filter(key => key.startsWith(prefix)),
      deletePrefix: async prefix => { deleted.push(prefix); for (const key of [...objects.keys()]) if (key.startsWith(prefix)) objects.delete(key); return 0; },
    };
    const calls: string[] = [];
    const client = (catalog: unknown, flatRates: unknown = { flatrateGroups: [{ flatrates: [{ awSheetOID: "OID-1" }] }] }) => ({
      catalog: async () => { calls.push("catalog"); return catalog; },
      flatRates: async () => { calls.push("flat-rates"); return flatRates; },
      inklusivPositionen: async () => [], umfasstTexte: async () => [],
    }) as unknown as BmwClient;
    const run = (api: BmwClient, resume = false) => createFetchTypekey(services)({ client: api, input, typekey: "5991", requestId: "request-1", date, resume });
    return { objects, deleted, calls, client, run, services };
  }

  test("an empty, non-list or group-less catalogue fails with NOT_AVAILABLE and leaves no marker nor catalogue file", async () => {
    for (const [catalog, problem] of [[[], "empty"], [{ error: "x" }, "not-a-list"], [[{ id: "1", text: "no number" }], "no-parts-groups"]] as const) {
      const { objects, calls, client, run } = setup();
      const error = await run(client(catalog)).catch(value => value);
      expect(error, problem).toBeInstanceOf(TypekeyCatalogEmptyError);
      expect(error).toMatchObject({ code: "NOT_AVAILABLE", typekey: "5991", problem, message: "Typekey 5991 no tiene entradas en el catálogo de BMW Flat Rates: no se extraerá ningún dato" });
      expect(errorCodeOf(error)).toBe("NOT_AVAILABLE");
      expect(isUnrecoverableTypekeyFailure(error)).toBe(true);
      expect(calls).toEqual(["catalog"]);
      expect(objects.size).toBe(0);
    }
  });

  test("a catalogue whose groups have no labour sheets fails and leaves no marker", async () => {
    const { objects, run, client } = setup();
    const error = await run(client(withHg, { flatrateGroups: [{ flatrates: [] }] })).catch(value => value);
    expect(error).toMatchObject({ code: "NOT_AVAILABLE", problem: "no-labour-entries" });
    expect(objects.has(markerKey)).toBe(false);
  });

  test("a partial extraction in another language is not continued", async () => {
    const { calls, client, services } = setup();
    const error = await createFetchTypekey(services)({ client: client(withHg), input: { ...input, language: "de-DE" }, typekey: "5991", requestId: "request-1", date }).catch(value => value);
    expect(error).toMatchObject({ code: "CONFLICT", details: { extractedLanguage: "en-GB", requestedLanguage: "de-DE" } });
    expect(calls).toEqual([]);
  });

  test("a stored empty catalogue is not trusted when resuming", async () => {
    const { calls, client, run } = setup([[`${root}/5991_catalog.json`, []]]);
    await run(client(withHg), true);
    expect(calls[0]).toBe("catalog");
  });

  test("a marker with 0 groups or 0 sheets is purged and never reused", async () => {
    for (const counts of [{ hgs: 0, awSheetOIDs: 0 }, { hgs: 3, awSheetOIDs: 0 }]) {
      const empty = buildExtractionManifest({
        schemaVersion: 2, manufacturer: "BMW", resource: "labour", unit: "5991", path: root, date: "20261009", requestId: "old",
        startedAt: "2026-10-09T00:00:00.000Z", completedAt: "2026-10-09T00:00:01.000Z", durationMs: 1000, files: [{ name: "5991_catalog.json", role: "catalog" }],
        counts: { ...counts, files: 1 }, details: { requests: [] },
      });
      const { deleted, calls, client, run } = setup([[markerKey, empty], [`${root}/5991_catalog.json`, []]]);
      await expect(run(client([]))).rejects.toBeInstanceOf(TypekeyCatalogEmptyError);
      expect(deleted).toEqual([root]);
      expect(calls).toEqual(["catalog"]);
    }
  });
});
