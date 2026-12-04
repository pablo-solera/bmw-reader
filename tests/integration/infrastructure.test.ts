import { afterAll, beforeAll, describe, expect, test } from "bun:test";
import { createHash, randomUUID } from "node:crypto";
import { createBmwContainer } from "../../src/composition/container.js";
import { loadConfig, storageIdentity } from "../../src/config.js";
import { createBmwRateLimiter } from "../../src/infrastructure/bmw/rate-limit.js";
import type { LabourInput } from "../../src/domain/labour/types.js";

const container = createBmwContainer(loadConfig(process.env));
const { jobs, objectStorage, redis, config } = container;

beforeAll(async () => {
  await objectStorage.ensureBucket();
});

afterAll(async () => {
  await container.close();
});

async function cancelAndWait(requestId: string) {
  await jobs.cancelLabour(requestId);
  for (let attempt = 0; attempt < 200; attempt++) {
    if ((await jobs.state(requestId))?.status === "cancelled") return;
    await new Promise(resolve => setTimeout(resolve, 10));
  }
  throw new Error(`Cancellation cleanup did not finish for ${requestId}`);
}

describe("typekey progress in Redis", () => {
  test("initialize saves the edition and the language the script is given, and a forced restart clears a cancellation marker", async () => {
    const { RedisTypekeyProgressStore } = await import("../../src/infrastructure/redis/typekey-progress-store.js");
    const store = new RedisTypekeyProgressStore(redis, 60, `it-${randomUUID()}`, "en-GB");
    const path = `BMW/BMW/labour/7/G70/20261201/${randomUUID().slice(0, 4)}`;
    const meta = await store.initialize(path, { requestId: "r1", axCode: "AX1", edition: "E1", language: "de-DE" });
    expect(meta).toMatchObject({ requestId: "r1", language: "de-DE", edition: "E1", axCode: "AX1" });
    await store.recordIncompleteFailure(path, "r1", "cancelled earlier");
    expect(await store.cancellationMarker(path)).toMatchObject({ cancelledByRequestId: "r1" });
    await store.initialize(path, { requestId: "r2", language: "de-DE", forceRestart: false });
    expect(await store.cancellationMarker(path)).toMatchObject({ cancelledByRequestId: "r1" });
    await store.initialize(path, { requestId: "r2", language: "de-DE", forceRestart: true });
    expect(await store.cancellationMarker(path)).toBeNull();
    await store.clear(path);
  });
});

describe("Redis and RustFS characterization", () => {
  test("stores and deletes an S3 object under the BMW typekey layout", async () => {
    const requestMarker = randomUUID();
    const key = objectStorage.objectKey("BMW", `INTEGRATION-${requestMarker}`, "labour", "7", "G70", "20261009", "11EH", "probe.json");
    const value = { marker: requestMarker, records: [1, 2, 3] };

    await objectStorage.putJson(key, value);
    expect(await objectStorage.getJson<typeof value>(key)).toEqual(value);
    expect(await objectStorage.deletePrefix(key.replace(/\/probe\.json$/, ""))).toBeGreaterThan(0);
    await expect(objectStorage.getJson<typeof value>(key)).rejects.toThrow();
  });

  test("enqueues a request, persists its state, indexes it, and cancels it", async () => {
    const requestId = randomUUID();
    const axCode = `INTEGRATION_${requestId.replaceAll("-", "")}`;
    const id = await jobs.enqueueLabour({
      manufacturer: "BMW",
      axCode,
      series: "7",
      date: "20261009",
      typekeys: [{ typekey: "11EH", family: "G70" }],
    }, 0, requestId);

    expect(id).toBe(requestId);
    expect(await jobs.state(requestId)).toMatchObject({ requestId, status: "queued", queueJobId: expect.any(String), typekeySummary: { date: "20261009" } });
    expect(await jobs.listLabours({ axCode })).toMatchObject({ items: [{ requestId, manufacturer: "BMW", axCode }], nextCursor: null });

    await cancelAndWait(requestId);
    expect(await jobs.state(requestId)).toMatchObject({ requestId, status: "cancelled" });
  });

  test("preserves the extraction queue options and execution-scoped job IDs", async () => {
    const requestId = randomUUID();
    await jobs.enqueueLabour({ manufacturer: "BMW", axCode: `QUEUE_${requestId.replaceAll("-", "")}`, series: "7", date: "20261009", typekeys: [{ typekey: "11EH", family: "G70" }] }, 0, requestId);
    const current = await jobs.state(requestId);
    const job = current?.queueJobId ? await jobs.labourQueue.getJob(current.queueJobId) : null;

    expect(current?.queueJobId).toMatch(new RegExp(`^${requestId}--[0-9a-f-]{36}--0$`));
    expect(job?.opts).toMatchObject({ attempts: 2, backoff: { type: "exponential", delay: 30000 }, removeOnComplete: true, removeOnFail: 100, ignoreDependencyOnFailure: true });
    await cancelAndWait(requestId);
  });

  test("resumes failed requests and paginates request lists without skipping entries", async () => {
    const axCode = `PAGINATION_${randomUUID().replaceAll("-", "")}`;
    const requestIds = [randomUUID(), randomUUID(), randomUUID()];
    for (const [index, requestId] of requestIds.entries()) {
      await jobs.enqueueLabour({ manufacturer: "BMW", axCode, series: "7", date: "20261009", typekeys: [{ typekey: `${11 + index}EH`, family: "G70" }] }, 0, requestId);
    }

    const first = await jobs.listLabours({ axCode }, undefined, 2);
    const second = await jobs.listLabours({ axCode }, first.nextCursor ?? undefined, 2);
    expect([...first.items, ...second.items].map(item => item.requestId)).toHaveLength(3);
    expect(first.nextCursor).toBeTruthy();
    expect(second.nextCursor).toBeNull();

    const resumeId = requestIds[0]!;
    const before = await jobs.state(resumeId);
    expect(before?.queueJobId).toBeTruthy();
    await (await jobs.labourQueue.getJob(before!.queueJobId!))?.remove();
    await redis.set(`bmw-reader:labour:${resumeId}`, JSON.stringify({ ...before, status: "failed", stage: "failed" }), "EX", config.STATE_TTL_SECONDS);
    await jobs.resumeLabour(resumeId);
    const after = await jobs.state(resumeId);
    expect(after).toMatchObject({ status: "queued", stage: "queued" });
    expect(after?.queueJobId).not.toBe(before?.queueJobId);

    for (const requestId of requestIds) await cancelAndWait(requestId);
  });

  test("releases the exact active typekey lock when cancelling a queued request", async () => {
    const requestId = randomUUID();
    const input: LabourInput = { manufacturer: "BMW", axCode: `LOCK_${requestId.replaceAll("-", "")}`, series: "7", date: "20261009", typekeys: [{ typekey: "11EH", family: "G70" }] };
    const id = await jobs.enqueueLabour(input, 0, requestId);
    const current = await jobs.state(id);
    const path = current?.typekeyPaths?.[0];
    expect(path).toBeTruthy();
    const lockHash = createHash("sha256").update(`${storageIdentity(config)}\n${path}`).digest("hex");
    const lockKey = `bmw-reader:typekey-lock:${lockHash}`;
    expect(await redis.exists(lockKey)).toBe(1);

    await cancelAndWait(id);

    expect({ lock: await redis.get(lockKey), ownerHashes: await redis.smembers(`bmw-reader:typekey-lock-owners:${id}`) }).toEqual({ lock: null, ownerHashes: [] });
  });

  test("removes incomplete unshared typekey objects when cancelling", async () => {
    const requestId = randomUUID();
    const input: LabourInput = { manufacturer: "BMW", axCode: `CLEAN_${requestId.replaceAll("-", "")}`, series: "7", date: "20261009", typekeys: [{ typekey: "11EH", family: "G70" }] };
    const id = await jobs.enqueueLabour(input, 0, requestId);
    const current = await jobs.state(id);
    const path = current?.typekeyPaths?.[0];
    expect(path).toBeTruthy();
    const objectPath = objectStorage.objectKey(...path!.split("/"), "11EH_catalog.json");
    await objectStorage.putJson(objectPath, { incomplete: true });

    await cancelAndWait(id);

    expect(await objectStorage.getJsonIfExists(objectPath)).toBeUndefined();
  });

});

describe("BMW rate limiter with real Redis", () => {
  test("drops a waiter left behind by a dead process instead of blocking everyone behind it", async () => {
    const limiter = createBmwRateLimiter(redis, config);
    await limiter.acquire();
    await redis.zadd("bmw-reader:rate:waiters", 1, "ghost-waiter");
    await redis.zadd("bmw-reader:rate:waiters-seen", Date.now() - 60_000, "ghost-waiter");

    await limiter.acquire(AbortSignal.timeout(5000));

    expect(await redis.zscore("bmw-reader:rate:waiters", "ghost-waiter")).toBeNull();
    expect(await redis.zscore("bmw-reader:rate:waiters-seen", "ghost-waiter")).toBeNull();
  });

  test("keeps a live waiter ahead of later ones and leaves no entries behind", async () => {
    const limiter = createBmwRateLimiter(redis, config);
    await Promise.all(Array.from({ length: 6 }, () => limiter.acquire(AbortSignal.timeout(10_000))));
    expect(await redis.zcard("bmw-reader:rate:waiters")).toBe(0);
    expect(await redis.zcard("bmw-reader:rate:waiters-seen")).toBe(0);
  });

  test("keeps the configured rate with many waiters even though the ones at the back poll less often", async () => {
    const limiter = createBmwRateLimiter(redis, config);
    await limiter.acquire();
    const before = Number((await redis.info("commandstats")).match(/cmdstat_evalsha:calls=(\d+)/)?.[1] ?? 0);
    const startedAt = Date.now();
    await Promise.all(Array.from({ length: 12 }, () => limiter.acquire(AbortSignal.timeout(15_000))));
    const elapsedMs = Date.now() - startedAt;
    const calls = Number((await redis.info("commandstats")).match(/cmdstat_evalsha:calls=(\d+)/)?.[1] ?? 0) - before;
    expect(elapsedMs).toBeGreaterThan(2500);
    expect(elapsedMs).toBeLessThan(6000);
    expect(calls).toBeLessThan(12 * 40);
  });
});
