import { describe, expect, it } from "bun:test";
import { enqueueLabourUseCase, type EnqueueLabourDependencies } from "../src/application/use-cases/enqueue-labour.js";
import { cancelLabourUseCase } from "../src/application/use-cases/cancel-labour.js";
import { resumeLabourUseCase } from "../src/application/use-cases/resume-labour.js";
import type { LabourState } from "../src/domain/labour/labour-state.js";
import { LABOUR_JOB_OPTIONS } from "../src/infrastructure/bullmq/labour-queue-policy.js";

const input = { manufacturer: "BMW", series: "7'", date: "20261009", typekeys: [{ typekey: "11EH", family: "G70" }] };

function fixture(overrides: Partial<EnqueueLabourDependencies> = {}) {
  const calls: Array<{ kind: string; value?: unknown }> = [];
  let current: LabourState | null = null;
  const dependencies: EnqueueLabourDependencies = {
    getState: async () => current,
    saveState: async value => { current = value; calls.push({ kind: "save", value }); return value; },
    deleteState: async id => { calls.push({ kind: "delete", value: id }); },
    claimTypekeyPaths: async (_id, labour) => { calls.push({ kind: "claim", value: labour }); return ["BMW/BMW/labour/7/G70/20261009/11EH"]; },
    releaseTypekeyPaths: async (_id, paths) => { calls.push({ kind: "release", value: paths }); },
    isCancelling: async () => false,
    queue: {
      enqueue: async (data, jobId) => { calls.push({ kind: "queue", value: { data, jobId } }); return { id: jobId }; },
      getJob: async () => null,
    },
    newId: (() => { let id = 0; return () => `generated-${++id}`; })(),
    now: () => new Date("2026-10-09T12:00:00.000Z"),
    ...overrides,
  };
  return { dependencies, calls, setState: (value: LabourState | null) => { current = value; } };
}

describe("enqueue labour use case", () => {
  it("validates and normalizes input, then persists state before enqueueing the established job", async () => {
    const { dependencies, calls } = fixture();
    const requestId = await enqueueLabourUseCase(input, dependencies, 0, "request-id");
    expect(requestId).toBe("request-id");
    expect(calls.map(call => call.kind)).toEqual(["claim", "save", "queue"]);
    const state = calls[1]!.value as LabourState;
    expect(state).toMatchObject({ requestId, status: "queued", stage: "queued", createdAt: "2026-10-09T12:00:00.000Z", input: { series: "7" } });
    const queued = calls[2]!.value as { data: { runId: string; index: number }; jobId: string };
    expect(queued.data).toMatchObject({ requestId, index: 0 });
    expect(queued.jobId).toBe("request-id--generated-1--0");
    expect(LABOUR_JOB_OPTIONS).toMatchObject({ attempts: 2, backoff: { type: "exponential", delay: 30000 }, ignoreDependencyOnFailure: true });
  });

  it("defaults the extraction date in the application use case using its injected clock", async () => {
    const { date: _date, ...withoutDate } = input;
    const { dependencies, calls } = fixture();
    await enqueueLabourUseCase(withoutDate, dependencies, 0, "request-id");
    const state = calls[1]!.value as LabourState;
    expect(state).toMatchObject({ input: { date: "20261009", edition: "20261009" }, typekeySummary: { date: "20261009" } });
  });

  it("releases claims and removes persisted state when queueing fails", async () => {
    const { dependencies, calls } = fixture({ queue: { enqueue: async () => { throw new Error("queue unavailable"); }, getJob: async () => null } });
    await expect(enqueueLabourUseCase(input, dependencies, 0, "request-id")).rejects.toThrow("queue unavailable");
    expect(calls.map(call => call.kind)).toEqual(["claim", "save", "delete", "release"]);
  });

  it("releases the claims when saving the state fails, without deleting a state that was never saved", async () => {
    const { dependencies, calls } = fixture({ saveState: async () => { throw new Error("redis down"); } });
    await expect(enqueueLabourUseCase(input, dependencies, 0, "request-id")).rejects.toThrow("redis down");
    expect(calls.map(call => call.kind)).toEqual(["claim", "release"]);
  });

  it("releases the claims when the checks after claiming fail", async () => {
    const { dependencies, calls } = fixture({ isCancelling: async () => { throw new Error("redis down"); } });
    await expect(enqueueLabourUseCase(input, dependencies, 0, "request-id")).rejects.toThrow("redis down");
    expect(calls.map(call => call.kind)).toEqual(["claim", "release"]);
  });

  it("rejects duplicate request IDs and releases newly claimed paths", async () => {
    const { dependencies, calls, setState } = fixture();
    setState({ requestId: "request-id", status: "queued", stage: "queued", progress: 0, createdAt: "now", updatedAt: "now" });
    await expect(enqueueLabourUseCase(input, dependencies, 0, "request-id")).rejects.toThrow("Request ID already exists with status queued");
    expect(calls).toEqual([]);
  });
});

describe("cancel labour use case", () => {
  it("marks a request cancelling and finalizes after removing a waiting job", async () => {
    const events: string[] = [];
    const current: LabourState = { requestId: "request-id", status: "queued", stage: "queued", progress: 0, queueJobId: "job-id", createdAt: "now", updatedAt: "now" };
    const result = await cancelLabourUseCase(current.requestId, {
      getState: async () => current,
      hasCancellation: async () => false,
      requestCancellation: async () => { events.push("flag"); },
      persistCancelling: async () => { events.push("persist"); },
      queue: { getJob: async () => ({ id: "job-id", getState: async () => "pending", remove: async () => { events.push("remove"); } }) },
      abortActive: () => undefined,
      finalize: async () => { events.push("finalize"); return { cleanup: [] }; },
      log: event => { events.push(event); },
    });

    expect(result).toMatchObject({ requestId: "request-id", status: "cancelled", cleanup: [] });
    expect(events).toEqual(["flag", "persist", "extraction_cancel_requested", "remove", "finalize"]);
  });

  it("leaves active jobs cancelling and rejects completed jobs", async () => {
    const current: LabourState = { requestId: "request-id", status: "running", stage: "downloading", progress: 10, queueJobId: "job-id", createdAt: "now", updatedAt: "now" };
    const result = await cancelLabourUseCase(current.requestId, {
      getState: async () => current,
      hasCancellation: async () => false,
      requestCancellation: async () => undefined,
      persistCancelling: async () => undefined,
      queue: { getJob: async () => ({ id: "job-id", getState: async () => "active", remove: async () => undefined }) },
      abortActive: () => undefined,
      finalize: async () => { throw new Error("must not finalize an active job"); },
      log: () => undefined,
    });
    expect(result).toEqual({ requestId: "request-id", status: "cancelling" });

    await expect(cancelLabourUseCase("completed", {
      getState: async () => ({ ...current, requestId: "completed", status: "completed" }),
      hasCancellation: async () => false,
      requestCancellation: async () => undefined,
      persistCancelling: async () => undefined,
      queue: { getJob: async () => null },
      abortActive: () => undefined,
      finalize: async () => ({ cleanup: [] }),
      log: () => undefined,
    })).rejects.toMatchObject({ message: "Completed labour requests cannot be cancelled", code: "CONFLICT" });
  });

  it("returns cancelling immediately while asynchronous storage cleanup is pending", async () => {
    const current: LabourState = { requestId: "request-id", status: "queued", stage: "queued", progress: 0, createdAt: "now", updatedAt: "now" };
    const result = await cancelLabourUseCase(current.requestId, {
      getState: async () => current,
      hasCancellation: async () => false,
      requestCancellation: async () => undefined,
      persistCancelling: async () => undefined,
      queue: { getJob: async () => null },
      abortActive: () => undefined,
      finalize: async () => ({ cleanup: [], pending: true }),
      log: () => undefined,
    });
    expect(result).toEqual({ requestId: "request-id", status: "cancelling" });
  });
});

describe("resume labour use case", () => {
  it("requeues a failed request with a new job ID", async () => {
    const current: LabourState = {
      requestId: "request-id", status: "failed", stage: "failed", progress: 20, queueJobId: "old-job", typekeyPaths: [],
      input: { manufacturer: "BMW", series: "7", family: "G70", edition: "20261009", language: "en-GB" },
      typekeySummary: { typekeys: [{ typekey: "11EH", series: "7", family: "G70", hgs: 0, awSheetOIDs: 0, completedAwSheetOIDs: 0, remainingAwSheetOIDs: 0 }], date: "20261009" },
      createdAt: "now", updatedAt: "now",
    };
    const updates: Array<Partial<LabourState>> = [];
    let queued: { data: Record<string, unknown>; options: Record<string, unknown> } | undefined;
    const result = await resumeLabourUseCase("request-id", {
      getState: async () => current,
      updateState: async (_id, patch) => { updates.push(patch); return { ...current, ...patch }; },
      isHeartbeatAlive: async () => false,
      workerIsActive: async () => false,
      workerShuttingDown: () => false,
      queue: {
        getJob: async id => id === "old-job" ? { id, getState: async () => "failed", remove: async () => undefined } : null,
        enqueue: async (data, jobId) => { queued = { data, options: { jobId } }; return { id: jobId }; },
      },
      queueName: "bmw-labour-typekeys",
      claimTypekeyPaths: async () => ["BMW/BMW/labour/7/G70/20261009/11EH"],
      releaseTypekeyPaths: async () => undefined,
      clearPaused: async () => undefined,
      newId: () => "new-run",
    });

    expect(result).toEqual({ requestId: "request-id", resumedAtTypekey: "11EH", queue: "bmw-labour-typekeys" });
    expect(updates[0]).toMatchObject({ status: "queued", queueJobId: "request-id--new-run--0" });
    expect(queued?.options).toEqual({ jobId: "request-id--new-run--0" });
  });

  it("refuses forced resume while a worker is active", async () => {
    const state: LabourState = {
      requestId: "request-id", status: "failed", stage: "failed", progress: 0,
      input: { manufacturer: "BMW", family: "G70", edition: "20261009" },
      typekeySummary: { typekeys: [], date: "20261009" }, createdAt: "now", updatedAt: "now",
    };
    await expect(resumeLabourUseCase("request-id", {
      getState: async () => state,
      updateState: async () => state,
      isHeartbeatAlive: async () => false,
      workerIsActive: async () => true,
      workerShuttingDown: () => false,
      queue: { getJob: async () => null, enqueue: async (_data, jobId) => ({ id: jobId }) },
      queueName: "bmw-labour-typekeys",
      claimTypekeyPaths: async () => [],
      releaseTypekeyPaths: async () => undefined,
      clearPaused: async () => undefined,
      newId: () => "run",
    }, true)).rejects.toThrow("Force resume is disabled while a worker is active");
  });

  const failed: LabourState = {
    requestId: "request-id", status: "failed", stage: "failed", progress: 20, queueJobId: "old-job", typekeyPaths: [],
    input: { manufacturer: "BMW", series: "7", family: "G70", edition: "20261009", language: "en-GB" },
    typekeySummary: { typekeys: [{ typekey: "11EH", series: "7", family: "G70", hgs: 0, awSheetOIDs: 0, completedAwSheetOIDs: 0, remainingAwSheetOIDs: 0 }], date: "20261009" },
    createdAt: "now", updatedAt: "now",
  };
  function resumeFixture(over: Partial<Parameters<typeof resumeLabourUseCase>[1]> = {}) {
    const events: string[] = [];
    const guards: Array<Partial<LabourState> | undefined> = [];
    const dependencies: Parameters<typeof resumeLabourUseCase>[1] = {
      getState: async () => failed,
      updateState: async (_id, patch, ifMatches) => { events.push(`update:${String(patch.status)}`); guards.push(ifMatches); return { ...failed, ...patch }; },
      isHeartbeatAlive: async () => false,
      workerIsActive: async () => false,
      workerShuttingDown: () => false,
      queue: { getJob: async () => null, enqueue: async (_data, jobId) => { events.push("enqueue"); return { id: jobId }; } },
      queueName: "bmw-labour-typekeys",
      claimTypekeyPaths: async () => { events.push("claim"); return ["BMW/BMW/labour/7/G70/20261009/11EH"]; },
      releaseTypekeyPaths: async () => { events.push("release"); },
      clearPaused: async () => { events.push("clearPaused"); },
      newId: () => "new-run",
      ...over,
    };
    return { dependencies, events, guards };
  }

  it("resumes only when the state is still the one it read", async () => {
    const { dependencies, guards } = resumeFixture();
    await resumeLabourUseCase("request-id", dependencies);
    expect(guards[0]).toEqual({ status: "failed", queueJobId: "old-job" });
  });

  it("a second concurrent resume loses: it releases its claims and enqueues nothing", async () => {
    const { dependencies, events } = resumeFixture({ updateState: async () => null });
    await expect(resumeLabourUseCase("request-id", dependencies)).rejects.toThrow("changed while it was being resumed");
    expect(events).toEqual(["claim", "release"]);
  });

  it("releases the claims and restores the state when something fails after the state changed", async () => {
    const { dependencies, events } = resumeFixture({ clearPaused: async () => { throw new Error("redis down"); } });
    await expect(resumeLabourUseCase("request-id", dependencies)).rejects.toThrow("redis down");
    expect(events).toEqual(["claim", "update:queued", "update:failed", "release"]);
  });
});
