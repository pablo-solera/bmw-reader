import { describe, expect, it } from "bun:test";
import { processLabourTypekeyUseCase, type ProcessLabourTypekeyDependencies, type TypekeyDownloadResult } from "../src/application/use-cases/process-labour-typekey.js";
import { isUnrecoverableTypekeyFailure } from "../src/application/use-cases/process-labour-typekey.js";
import { TypekeyUnavailableError } from "../src/domain/labour/errors.js";
import { UpstreamError } from "@pablosla/core-reader/domain/errors";
import { toBmwRequestState } from "../src/interfaces/http/state-mapper.js";
import type { LabourInput } from "../src/domain/labour/types.js";
import type { LabourState } from "../src/domain/labour/labour-state.js";

const input: LabourInput = { manufacturer: "BMW", series: "7", date: "20261009", typekeys: [{ typekey: "11EH", family: "G70" }, { typekey: "12EH", family: "G70" }] };
const state: LabourState = {
  requestId: "request-id", status: "running", stage: "downloading", progress: 0, queueJobId: "current-job",
  createdAt: "2026-10-09T00:00:00.000Z", updatedAt: "2026-10-09T00:00:00.000Z",
  typekeySummary: { date: input.date, typekeys: input.typekeys.map(entry => ({ ...entry, hgs: 0, awSheetOIDs: 1, completedAwSheetOIDs: 0, remainingAwSheetOIDs: 1 })) },
};

function dependencies(result: TypekeyDownloadResult, calls: string[], shuttingDown = false): ProcessLabourTypekeyDependencies {
  return {
    download: async (_input, _index, _id, _runId, _restart, onProgress) => {
      await onProgress({ stage: "aw-sheet-details", completed: 1, total: 2, hgs: 3 });
      return result;
    },
    state: {
      get: async () => state,
      update: async (_id, patch) => { calls.push(`state:${String(patch.status)}`); return { ...state, ...patch }; },
      finish: async () => { calls.push("finish"); return { kind: "extraction" }; },
    },
    cancellation: {
      finalize: async () => { calls.push("cancel"); },
      isRequested: async () => false,
      isCancelledError: () => false,
    },
    worker: { isShuttingDown: () => shuttingDown, addPaused: async () => { calls.push("paused"); }, now: () => 100 },
    typekeyLocks: { releaseCompletedPath: async () => { calls.push("release-completed"); }, releasePaths: async () => { calls.push("release-failed"); } },
    queue: { next: async (_id, _input, index, _runId, id) => { calls.push(`queue:${index}:${id}`); } },
    logger: { info: event => { calls.push(`info:${event}`); }, error: event => { calls.push(`error:${event}`); } },
    makeUnrecoverable: message => new Error(message),
  };
}

describe("process labour typekey use case", () => {
  it("keeps downloading when saving progress fails", async () => {
    const calls: string[] = [];
    const deps = dependencies({ hgs: 3, awSheetOIDs: 2, completedAwSheetOIDs: 2, remainingAwSheetOIDs: 0 }, calls);
    const update = deps.state.update;
    deps.state.update = async (id, patch, ifMatches) => {
      if (String(patch.stage).endsWith("aw-sheet-details")) throw new Error("redis blip");
      return update(id, patch, ifMatches);
    };
    const result = await processLabourTypekeyUseCase({ attemptsMade: 0, attempts: 2, id: "current-job" }, "request-id", input, 0, "run-id", false, deps);
    expect(result).toMatchObject({ kind: "typekey", typekey: "11EH" });
    expect(calls).toContain("error:progress_update_failed");
  });

  it("does not run again a request that already ended", async () => {
    for (const status of ["cancelled", "completed"] as const) {
      const calls: string[] = [];
      const deps = dependencies({ hgs: 1, awSheetOIDs: 1, completedAwSheetOIDs: 1, remainingAwSheetOIDs: 0 }, calls);
      deps.state.get = async () => ({ ...state, status });
      deps.download = async () => { calls.push("download"); throw new Error("must not download"); };
      const result = await processLabourTypekeyUseCase({ attemptsMade: 0, attempts: 2, id: "current-job" }, "request-id", input, 0, "run-id", false, deps);
      expect(result).toMatchObject({ kind: "skipped", status });
      expect(calls).not.toContain("download");
      expect(calls.some(call => call.startsWith("state:"))).toBe(false);
    }
  });

  it("persists progress and pauses cleanly during worker shutdown", async () => {
    const calls: string[] = [];
    const result = await processLabourTypekeyUseCase(
      { attemptsMade: 0, attempts: 2, id: "current-job" }, "request-id", input, 0, "run-id", false,
      dependencies({ paused: true, hgs: 3, awSheetOIDs: 2, completedAwSheetOIDs: 1, remainingAwSheetOIDs: 1 }, calls, true),
    );

    expect(result).toMatchObject({ kind: "paused", requestId: "request-id", typekey: "11EH" });
    expect(calls).toContain("state:paused");
    expect(calls).toContain("paused");
    expect(calls).not.toContain("release-completed");
  });

  it("releases a completed typekey then schedules the next index", async () => {
    const calls: string[] = [];
    const result = await processLabourTypekeyUseCase(
      { attemptsMade: 0, attempts: 2, id: "current-job" }, "request-id", input, 0, "run-id", false,
      dependencies({ hgs: 3, awSheetOIDs: 2, completedAwSheetOIDs: 2, remainingAwSheetOIDs: 0 }, calls),
    );

    expect(result).toEqual({ kind: "typekey", requestId: "request-id", typekey: "11EH", nextTypekey: "12EH" });
    expect(calls.indexOf("release-completed")).toBeLessThan(calls.findIndex(call => call.startsWith("queue:1:")));
    expect(calls).toContain("queue:1:request-id--run-id--1");
  });

  it("never retries a typekey BMW reports as unavailable", async () => {
    expect(isUnrecoverableTypekeyFailure(new TypekeyUnavailableError("YM13"))).toBe(true);
    const calls: string[] = [];
    const failing = dependencies({ hgs: 0, awSheetOIDs: 0, completedAwSheetOIDs: 0, remainingAwSheetOIDs: 0 }, calls);
    failing.download = async () => { throw new TypekeyUnavailableError("YM13"); };
    await expect(processLabourTypekeyUseCase({ attemptsMade: 0, attempts: 2, id: "current-job" }, "request-id", input, 0, "run-id", false, failing)).rejects.toThrow("TypekeyUnavailable: Typekey YM13 no disponible en BMW Flat Rates (CGWATB0085)");
    expect(calls).toContain("state:failed");
    expect(calls).not.toContain("state:queued");
  });

  it("stores the application error code of a failure and INTERNAL_ERROR for any other error", async () => {
    for (const [failure, code] of [[new UpstreamError("BMW down"), "UPSTREAM_ERROR"], [new Error("boom"), "INTERNAL_ERROR"]] as const) {
      const patches: Array<Partial<LabourState>> = [];
      const failing = dependencies({ hgs: 0, awSheetOIDs: 0, completedAwSheetOIDs: 0, remainingAwSheetOIDs: 0 }, []);
      failing.download = async () => { throw failure; };
      failing.state.update = async (_id, patch) => { patches.push(patch); return { ...state, ...patch }; };
      await expect(processLabourTypekeyUseCase({ attemptsMade: 1, attempts: 2, id: "current-job" }, "request-id", input, 0, "run-id", false, failing)).rejects.toThrow();
      expect(patches.find(patch => patch.status === "failed")).toMatchObject({ error: failure.message, errorCode: code });
    }
  });

  it("maps the stored error code into the request state, defaulting to INTERNAL_ERROR", () => {
    const failed = { ...state, status: "failed" as const, error: "BMW down", errorCode: "UPSTREAM_ERROR" as const };
    const map = (value: LabourState) => toBmwRequestState(value, (...parts) => parts.join("/"), "bucket", { worker: null, stalled: false });
    expect(map(failed).error).toEqual({ code: "UPSTREAM_ERROR", message: "BMW down" });
    expect(map({ ...failed, errorCode: undefined }).error).toEqual({ code: "INTERNAL_ERROR", message: "BMW down" });
  });
});
