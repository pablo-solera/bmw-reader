import { describe, expect, it } from "bun:test";
import { finishLabourUseCase, type FinishLabourDependencies } from "../src/application/use-cases/finish-labour.js";
import type { LabourState } from "../src/domain/labour/labour-state.js";

const input = { manufacturer: "BMW", series: "7", date: "20261009", typekeys: [{ typekey: "11EH", family: "G70" }] };
const running: LabourState = { requestId: "r", status: "running", stage: "x", progress: 50, createdAt: "2026-10-09T00:00:00.000Z", updatedAt: "now", typekeyPaths: ["p"] };

function fixture(state: LabourState | null, update?: FinishLabourDependencies["updateState"]) {
  const events: string[] = [];
  const guards: unknown[] = [];
  const dependencies: FinishLabourDependencies = {
    getState: async () => state,
    updateState: update ?? (async (_id, patch, ifMatches) => { events.push(`update:${String(patch.status ?? "paths")}`); guards.push(ifMatches); return { ...running, ...patch }; }),
    releaseTypekeyPaths: async () => { events.push("release"); },
    clearPaused: async () => { events.push("clearPaused"); },
    now: () => Date.parse("2026-10-09T00:01:00.000Z"),
    info: event => { events.push(`info:${event}`); },
  };
  return { dependencies, events, guards };
}

describe("finish labour use case", () => {
  it("completes a running request, guarded by the status it read", async () => {
    const { dependencies, events, guards } = fixture(running);
    const result = await finishLabourUseCase("r", input, [], dependencies);
    expect(result).toMatchObject({ kind: "labour", durationMs: 60000 });
    expect(events).toContain("update:completed");
    expect(guards[0]).toEqual({ status: "running" });
  });

  it("a request cancelled while its last typekey finished stays cancelled", async () => {
    for (const status of ["cancelling", "cancelled"] as const) {
      const { dependencies, events } = fixture({ ...running, status });
      await finishLabourUseCase("r", input, [], dependencies);
      expect(events).toEqual(["info:extraction_finish_skipped"]);
    }
  });

  it("does not complete a request whose state changed under it", async () => {
    const { dependencies, events } = fixture(running, async () => null);
    await finishLabourUseCase("r", input, [], dependencies);
    expect(events).toEqual(["info:extraction_finish_skipped"]);
  });
});
