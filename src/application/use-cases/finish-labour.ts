import type { LabourState } from "../../domain/labour/labour-state.js";
import type { LabourInput } from "../../domain/labour/types.js";

export type FinishLabourDependencies = {
  getState(requestId: string): Promise<LabourState | null>;
  updateState(requestId: string, patch: Partial<LabourState>, ifMatches?: Partial<LabourState>): Promise<LabourState | null>;
  releaseTypekeyPaths(requestId: string, paths: string[]): Promise<void>;
  clearPaused(requestId: string): Promise<void>;
  now(): number;
  info(event: string, data: Record<string, unknown>): void;
};

export async function finishLabourUseCase(
  requestId: string,
  input: LabourInput,
  summaries: NonNullable<LabourState["typekeySummary"]>["typekeys"],
  dependencies: FinishLabourDependencies,
) {
  const before = await dependencies.getState(requestId);
  // A request that was cancelled while its last typekey finished stays cancelled.
  if (before && (before.status === "cancelling" || before.status === "cancelled")) {
    dependencies.info("extraction_finish_skipped", { requestId, status: before.status });
    return { kind: "labour", requestId, durationMs: 0 };
  }
  const startedAt = Date.parse(before?.createdAt ?? new Date(dependencies.now()).toISOString());
  const finished = await dependencies.updateState(requestId, {
    status: "completed",
    stage: "completed",
    progress: 100,
    error: undefined,
    errorCode: undefined,
    rateLimitInfo: undefined,
    typekeySummary: { typekeys: summaries, date: input.date, axCode: input.axCode },
  }, before ? { status: before.status } : {});
  if (!finished && before) {
    dependencies.info("extraction_finish_skipped", { requestId, status: "changed" });
    return { kind: "labour", requestId, durationMs: 0 };
  }
  const completedState = await dependencies.getState(requestId);
  if (completedState?.typekeyPaths?.length) await dependencies.releaseTypekeyPaths(requestId, completedState.typekeyPaths);
  await dependencies.updateState(requestId, { typekeyPaths: undefined });
  await dependencies.clearPaused(requestId);
  const durationMs = dependencies.now() - startedAt;
  dependencies.info("extraction_completed", { requestId, durationMs });
  return { kind: "labour", requestId, durationMs };
}
