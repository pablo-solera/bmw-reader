import { ApplicationError } from "@pablosla/core-reader/domain/errors";
import type { LabourState } from "../../domain/labour/labour-state.js";
import type { LabourInput } from "../../domain/labour/types.js";
import { createLabourTypekeyJobId } from "../../domain/labour/labour-job-id.js";
import { requestProgress, typekeyProgressFraction } from "../../domain/labour/progress.js";
import { TypekeyCancelledByRequestError, TypekeyCatalogEmptyError, TypekeyOidFailuresError, TypekeyUnavailableError, errorCodeOf } from "../../domain/labour/errors.js";

export type TypekeyJobAttempt = { attemptsMade: number; attempts: number; id?: string };

export function isUnrecoverableTypekeyFailure(error: unknown) {
  return error instanceof Error && (
    ("retryWindowExhausted" in error && error.retryWindowExhausted === true) ||
    error instanceof TypekeyOidFailuresError ||
    error instanceof TypekeyUnavailableError ||
    error instanceof TypekeyCatalogEmptyError ||
    error instanceof TypekeyCancelledByRequestError ||
    (error instanceof ApplicationError && error.code !== "UPSTREAM_ERROR" && error.code !== "UNAVAILABLE")
  );
}

export type TypekeyDownloadResult = {
  paused?: boolean;
  hgs: number;
  awSheetOIDs: number;
  completedAwSheetOIDs: number;
  remainingAwSheetOIDs: number;
  failedOids?: Record<string, unknown>;
};

export type ProcessLabourTypekeyDependencies = {
  download(input: LabourInput, index: number, requestId: string, runId: string, replacementAttempt: boolean, onProgress: (event: { stage: string; completed: number; total: number; detail?: string; failed?: number; hgs?: number }) => Promise<void>): Promise<TypekeyDownloadResult>;
  state: {
    get(requestId: string): Promise<LabourState | null>;
    update(requestId: string, patch: Partial<LabourState>, ifMatches?: Partial<LabourState>): Promise<LabourState | null>;
    finish(requestId: string, input: LabourInput, summaries: NonNullable<LabourState["typekeySummary"]>["typekeys"]): Promise<unknown>;
  };
  cancellation: {
    finalize(requestId: string, state: LabourState): Promise<unknown>;
    isRequested(requestId: string): Promise<boolean>;
    isCancelledError(error: unknown): boolean;
  };
  worker: { isShuttingDown(): boolean; addPaused(requestId: string): Promise<void>; now(): number };
  typekeyLocks: {
    releaseCompletedPath(requestId: string, input: LabourInput, typekey: string): Promise<void>;
    releasePaths(requestId: string, paths: string[]): Promise<void>;
  };
  queue: { next(requestId: string, input: LabourInput, index: number, runId: string, jobId: string): Promise<void> };
  logger: { info(event: string, data: Record<string, unknown>): void; error(event: string, data: Record<string, unknown>): void };
  makeUnrecoverable(message: string, cause: unknown): Error;
};

export async function processLabourTypekeyUseCase(
  job: TypekeyJobAttempt,
  requestId: string,
  input: LabourInput,
  index: number,
  runId: string,
  replacementAttempt: boolean,
  dependencies: ProcessLabourTypekeyDependencies,
) {
  const entry = input.typekeys[index];
  if (!entry) throw new Error(`Missing model typekey at index ${index}`);
  // A job that is delivered again after its request ended (for example a cancellation whose cleanup was still pending) must not run it again.
  const existing = await dependencies.state.get(requestId);
  if (existing && (existing.status === "cancelled" || existing.status === "completed")) {
    dependencies.logger.info("labour_job_skipped_final_state", { requestId, status: existing.status });
    return { kind: "skipped", requestId, status: existing.status };
  }
  if (await dependencies.cancellation.isRequested(requestId)) {
    const current = await dependencies.state.get(requestId);
    if (current) await dependencies.cancellation.finalize(requestId, current);
    return { kind: "cancelled", requestId };
  }

  const startedAt = dependencies.worker.now();
  let currentHgs = 0;
  let progressQueue = Promise.resolve();
  try {
    const result = await dependencies.download(input, index, requestId, runId, replacementAttempt, event => {
      const update = progressQueue.then(async () => {
      if (event.stage !== "aw-sheet-details") await dependencies.state.update(requestId, { rateLimitInfo: undefined });
      const current = await dependencies.state.get(requestId);
      const existing = current?.typekeySummary?.typekeys ?? [];
      currentHgs = event.hgs ?? currentHgs;
      const summary = {
        typekey: entry.typekey,
        series: entry.series ?? input.series,
        family: entry.family,
        model: entry.model ?? input.model,
        hgs: currentHgs,
        awSheetOIDs: event.total,
        completedAwSheetOIDs: event.completed,
        remainingAwSheetOIDs: Math.max(0, event.total - event.completed),
        failedOids: event.failed ?? 0,
      };
      const cancelling = await dependencies.cancellation.isRequested(requestId);
      const nextStatus = cancelling ? "cancelling" : dependencies.worker.isShuttingDown() && event.stage === "aw-sheet-details" ? "paused" : "running";
      await dependencies.state.update(requestId, {
        status: nextStatus,
        stage: cancelling ? `${entry.typekey}:cancelling` : nextStatus === "paused" ? `${entry.typekey}:pausing` : `${entry.typekey}:${event.stage}`,
        progress: requestProgress(index, input.typekeys.length, typekeyProgressFraction(event.stage, event.completed, event.total), current?.progress),
        typekeySummary: { typekeys: [...existing.filter(item => item.typekey !== entry.typekey), summary], date: input.date, axCode: input.axCode },
      }, current ? { status: current.status } : {});
      if (event.stage === "aw-sheet-details") dependencies.logger.info("typekey_progress", { requestId, typekey: entry.typekey, completed: event.completed, total: event.total, failed: event.failed ?? 0 });
      });
      progressQueue = update.catch(() => undefined);
      // Progress is informative: a Redis blip while saving it must not fail the typekey that is being downloaded.
      return update.catch(error => dependencies.logger.error("progress_update_failed", { requestId, typekey: entry.typekey, error: error instanceof Error ? error.message : String(error) }));
    });

    if (await dependencies.cancellation.isRequested(requestId)) {
      const current = await dependencies.state.get(requestId);
      if (current) await dependencies.cancellation.finalize(requestId, current);
      return { kind: "cancelled", requestId, typekey: entry.typekey };
    }
    const current = await dependencies.state.get(requestId);
    const summariesBefore = current?.typekeySummary?.typekeys ?? [];
    if (result.paused) {
      const summary = { typekey: entry.typekey, series: entry.series ?? input.series, family: entry.family, model: entry.model ?? input.model, hgs: result.hgs, awSheetOIDs: result.awSheetOIDs, completedAwSheetOIDs: result.completedAwSheetOIDs, remainingAwSheetOIDs: result.remainingAwSheetOIDs, failedOids: Object.keys(result.failedOids ?? {}).length };
      await dependencies.state.update(requestId, { status: "paused", stage: `${entry.typekey}:paused`, typekeySummary: { typekeys: [...summariesBefore.filter(item => item.typekey !== entry.typekey), summary], date: input.date, axCode: input.axCode } });
      await dependencies.worker.addPaused(requestId);
      dependencies.logger.info("extraction_paused", { requestId, typekey: entry.typekey, remaining: result.remainingAwSheetOIDs });
      return { kind: "paused", requestId, typekey: entry.typekey, remaining: result.remainingAwSheetOIDs };
    }

    dependencies.logger.info("typekey_completed", { requestId, typekey: entry.typekey, hgs: result.hgs, awSheetOIDs: result.awSheetOIDs, durationMs: dependencies.worker.now() - startedAt });
    await dependencies.typekeyLocks.releaseCompletedPath(requestId, input, entry.typekey);
    const summaries = [...(current?.typekeySummary?.typekeys ?? []).filter(item => item.typekey !== entry.typekey), { typekey: entry.typekey, series: entry.series ?? input.series, family: entry.family, model: entry.model ?? input.model, hgs: result.hgs, awSheetOIDs: result.awSheetOIDs, completedAwSheetOIDs: result.completedAwSheetOIDs, remainingAwSheetOIDs: 0, failedOids: 0 }];
    if (index + 1 < input.typekeys.length) {
      const nextJobId = createLabourTypekeyJobId(requestId, runId, index + 1);
      await dependencies.state.update(requestId, { status: "running", progress: Math.floor((index + 1) / input.typekeys.length * 100), stage: `${entry.typekey}:completed`, typekeySummary: { typekeys: summaries, date: input.date, axCode: input.axCode }, queueJobId: nextJobId });
      await dependencies.queue.next(requestId, input, index + 1, runId, nextJobId);
      return { kind: "typekey", requestId, typekey: entry.typekey, nextTypekey: input.typekeys[index + 1]!.typekey };
    }
    return dependencies.state.finish(requestId, input, summaries);
  } catch (error) {
    if (dependencies.cancellation.isCancelledError(error) || await dependencies.cancellation.isRequested(requestId)) {
      const current = await dependencies.state.get(requestId);
      if (current) await dependencies.cancellation.finalize(requestId, current);
      return { kind: "cancelled", requestId, typekey: entry.typekey };
    }
    const unrecoverable = isUnrecoverableTypekeyFailure(error);
    const retrying = !unrecoverable && job.attemptsMade + 1 < job.attempts;
    const lastState = await dependencies.state.get(requestId);
    await dependencies.state.update(requestId, { status: retrying ? "queued" : "failed", stage: retrying ? `${entry.typekey}:retrying` : `${entry.typekey}:failed`, progress: lastState?.progress ?? null, error: error instanceof Error ? error.message : String(error), errorCode: errorCodeOf(error) });
    if (retrying && job.id) await dependencies.state.update(requestId, { queueJobId: job.id });
    if (!retrying) {
      const failedState = await dependencies.state.get(requestId);
      if (failedState?.typekeyPaths?.length) await dependencies.typekeyLocks.releasePaths(requestId, failedState.typekeyPaths);
      await dependencies.state.update(requestId, { typekeyPaths: undefined });
    }
    dependencies.logger.error(retrying ? "typekey_attempt_failed" : "typekey_failed", { requestId, typekey: entry.typekey, attempt: job.attemptsMade + 1, willRetry: retrying, error: error instanceof Error ? error.message : String(error) });
    if (unrecoverable) throw dependencies.makeUnrecoverable(error instanceof Error ? `${error.name}: ${error.message}` : String(error), error);
    throw error;
  }
}
