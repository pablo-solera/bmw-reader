import { randomUUID } from "node:crypto";
import type { Redis } from "ioredis";
import type { Logger } from "@pablosla/core-reader/application/ports/runtime";
import { createKeyspace } from "@pablosla/core-reader/infrastructure/redis/keyspace";
import type { TypekeyLocks } from "../application/ports/typekey-locks.js";
import type { TypekeyProgressStore } from "../application/ports/typekey-progress-store.js";
import { cleanupCancelledLabourUseCase } from "../application/use-cases/cleanup-cancelled-labour.js";
import { finalizeCancelledLabourUseCase } from "../application/use-cases/finalize-cancelled-labour.js";
import type { LabourState } from "../domain/labour/labour-state.js";
import type { LabourInput } from "../domain/labour/types.js";
import type { BmwObjectStorage } from "../infrastructure/s3/object-storage.js";

export type CancellationFinalizerDependencies = {
  redis: Redis;
  objectStorage: BmwObjectStorage;
  progressStore: TypekeyProgressStore;
  typekeyLocks: Pick<TypekeyLocks, "hashPath" | "release">;
  state(requestId: string): Promise<LabourState | null>;
  updateState(id: string, patch: Partial<LabourState>, ifMatches?: Partial<LabourState>): Promise<LabourState | null>;
  pausedJobs: { remove(requestId: string): Promise<void> };
  /** Core's flag (cleared after the cleanup) and the service wrapper that also forgets the active run. */
  coreCancellationFlags: { clear(requestId: string): Promise<void> };
  cancellationFlags: { clear(requestId: string): Promise<void> };
  logger: Logger;
};

/**
 * Ends a cancelled request: deletes what the request left incomplete, releases its locks and marks it cancelled.
 * Only one process cleans a request (a Redis lock); the others wait for the result.
 */
export function createCancellationFinalizer(dependencies: CancellationFinalizerDependencies) {
  const { redis, objectStorage, progressStore, typekeyLocks, state, updateState, pausedJobs, coreCancellationFlags, cancellationFlags, logger } = dependencies;
  const bmwKey = createKeyspace("bmw-reader");

  async function cleanupCancelledLabour(requestId: string, input: LabourInput) {
    try {
      return await cleanupCancelledLabourUseCase(requestId, input, {
        hasCompletionMarker: async (path, typekey) => {
          const prefix = objectStorage.objectKey(...path.split("/"));
          return Boolean(await objectStorage.getJsonIfExists(`${prefix}/${typekey}_completed.json`));
        },
        getOwnedLockHashes: async id => new Set(await redis.smembers(bmwKey("typekey-lock-owners", id))),
        isOwnedPath: (path, hashes) => hashes.has(typekeyLocks.hashPath(path)),
        deletePrefix: path => objectStorage.deletePrefix(objectStorage.objectKey(...path.split("/"))),
        clearProgress: path => progressStore.clear(path),
        releasePaths: typekeyLocks.release,
        recordIncompleteFailure: (path, id, message) => progressStore.recordIncompleteFailure(path, id, message),
        warn: (event, details) => logger.error(event, details),
      });
    } finally {
      await coreCancellationFlags.clear(requestId);
    }
  }

  async function finalizeCancelledJob(requestId: string, current: LabourState) {
    const lockKey = bmwKey("labour", requestId, "cancel-cleanup-lock");
    const lockToken = randomUUID();
    if (await redis.set(lockKey, lockToken, "PX", 15 * 60 * 1000, "NX") !== "OK") {
      for (let attempt = 0; attempt < 100; attempt++) {
        const latest = await state(requestId);
        if (latest?.status === "cancelled") return { cleanup: [], cleanupError: latest.error };
        await new Promise(resolve => setTimeout(resolve, 100));
      }
      throw new Error(`Timed out waiting for cancellation cleanup for ${requestId}`);
    }
    try {
      return await finalizeCancelledLabourUseCase(requestId, current, {
        updateState,
        cleanup: cleanupCancelledLabour,
        clearPaused: pausedJobs.remove,
        clearCancellationState: cancellationFlags.clear,
        log: logger.info,
      });
    } finally {
      await redis.eval("if redis.call('GET', KEYS[1]) == ARGV[1] then return redis.call('DEL', KEYS[1]) else return 0 end", 1, lockKey, lockToken);
    }
  }

  return finalizeCancelledJob;
}
