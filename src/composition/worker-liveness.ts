import type { Queue } from "bullmq";
import type { Redis } from "ioredis";
import type { WorkerLock } from "@pablosla/core-reader/infrastructure/redis/worker-lock";
import { LABOUR_QUEUE_NAME } from "../infrastructure/bullmq/labour-queue-policy.js";

/** What the API reports about the worker: its heartbeat and the queue counts. Concurrent callers share one read, which is cached for a second. */
export function createWorkerLiveness(dependencies: { redis: Redis; workerLock: WorkerLock; labourQueue: Pick<Queue, "getJobCounts">; concurrency: number }) {
  const { redis, workerLock, labourQueue } = dependencies;
  const JOB_CONCURRENCY = dependencies.concurrency;
let workerLivenessCache: { expiresAt: number; value: Awaited<ReturnType<typeof readWorkerLiveness>> } | undefined;
let workerLivenessInFlight: Promise<Awaited<ReturnType<typeof readWorkerLiveness>>> | undefined;
async function readWorkerLiveness() {
  const [heartbeat, ttl, queueCounts] = await Promise.all([
    redis.get(workerLock.heartbeatKey), redis.pttl(workerLock.heartbeatKey),
    labourQueue.getJobCounts("active", "waiting", "delayed", "failed", "completed"),
  ]);
  return { alive: ttl > 0, concurrency: JOB_CONCURRENCY, heartbeat: heartbeat ? new Date(Number(heartbeat)).toISOString() : null, ttlMs: ttl > 0 ? ttl : null, queue: LABOUR_QUEUE_NAME, queueCounts };
}

return async function workerLiveness() {
  if (workerLivenessCache && workerLivenessCache.expiresAt > Date.now()) return workerLivenessCache.value;
  if (workerLivenessInFlight) return workerLivenessInFlight;
  const request = readWorkerLiveness();
  workerLivenessInFlight = request;
  try {
    const value = await request;
    workerLivenessCache = { value, expiresAt: Date.now() + 1000 };
    return value;
  } finally {
    if (workerLivenessInFlight === request) workerLivenessInFlight = undefined;
  }
}

}
