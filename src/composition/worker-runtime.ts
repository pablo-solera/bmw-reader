import { createWorkerRuntime as startWorkerRuntime } from "@pablosla/core-reader/infrastructure/redis/worker-runtime";
import type { Worker } from "bullmq";
import type { BmwContainer } from "./container.js";
import { LABOUR_QUEUE_NAME } from "../infrastructure/bullmq/labour-queue-policy.js";

/** Starts the single worker: singleton lock + heartbeat, startup recovery, the BullMQ worker and a graceful shutdown. */
export async function createWorkerRuntime(container: BmwContainer) {
  const { jobs, workerLock, logger } = container;
  return startWorkerRuntime({
    service: "bmw-reader", queueName: LABOUR_QUEUE_NAME, workerLock, logger,
    prepare: () => container.objectStorage.ensureBucket(),
    createWorker: () => jobs.createLabourWorker() as Promise<Worker>,
    recover: async () => {
      await jobs.ensureLabourIndex();
      await jobs.recoverCancelledLabours();
      return jobs.resumePausedJobs();
    },
    onShuttingDown: () => jobs.setWorkerShuttingDown(true),
    close: () => container.close(),
  });
}
