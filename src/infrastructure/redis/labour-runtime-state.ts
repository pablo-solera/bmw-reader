import type { Redis } from "ioredis";
import { createKeyspace } from "@pablosla/core-reader/infrastructure/redis/keyspace";

/** Request ids paused by a worker shutdown, resumed on the next startup. */
export function createPausedJobs(redis: Redis, ttlSeconds: number) {
  const pausedKey = createKeyspace("bmw-reader")("labours", "paused");
  return {
    add: async (requestId: string) => { await redis.sadd(pausedKey, requestId); await redis.expire(pausedKey, ttlSeconds); },
    remove: async (requestId: string) => { await redis.srem(pausedKey, requestId); },
    list: () => redis.smembers(pausedKey),
  };
}
