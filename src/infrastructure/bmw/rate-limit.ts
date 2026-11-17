import { createRedisRateLimiter, type RateLimitRedis } from "@pablosla/core-reader/infrastructure/redis/rate-limiter";
import type { Logger } from "@pablosla/core-reader/application/ports/runtime";

export type RateLimitSettings = { BMW_RATE_LIMIT_PER_SEC: number; BMW_RATE_LIMIT_MAX_COOLDOWN_MS: number; BMW_RATE_LIMIT_MIN_TIME_MS: number };

/** Maps the BMW settings onto the shared core limiter; keys stay under `bmw-reader:rate:*` and the warning event is `bmw_rate_limited`. */
export function createBmwRateLimiter(client: RateLimitRedis, settings: RateLimitSettings, logger?: Pick<Logger, "warn">) {
  return createRedisRateLimiter(client, {
    namespace: "bmw-reader", eventPrefix: "bmw", logger,
    perSecond: settings.BMW_RATE_LIMIT_PER_SEC, maxCooldownMs: settings.BMW_RATE_LIMIT_MAX_COOLDOWN_MS, minTimeMs: settings.BMW_RATE_LIMIT_MIN_TIME_MS,
  });
}
