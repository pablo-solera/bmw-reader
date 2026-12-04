import { loadConfig, storageIdentity, type AppConfig } from "../config.js";
import { createRedisClient } from "@pablosla/core-reader/infrastructure/redis/client";
import { createBmwRateLimiter } from "../infrastructure/bmw/rate-limit.js";
import { AccessTokenPool, createAccessTokenProvider } from "@pablosla/core-reader/infrastructure/auth/token-pool";
import { createBmwTokenRequest } from "../infrastructure/bmw/token-request.js";
import { BmwClient, BmwRateLimitWaitTimeoutError, type BmwClientOverrides } from "../infrastructure/bmw/client.js";
import { normalizeTypeResearchResponse } from "../infrastructure/bmw/type-research.js";
import type { TypeResearchQuery } from "../application/ports/vehicle-type-research.js";
import { createBmwObjectStorage } from "../infrastructure/s3/object-storage.js";
import { createApp } from "../app.js";
import { createParsedModelOptionsHandler } from "../interfaces/http/model-options-handler.js";
import { toBmwRequestState } from "../interfaces/http/state-mapper.js";
import type { LabourState } from "../domain/labour/labour-state.js";
import { getTypekeyAvailabilityUseCase, parseTypekeyAvailabilityQuery } from "../application/use-cases/get-typekey-availability.js";
import { createJobsRuntime } from "./jobs-runtime.js";
import { createTypekeyAvailability } from "./typekey-availability.js";
import { downloadLabourArtifactUseCase } from "../application/use-cases/download-labour-artifact.js";
import { buildBmwOpenApi, docsHtml } from "../interfaces/http/openapi.js";
import { RedisTypekeyProgressStore } from "../infrastructure/redis/typekey-progress-store.js";
import { createWorkerLock } from "@pablosla/core-reader/infrastructure/redis/worker-lock";
import { createJsonLogger } from "@pablosla/core-reader/shared/logger";
import { UnavailableError } from "@pablosla/core-reader/domain/errors";

export type BmwContainer = ReturnType<typeof createBmwContainer>;

export function createBmwContainer(settings: AppConfig = loadConfig(process.env)) {
  const logger = createJsonLogger();
  const redis = createRedisClient(settings.REDIS_URL, { maxRetriesPerRequest: null });
  const workerLock = createWorkerLock(redis, { namespace: "bmw-reader" });
  const rateLimiter = createBmwRateLimiter(redis, settings, logger);
  const tokenProvider = createAccessTokenProvider(new AccessTokenPool(settings.BMW_API_TOKEN_POOL_SIZE, createBmwTokenRequest(settings)));
  const objectStorage = createBmwObjectStorage(settings, undefined, logger);
  const progressStore = new RedisTypekeyProgressStore(redis, settings.STATE_TTL_SECONDS, storageIdentity(settings), settings.API_LANGUAGE);
  const createBmwClient = (overrides: BmwClientOverrides = {}) => new BmwClient({
    settings,
    language: overrides.language ?? settings.API_LANGUAGE,
    onRateLimitChange: overrides.onRateLimitChange,
    cancelSignal: overrides.cancelSignal,
    tokenProvider,
    rateLimiter,
  });
  const availability = createTypekeyAvailability({ redis, settings, createBmwClient });
  const jobs = createJobsRuntime({ logger, workerLock, settings, redis, objectStorage, progressStore, createBmwClient, availability });
  const discoverModelOptions = async (query: TypeResearchQuery) => {
      let raw: unknown;
      try {
        raw = await createBmwClient({ language: query.language }).vehicleAttributes(Object.fromEntries(Object.entries({
          filterByType: query.filterByType,
          filterByBrand: query.brand,
          filterByModelSeries: query.modelSeries,
          filterByDevelopmentCode: query.developmentCode,
        }).filter((entry): entry is [string, string] => typeof entry[1] === "string")), settings.BMW_MODEL_OPTIONS_RATE_LIMIT_WAIT_MS);
      } catch (error) {
        if (error instanceof BmwRateLimitWaitTimeoutError) {
          throw new UnavailableError("BMW model discovery is temporarily rate-limited", { retryAfterMs: error.waitTimeoutMs }, { cause: error });
        }
        throw error;
      }
      const normalized = normalizeTypeResearchResponse(raw);
      return { availableFilters: normalized.availableFilters as Record<string, unknown>, typekeys: normalized.typekeys, raw: normalized.raw };
  };
  const modelOptions = createParsedModelOptionsHandler(discoverModelOptions, key => redis.get(key), (key, value, expiry, ttl) => redis.set(key, value, expiry, ttl), settings.API_LANGUAGE);
    // The Express app is only built by the process that serves the API: a worker never needs it.
  let appInstance: ReturnType<typeof createApp> | undefined;
  const buildApp = () => createApp({
      readyChecks: { redis: () => redis.ping().then(() => undefined), s3: objectStorage.checkBucket, worker: jobs.readyCheck },
      openApi: buildBmwOpenApi(settings.PORT),
      docsHtml,
      modelOptions,
      typekeyAvailability: query => getTypekeyAvailabilityUseCase(parseTypekeyAvailabilityQuery(query, settings.API_LANGUAGE), { modelOptions, check: availability.check }),
      createLabour: jobs.enqueueLabour,
      listLabours: jobs.listLabours,
      getState: jobs.state,
      cancelLabour: jobs.cancelLabour,
      resumeLabour: jobs.resumeLabour,
      isLabourStalled: jobs.isLabourStalled,
      downloadArtifact: (requestId, name) => downloadLabourArtifactUseCase(requestId, name, {
        getState: jobs.state,
        getArtifact: objectStorage.getJsonIfExists,
        signDownload: objectStorage.signedDownload,
        objectKey: objectStorage.objectKey,
        bucket: settings.S3_BUCKET,
      }),
      createLabourArchive: jobs.createLabourArchive,
      async mapState(value: LabourState) {
        const [worker, stalled] = await Promise.all([jobs.workerLiveness(), jobs.isLabourStalled(value.requestId, value)]);
        return toBmwRequestState(value, objectStorage.objectKey, settings.S3_BUCKET, { worker, stalled });
      },
    });
  return { config: settings, logger, workerLock, redis, objectStorage, jobs, get app() { return appInstance ??= buildApp(); }, close: async () => { await jobs.labourQueue.close(); await redis.quit(); } };
}
