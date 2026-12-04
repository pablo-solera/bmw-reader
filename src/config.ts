import { z } from "zod";
import { withoutEmptyValues } from "@pablosla/core-reader/shared/env";

const envSchema = z.object({
  HOST: z.string().default("127.0.0.1"),
  PORT: z.coerce.number().int().positive().default(3004),
  REDIS_URL: z.string().default("redis://127.0.0.1:6379"),
  STATE_TTL_SECONDS: z.coerce.number().int().positive().default(604800),
  BMW_API_ACCESS_TOKEN_URL: z.string().url().default("https://emea.prod.alpha.sso.bmwgroup.com/auth/oauth2/realms/root/realms/alpha/access_token"),
  BMW_API_CLIENT_ID: z.string().default(""),
  BMW_API_CLIENT_SECRET: z.string().default(""),
  BMW_API_BASE_URL: z.string().url().default("https://apim.bmwgroup.com/aftersales/flatrates/v1"),
  BMW_VEHICLE_ID_BASE_URL: z.string().url().default("https://apim.bmwgroup.com/aftersales/vehicle-identification/type-research/v1"),
  BMW_API_TIMEOUT_MS: z.coerce.number().int().positive().default(10000),
  BMW_MODEL_OPTIONS_RATE_LIMIT_WAIT_MS: z.coerce.number().int().positive().default(2000),
  BMW_API_TOKEN_POOL_SIZE: z.coerce.number().int().positive().max(10).default(10),
  API_LANGUAGE: z.string().default("en-GB"),
  BMW_RATE_LIMIT_PER_SEC: z.coerce.number().int().positive().max(20).default(3),
  BMW_RATE_LIMIT_MAX_COOLDOWN_MS: z.coerce.number().int().positive().default(1800000),
  BMW_RATE_LIMIT_MIN_TIME_MS: z.coerce.number().int().nonnegative().default(25),
  BMW_AW_SHEET_CONCURRENCY: z.coerce.number().int().positive().max(20).default(8),
  BMW_5XX_RETRY_WINDOW_MS: z.coerce.number().int().positive().default(600000),
  BMW_RATE_LIMIT_RETRY_WINDOW_MS: z.coerce.number().int().positive().default(1800000),
  S3_ENDPOINT: z.string().url().optional(),
  S3_REGION: z.string().default("us-east-1"),
  S3_ACCESS_KEY: z.string().default(""),
  S3_SECRET_ACCESS_KEY: z.string().default(""),
  S3_BUCKET: z.string().default("magnets-reader-dev"),
  S3_PREFIX: z.string().default(""),
  S3_FORCE_PATH_STYLE: z.enum(["true", "false"]).default("true"),
  S3_AUTO_CREATE_BUCKET: z.enum(["true", "false"]).default("false"),
});

/** Where the files live: bucket and prefix. Redis locks and checkpoints are keyed by it so two deployments sharing a Redis but not an S3 location never block each other. */
export const storageIdentity = (settings: Pick<AppConfig, "S3_BUCKET" | "S3_PREFIX">) => settings.S3_PREFIX ? `${settings.S3_BUCKET}/${settings.S3_PREFIX}` : settings.S3_BUCKET;

export type AppConfig = z.infer<typeof envSchema> & { s3ForcePathStyle: boolean; s3AutoCreateBucket: boolean };

export function loadConfig(env: NodeJS.ProcessEnv): AppConfig {
  // A blank line of .env.example (BMW_API_BASE_URL=, S3_BUCKET=) means "not set", so the default applies.
  const raw = envSchema.parse(withoutEmptyValues(env));
  return { ...raw, s3ForcePathStyle: raw.S3_FORCE_PATH_STYLE === "true", s3AutoCreateBucket: raw.S3_AUTO_CREATE_BUCKET === "true" };
}

/**
 * BMW identifies the client with a single value: the client ID received from BMW is also the API key (`x-apikey`), and the
 * token request must ask for the scope "machine2machine client_<client ID>".
 */
export function requireBmwCredentials(settings: Pick<AppConfig, "BMW_API_CLIENT_ID" | "BMW_API_CLIENT_SECRET">) {
  const clientId = settings.BMW_API_CLIENT_ID.trim();
  const clientSecret = settings.BMW_API_CLIENT_SECRET;
  if (!clientId || !clientSecret) throw new Error("BMW_API_CLIENT_ID and BMW_API_CLIENT_SECRET are required");
  return { clientId, clientSecret, apiKey: clientId, tokenScope: `machine2machine client_${clientId}` };
}
