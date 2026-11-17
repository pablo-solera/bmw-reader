import type { S3ClientConfig } from "@aws-sdk/client-s3";
import { createAwsObjectStorage } from "@pablosla/core-reader/infrastructure/s3/aws-storage";
import type { Logger } from "@pablosla/core-reader/application/ports/runtime";
import type { AppConfig } from "../../config.js";

export type BmwObjectStorage = ReturnType<typeof createBmwObjectStorage>;

const trimSlashes = (value: string) => value.replace(/\\/g, "/").replace(/^\/+|\/+$/g, "");

// Core AWS storage plus the BMW rule: only typekey folders (BMW/<manufacturer>/labour/<series>/<family>/<YYYYMMDD>/<typekey>) may be deleted.
export function createBmwObjectStorage(settings: AppConfig, requestHandler?: S3ClientConfig["requestHandler"], logger?: Pick<Logger, "info">) {
  function isTypekeyPrefix(prefix: string) {
    const normalized = trimSlashes(prefix);
    const configuredPrefix = trimSlashes(settings.S3_PREFIX);
    if (!normalized || (configuredPrefix && !normalized.startsWith(`${configuredPrefix}/`))) return false;
    const parts = normalized.slice(configuredPrefix ? configuredPrefix.length + 1 : 0).split("/");
    return parts.length === 7 && parts[2] === "labour" && /^\d{8}$/.test(parts[5]!) && /^[A-Z0-9]{4}$/.test(parts[6]!);
  }
  const storage = createAwsObjectStorage({
    bucket: settings.S3_BUCKET, region: settings.S3_REGION, endpoint: settings.S3_ENDPOINT, forcePathStyle: settings.s3ForcePathStyle,
    accessKeyId: settings.S3_ACCESS_KEY, secretAccessKey: settings.S3_SECRET_ACCESS_KEY, prefix: settings.S3_PREFIX,
    autoCreateBucket: settings.s3AutoCreateBucket, isDeletablePrefix: isTypekeyPrefix, maxListedObjects: 100_000, logger,
  }, requestHandler);
  return { ...storage, isTypekeyPrefix };
}
