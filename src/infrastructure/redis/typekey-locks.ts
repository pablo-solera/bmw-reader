import { createFolderLocks, type FolderLockRedis } from "@pablosla/core-reader/infrastructure/redis/folder-locks";
import type { TypekeyLocks } from "../../application/ports/typekey-locks.js";
import { typekeyPathForJob } from "../../application/typekey-path.js";
import type { LabourInput } from "../../domain/labour/types.js";

export type TypekeyLockRedis = FolderLockRedis;

/**
 * Typekey folders are locked with core's folder locks. The Redis keys are the ones this reader has always used
 * (`bmw-reader:typekey-lock:{hash}` and `bmw-reader:typekey-lock-owners:{requestId}`), so a deployment that upgrades keeps its locks.
 */
export function createRedisTypekeyLocks(client: TypekeyLockRedis, storageIdentity: string, ttlSeconds: number): TypekeyLocks {
  const locks = createFolderLocks(client, { namespace: "bmw-reader", bucket: storageIdentity, ttlSeconds, kind: "typekey-lock" });
  return {
    hashPath: locks.hashPath,
    async claim(requestId: string, input: LabourInput) {
      const paths = input.typekeys.map((_item, index) => typekeyPathForJob(input, index)).filter((path): path is string => Boolean(path));
      return locks.claim(requestId, paths);
    },
    release: (requestId, paths) => locks.release(requestId, paths),
    renew: requestId => locks.renew(requestId),
  };
}
