import { NotFoundError, NotReadyError } from "@pablosla/core-reader/domain/errors";
import { createArchiveStream, type ArchiveSource } from "@pablosla/core-reader/infrastructure/s3/archive";
import type { LabourState } from "../domain/labour/labour-state.js";
import type { LabourInput } from "../domain/labour/types.js";
import { typekeyPathForJob } from "../application/typekey-path.js";

/** The ZIP of a completed request: every typekey folder it extracted. */
export function createLabourArchiveService(dependencies: { state(requestId: string): Promise<LabourState | null>; objectStorage: ArchiveSource & { objectKey(...parts: string[]): string }; s3Prefix: string }) {
  const { objectStorage } = dependencies;
return async function createLabourArchive(requestId: string) {
  const current = await dependencies.state(requestId);
  if (!current || !current.input || !current.typekeySummary) {
    throw new NotFoundError("Completed labour extraction not found", { requestId });
  }
  if (current.status !== "completed") throw new NotReadyError("Labour extraction archive is not ready", { requestId, status: current.status });

  const labourInput: LabourInput = {
    ...current.input,
    date: current.typekeySummary.date,
    typekeys: current.typekeySummary.typekeys.map(({ typekey, series, family, model }) => ({ typekey, series, family, ...(model ? { model } : {}) })),
  };
  const paths = current.typekeySummary.typekeys.flatMap((_entry, index) => {
    const path = typekeyPathForJob(labourInput, index);
    return path ? [objectStorage.objectKey(...path.split("/"))] : [];
  });
  const archive = await createArchiveStream(objectStorage, paths, dependencies.s3Prefix);
  if (!archive) throw new NotReadyError("Labour extraction has no downloadable artifacts", { requestId });
  return archive;
}

}
