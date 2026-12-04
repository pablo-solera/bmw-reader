import { relativeTypekeyPath } from "./typekey-path.js";
import type { TypekeyExtractionInput, LabourState } from "../domain/labour/labour-state.js";

/** What a request offers for download: each typekey's folder and its completion marker. */
export function typekeyArtifacts(input: TypekeyExtractionInput, summaries: NonNullable<LabourState["typekeySummary"]>["typekeys"], objectKeyFor: (...parts: string[]) => string, bucket: string) {
  return summaries.flatMap(summary => {
    const key = relativeTypekeyPath("BMW", input.manufacturer, summary.series ?? input.series ?? "", summary.family, input.date ?? new Date().toISOString().slice(0, 10).replace(/-/g, ""), summary.typekey);
    return [
      { name: summary.typekey, kind: "prefix" as const, primary: false, location: { bucket, key: objectKeyFor(...key.split("/")) } },
      { name: `${summary.typekey}_completed.json`, kind: "file" as const, contentType: "application/json", primary: false, location: { bucket, key: objectKeyFor(...key.split("/"), `${summary.typekey}_completed.json`) } },
    ];
  });
}
