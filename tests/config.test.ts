import { readFileSync } from "node:fs";
import { describe, expect, test } from "bun:test";
import { loadConfig } from "../src/config.js";

function envFile(path: string) {
  return Object.fromEntries(readFileSync(path, "utf8").split(/\r?\n/).filter(line => line.trim() && !line.startsWith("#")).map(line => {
    const at = line.indexOf("=");
    return [line.slice(0, at), line.slice(at + 1)];
  }));
}

describe("configuration", () => {
  test(".env.example, copied as it is, starts the service with the defaults for its blank values", () => {
    const settings = loadConfig(envFile(".env.example"));
    expect(settings.BMW_API_BASE_URL).toBe("https://apim.bmwgroup.com/aftersales/flatrates/v1");
    expect(settings.S3_BUCKET).toBe("magnets-reader-dev");
    expect(settings.S3_ENDPOINT).toBeUndefined();
    expect(settings.S3_PREFIX).toBe("");
  });

  test("an empty value never overrides a default", () => {
    expect(loadConfig({ S3_BUCKET: "", API_LANGUAGE: "" }).API_LANGUAGE).toBe("en-GB");
  });
});
