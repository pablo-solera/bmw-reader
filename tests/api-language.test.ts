import { describe, expect, test } from "bun:test";
import { loadConfig } from "../src/config.js";
import { parseTypekeyAvailabilityQuery } from "../src/application/use-cases/get-typekey-availability.js";
import { createParsedModelOptionsHandler } from "../src/interfaces/http/model-options-handler.js";

describe("API_LANGUAGE", () => {
  test("defaults to en-GB and can be set per deployment", () => {
    expect(loadConfig({}).API_LANGUAGE).toBe("en-GB");
    expect(loadConfig({ API_LANGUAGE: "es-ES" }).API_LANGUAGE).toBe("es-ES");
  });

  test("no longer reads BMW_API_LANGUAGE", () => {
    expect(loadConfig({ BMW_API_LANGUAGE: "es-ES" }).API_LANGUAGE).toBe("en-GB");
  });

  test("is the language of a typekey availability request without one", () => {
    const query = { typekey: "YM13", series: "6'", developmentCode: "F13" };
    expect(parseTypekeyAvailabilityQuery(query, "es-ES").language).toBe("es-ES");
    expect(parseTypekeyAvailabilityQuery({ ...query, language: "de-DE" }, "es-ES").language).toBe("de-DE");
  });

  test("is the language of a model options request without one", async () => {
    const handler = createParsedModelOptionsHandler(
      async query => ({ availableFilters: {}, typekeys: [{ typekey: "11EH", family: "G70" }], raw: query }),
      async () => null,
      async () => undefined,
      "es-ES",
    );
    expect(await handler({ modelSeries: "7", includeRaw: "true" })).toMatchObject({ raw: { language: "es-ES" } });
    expect(await handler({ modelSeries: "7", includeRaw: "true", language: "en-GB" })).toMatchObject({ raw: { language: "en-GB" } });
  });
});
