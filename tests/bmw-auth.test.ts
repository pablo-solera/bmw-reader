import { describe, expect, spyOn, test, afterEach } from "bun:test";
import { TokenError } from "@pablosla/core-reader/infrastructure/auth/token-pool";
import { loadConfig, requireBmwCredentials } from "../src/config.js";
import { bmwIntrospectUrl, createBmwTokenRequest } from "../src/infrastructure/bmw/token-request.js";
import { BmwClient } from "../src/infrastructure/bmw/client.js";

const CLIENT_ID = "11111111-2222-3333-4444-555555555555";
const credentials = { BMW_API_CLIENT_ID: CLIENT_ID, BMW_API_CLIENT_SECRET: "the-secret" };

afterEach(() => { spyOn(globalThis, "fetch").mockRestore?.(); });

describe("BMW authentication settings", () => {
  test("uses the new BMW authentication service by default", () => {
    const settings = loadConfig({});
    expect(settings.BMW_API_ACCESS_TOKEN_URL).toBe("https://emea.prod.alpha.sso.bmwgroup.com/auth/oauth2/realms/root/realms/alpha/access_token");
    expect(settings.BMW_API_ACCESS_TOKEN_URL).not.toContain("machine2machine/access_token");
  });

  test("the client ID is also the API key and the scope is built from it", () => {
    expect(requireBmwCredentials(loadConfig(credentials))).toEqual({
      clientId: CLIENT_ID,
      clientSecret: "the-secret",
      apiKey: CLIENT_ID,
      tokenScope: `machine2machine client_${CLIENT_ID}`,
    });
  });

  test("needs only the client ID and the client secret", () => {
    expect(() => requireBmwCredentials(loadConfig({}))).toThrow("BMW_API_CLIENT_ID and BMW_API_CLIENT_SECRET are required");
    expect(() => requireBmwCredentials(loadConfig({ BMW_API_CLIENT_ID: CLIENT_ID }))).toThrow("BMW_API_CLIENT_SECRET");
    expect(() => requireBmwCredentials(loadConfig({ BMW_API_CLIENT_SECRET: "the-secret" }))).toThrow("BMW_API_CLIENT_ID");
  });

  test("ignores whitespace around the client ID", () => {
    expect(requireBmwCredentials(loadConfig({ ...credentials, BMW_API_CLIENT_ID: `  ${CLIENT_ID}\n` })).apiKey).toBe(CLIENT_ID);
  });
});

describe("BMW token request", () => {
  function tokenRequest(response: () => Response) {
    const calls: Array<{ url: string; init: RequestInit }> = [];
    const fetcher = (async (url: string | URL | Request, init?: RequestInit) => { calls.push({ url: String(url), init: init ?? {} }); return response(); }) as typeof fetch;
    return { calls, request: createBmwTokenRequest(loadConfig(credentials), fetcher) };
  }

  test("posts the form the BMW specification asks for, with the credentials in the body", async () => {
    const { calls, request } = tokenRequest(() => Response.json({ access_token: "tok", expires_in: "7199", token_type: "Bearer", scope: "machine2machine" }));

    expect(await request()).toMatchObject({ access_token: "tok", expires_in: "7199" });

    expect(calls).toHaveLength(1);
    expect(calls[0]!.url).toBe("https://emea.prod.alpha.sso.bmwgroup.com/auth/oauth2/realms/root/realms/alpha/access_token");
    expect(calls[0]!.init.method).toBe("POST");
    const headers = calls[0]!.init.headers as Record<string, string>;
    expect(headers["Content-Type"]).toBe("application/x-www-form-urlencoded");
    expect(headers.Authorization).toBeUndefined();
    const form = calls[0]!.init.body as URLSearchParams;
    expect(Object.fromEntries(form)).toEqual({
      grant_type: "client_credentials",
      scope: `machine2machine client_${CLIENT_ID}`,
      client_id: CLIENT_ID,
      client_secret: "the-secret",
    });
  });

  test("reports a rejected client without retrying and without leaking the secret", async () => {
    const { calls, request } = tokenRequest(() => Response.json({ error: "invalid_client", error_description: "Client authentication failed" }, { status: 401 }));
    const failure = await request().then(() => undefined, error => error as unknown);
    expect(failure).toBeInstanceOf(TokenError);
    if (!(failure instanceof TokenError)) throw new Error("unreachable");
    expect(failure.message).toContain("HTTP 401");
    expect(failure.message).toContain("Client authentication failed");
    expect(failure.message).not.toContain("the-secret");
    expect(failure.status).toBe(401);
    expect(failure.transient).toBe(false);
    expect(calls).toHaveLength(1);
  });

  test("fails when the credentials are missing instead of calling BMW", async () => {
    let called = false;
    const request = createBmwTokenRequest(loadConfig({}), (async () => { called = true; return Response.json({}); }) as unknown as typeof fetch);
    expect(() => request()).toThrow("BMW_API_CLIENT_ID and BMW_API_CLIENT_SECRET are required");
    expect(called).toBe(false);
  });
});

describe("BMW token introspection URL", () => {
  test("is derived from the token URL", () => {
    expect(bmwIntrospectUrl(loadConfig({}).BMW_API_ACCESS_TOKEN_URL)).toBe("https://emea.prod.alpha.sso.bmwgroup.com/auth/oauth2/realms/root/realms/alpha/introspect");
    expect(() => bmwIntrospectUrl("https://example.test/token")).toThrow("/access_token");
  });
});

describe("BMW data requests", () => {
  test("send the client ID as the API key next to the Bearer token", async () => {
    const seen: Array<Record<string, string>> = [];
    spyOn(globalThis, "fetch").mockImplementation((async (_url: unknown, init?: RequestInit) => {
      seen.push(init?.headers as Record<string, string>);
      return Response.json([]);
    }) as typeof fetch);
    const client = new BmwClient({
      settings: loadConfig({ ...credentials, BMW_API_TIMEOUT_MS: "500" }),
      language: "en-GB",
      tokenProvider: { getAccessToken: async () => "tok", renewAccessToken: async () => "tok2" } as never,
      rateLimiter: { acquire: async () => undefined, report429: async () => ({ waitMs: 0, count: 1 }) },
    });

    await client.catalog("11EH");

    expect(seen[0]).toMatchObject({ Authorization: "Bearer tok", "x-apikey": CLIENT_ID, Accept: "application/json" });
  });
});
