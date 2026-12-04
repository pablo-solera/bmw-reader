// Checks the BMW credentials of the environment (the .env of this folder, or the variables already set) before a deployment.
//
//   bun run check:bmw-auth                  token request and introspection only (no quota of the data API is used)
//   bun run check:bmw-auth --data           also one call to each BMW product the reader uses, through the shared Redis limiter
//   bun run check:bmw-auth --data --typekey=CJ11
//
// Never prints the token or the client secret.
import { AccessTokenPool, TokenError, createAccessTokenProvider } from "@pablosla/core-reader/infrastructure/auth/token-pool";
import { createRedisClient } from "@pablosla/core-reader/infrastructure/redis/client";
import { createJsonLogger } from "@pablosla/core-reader/shared/logger";
import { loadConfig, requireBmwCredentials } from "../src/config.js";
import { BmwClient } from "../src/infrastructure/bmw/client.js";
import { createBmwRateLimiter } from "../src/infrastructure/bmw/rate-limit.js";
import { bmwIntrospectUrl, createBmwTokenRequest } from "../src/infrastructure/bmw/token-request.js";

const args = process.argv.slice(2);
const withData = args.includes("--data");
const typekey = args.find(arg => arg.startsWith("--typekey="))?.slice("--typekey=".length) ?? "CJ11";
const redisHost = (url: string) => { try { return new URL(url).host; } catch { return "redis"; } };
const mask = (value: unknown) => typeof value === "string" && value.length > 8 ? `${value.slice(0, 8)}…` : String(value ?? "-");
const ok = (message: string) => console.log(`  ✓ ${message}`);
const fail = (message: string): never => { console.error(`  ✗ ${message}`); process.exit(1); };

const settings = loadConfig(process.env);
const { clientId, clientSecret, tokenScope } = requireBmwCredentials(settings);
console.log("BMW authentication check");
console.log(`  token endpoint : ${settings.BMW_API_ACCESS_TOKEN_URL}`);
console.log(`  client id      : ${mask(clientId)}`);
console.log(`  scope          : machine2machine client_${mask(clientId)}`);
if (settings.BMW_API_ACCESS_TOKEN_URL.includes("/machine2machine/")) console.log("  ! This is the previous BMW endpoint, switched off after 31 December 2026.");

console.log("\n1. Token request");
let accessToken = "";
try {
  const token = await createBmwTokenRequest(settings)() as { access_token: string; expires_in?: string | number; token_type?: string; scope?: string };
  accessToken = token.access_token;
  ok(`token received (type ${token.token_type ?? "?"}, valid ${token.expires_in ?? "?"} s, scope "${(token.scope ?? "?").replaceAll(clientId, mask(clientId))}")`);
  if (token.scope && token.scope !== tokenScope) console.log(`  ! BMW granted a different scope than requested ("${tokenScope}")`);
} catch (error) {
  if (error instanceof TokenError) fail(`${error.message}${error.status === 401 || error.status === 400 ? " — check BMW_API_CLIENT_ID and BMW_API_CLIENT_SECRET" : ""}`);
  fail(error instanceof Error ? error.message : String(error));
}

console.log("\n2. Token introspection");
try {
  const response = await fetch(bmwIntrospectUrl(settings.BMW_API_ACCESS_TOKEN_URL), {
    method: "POST",
    headers: { "Content-Type": "application/x-www-form-urlencoded" },
    // The specification only lists "token", but the service also authenticates the client: without these it answers invalid_client.
    body: new URLSearchParams({ token: accessToken, client_id: clientId, client_secret: clientSecret }),
    signal: AbortSignal.timeout(settings.BMW_API_TIMEOUT_MS),
  });
  const info = await response.json().catch(() => ({})) as Record<string, unknown>;
  if (!response.ok) console.log(`  ! introspection answered HTTP ${response.status} (informative only)`);
  else {
    const secondsLeft = typeof info.exp === "number" ? Math.max(0, info.exp - Math.floor(Date.now() / 1000)) : undefined;
    if (info.active !== true) fail("BMW reports the token as not active");
    ok(`active token of client ${mask(info.client_id)}, realm ${String(info.realm ?? "?")}, ${secondsLeft === undefined ? "unknown validity" : `${secondsLeft} s left`}`);
  }
} catch (error) {
  console.log(`  ! introspection unavailable: ${error instanceof Error ? error.message : String(error)} (informative only)`);
}

if (!withData) {
  console.log("\nCredentials accepted. Run with --data to check the data APIs as well.");
  process.exit(0);
}

console.log(`\n3. Data APIs (typekey ${typekey}, through the shared limiter of ${redisHost(settings.REDIS_URL)})`);
const redis = createRedisClient(settings.REDIS_URL, { maxRetriesPerRequest: null });
try {
  const logger = createJsonLogger();
  const tokenProvider = createAccessTokenProvider(new AccessTokenPool(settings.BMW_API_TOKEN_POOL_SIZE, createBmwTokenRequest(settings)));
  const client = new BmwClient({ settings, language: settings.API_LANGUAGE, tokenProvider, rateLimiter: createBmwRateLimiter(redis, settings, logger) });
  const step = async <T>(label: string, run: () => Promise<T>, describe: (value: T) => string) => {
    try { ok(`${label}: ${describe(await run())}`); }
    catch (error) { fail(`${label}: ${error instanceof Error ? `${error.name}: ${error.message}` : String(error)}`); }
  };
  const catalog = await client.catalog(typekey) as Array<{ number?: string }>;
  ok(`Flat Rates catalog: ${Array.isArray(catalog) ? catalog.length : "?"} entries`);
  const hg = catalog.find(entry => typeof entry.number === "string" && /^[A-Za-z0-9_-]+$/.test(entry.number))?.number;
  if (!hg) fail("the catalog has no parts group to continue with");
  const flat = await client.flatRates(typekey, hg!) as { flatrateGroups?: Array<{ flatrates?: Array<{ awSheetOID?: string }> }> };
  const oids = (flat.flatrateGroups ?? []).flatMap(group => group.flatrates ?? []).flatMap(rate => rate.awSheetOID ? [rate.awSheetOID] : []);
  ok(`Flat rates of group ${hg}: ${flat.flatrateGroups?.length ?? 0} groups, ${oids.length} sheets`);
  if (oids[0]) {
    await step("inclusive positions", () => client.inklusivPositionen(typekey, oids[0]!), value => `${Array.isArray(value) ? value.length : "?"} entries`);
    await step("surrounding texts", () => client.umfasstTexte(typekey, oids[0]!), value => `${Array.isArray(value) ? value.length : "?"} entries`);
  }
  await step("Vehicle Identification", () => client.vehicleAttributes({ filterByBrand: "BMW" }), value => `answered (${Array.isArray(value) ? `${value.length} items` : `${Object.keys(value).length} fields`})`);
  console.log("\nCredentials accepted by the token service and by both BMW products.");
} finally {
  redis.disconnect();
}
process.exit(0);
