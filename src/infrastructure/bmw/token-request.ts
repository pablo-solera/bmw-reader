import { createClientCredentialsRequest } from "@pablosla/core-reader/infrastructure/auth/token-pool";
import { requireBmwCredentials, type AppConfig } from "../../config.js";

type TokenSettings = Pick<AppConfig, "BMW_API_ACCESS_TOKEN_URL" | "BMW_API_TIMEOUT_MS" | "BMW_API_CLIENT_ID" | "BMW_API_CLIENT_SECRET">;

/**
 * The OAuth client-credentials request of the BMW authentication service (emea.prod.alpha.sso.bmwgroup.com): a form with
 * grant_type, scope, client_id and client_secret. The credentials are checked when the token is requested, not on start-up,
 * so a process without them can still serve what does not need BMW.
 */
export function createBmwTokenRequest(settings: TokenSettings, fetchImpl?: typeof fetch) {
  return () => {
    const { clientId, clientSecret, tokenScope } = requireBmwCredentials(settings);
    return createClientCredentialsRequest({
      tokenUrl: settings.BMW_API_ACCESS_TOKEN_URL,
      clientId,
      clientSecret,
      scope: tokenScope,
      authStyle: "body",
      timeoutMs: settings.BMW_API_TIMEOUT_MS,
      label: "BMW",
      ...(fetchImpl ? { fetch: fetchImpl } : {}),
    })();
  };
}

/** The token-introspection endpoint sits next to the token endpoint of the BMW authentication service. */
export function bmwIntrospectUrl(tokenUrl: string) {
  if (!/\/access_token$/.test(tokenUrl)) throw new Error("The token URL must end in /access_token");
  return tokenUrl.replace(/\/access_token$/, "/introspect");
}
