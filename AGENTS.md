# BMW Reader engineering notes

- Bun + TypeScript strict + ESM NodeNext; relative TS imports include `.js` suffixes.
- This service discovers BMW models, downloads manufacturer source files and uploads them to the established S3 layout. Keep business transformations, SQL access and report generation out of this reader. Never check credentials into the repo or log tokens.
- BMW's documented global limit is 3 req/s. `src/infrastructure/bmw/rate-limit.ts` configures the core shared Redis rate limiter (reservoir) so `bmw-reader` processes in the deployment cannot exceed the configured rate. `BMW_RATE_LIMIT_PER_SEC` may be raised experimentally only with awareness that credentials are shared with production; traffic from other applications is outside the Redis limiter.
- API inputs are validated by the shared `@pablosla/core-reader` v1 contract and BMW-specific Zod schemas.
- Internal request states use `@pablosla/core-reader`'s `RequestStatus` as the source of truth; persist queue references as `queueJobId` and per-typekey details as `typekeySummary`.
- BMW authentication: client-credentials against the BMW authentication service (`emea.prod.alpha.sso.bmwgroup.com`), credentials in the form body, scope `machine2machine client_<client ID>`. The client ID is also the `x-apikey`, so there is no separate API-key setting. Validate credentials with `bun run check:bmw-auth`.
- BMW API requests use `typeCode` for all four data endpoints.
- 404s are treated as empty collections. Transient retries are bounded. Preserve the raw response and API response fields, including `displayType` and every `catalogPaths` value.
- Preserve the S3 typekey layout. The `{typekey}_completed.json` marker is a core manifest v2 (`buildExtractionManifest`, written last; BMW content under `details`); v1 markers already stored are still accepted via `parseExtractionManifest`. `bmw-transformer` consumes them directly.
- Shared infrastructure comes from `@pablosla/core-reader` 0.6.0 (pinned exactly): Redis client, worker runtime/lock/healthcheck, `startApi`, token pool, rate limiter, request index, cursor, S3 (`createAwsObjectStorage`, archive), logger, cancellation flags and run heartbeat. Do not copy those here; improve them in `reader-core`.
- The real `ApplicationError.code` of a failure is stored as `errorCode` and mapped to `error.code`; the default is `INTERNAL_ERROR`.
- `/v1/info` advertises the extra routes through `capabilities.models.availability` and `capabilities.archive.labours`.
