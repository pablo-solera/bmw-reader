import packageJson from "../package.json" with { type: "json" };

/** The version of this reader, taken from package.json so it cannot fall behind a release. */
export const READER_VERSION: string = packageJson.version;
