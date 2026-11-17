export interface TypekeyArtifactStore {
  objectKey(...parts: string[]): string;
  putJson(key: string, value: unknown): Promise<void>;
  putJsonCompact(key: string, value: unknown): Promise<void>;
  getJsonIfExists<T>(key: string): Promise<T | undefined>;
  listObjects(prefix: string): Promise<string[]>;
  deletePrefix(prefix: string): Promise<number>;
}
