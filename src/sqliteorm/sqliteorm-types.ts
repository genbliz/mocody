import type { IMocodyQueryDefinition } from "../type";

export type MangoScalar = string | number | boolean | null;
// export type MangoOperators<T = any> = IMocodyQueryConditionParams<T>;
export type MangoSort = string | Record<string, "asc" | "desc">;

export interface MangoQuery<T = any> {
  selector?: IMocodyQueryDefinition<T>;
  fields?: string[];
  sort?: MangoSort[];
  limit?: number;
  skip?: number;
}

export type SqlParam = string | number | null;

export interface PeriodicSyncOptions<T extends {} = {}> {
  /** Time in ms between successful syncs (default: 5 minutes) */
  normalInterval?: number;
  /** Maximum backoff delay in ms (default: 10 minutes) */
  maxBackoff?: number;
  /** Custom backoff function receiving the previous delay in ms */
  back_off_function?: (delay: number) => number;
  /** Optional PouchDB sync options (e.g., filter, batch_size) */
  syncOptions?: PouchDB.Replication.SyncOptions;
  /** Optional callback triggered on successful sync */
  onSuccess?: (result: PouchDB.Replication.SyncResultComplete<T>) => void;
  /** Optional callback triggered on sync failure */
  onError?: (error: unknown, nextRetryMs: number) => void;
}

export interface PeriodicSyncController {
  /** Stops future syncs and cancels any currently running sync */
  stop: () => void;
}
