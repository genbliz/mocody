import type { IMocodyKeyConditionParams, IMocodyQueryDefinition } from "../type";

export type ISqliteOrmMangoScalar = string | number | boolean | null;
export type ISqliteOrmFieldSort = Record<string, "asc" | "desc">;
type ISqliteOrmSelector<T = any> = IMocodyQueryDefinition<T> & IMocodyKeyConditionParams<T>;

export interface ISqliteOrmMangoQuery<T = any> {
  selector?: ISqliteOrmSelector<T>;
  fields?: string[];
  sort?: ISqliteOrmFieldSort[];
  useIndex?: string;
  limit?: number;
  skip?: number;
}

export type ISqliteOrmSqlParam = string | number | null;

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
  onSuccess?: (result: any) => void;
  /** Optional callback triggered on sync failure */
  onError?: (error: unknown, nextRetryMs: number) => void;
}

export interface PeriodicSyncController {
  /** Stops future syncs and cancels any currently running sync */
  stop: () => void;
}
