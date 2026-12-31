import type { IMocodyQueryDefinition } from "../type";

export type ISqliteOrmMangoScalar = string | number | boolean | null;
export type ISqliteOrmFieldSort = { [k: string]: "asc" | "desc" };
type ISqliteOrmSelector<T = any> = IMocodyQueryDefinition<T>;

export interface ISqliteOrmMangoQuery<T = any> {
  selector?: ISqliteOrmSelector<T>;
  fields?: string[];
  sort?: ISqliteOrmFieldSort[];
  useIndex?: string;
  limit?: number;
  skip?: number;
}

export type ISqliteOrmSqlParam = string | number | null;

export const SqliteOrmSyncStatusEnum = {
  PENDING: "PENDING",
  ACCEPTED: "ACCEPTED",
  REJECTED: "REJECTED",
} as const;

export const SqliteOrmSyncOperationEnum = {
  CREATE: "CREATE",
  DELETE: "DELETE",
  UPDATE: "UPDATE",
} as const;

export type SqliteOrmSyncOperationEnum = (typeof SqliteOrmSyncOperationEnum)[keyof typeof SqliteOrmSyncOperationEnum];

export interface ICloudDataPushRequest {
  requestFrom?: "sqliteorm";
  changes: {
    item: any;
    operation: (typeof SqliteOrmSyncOperationEnum)[keyof typeof SqliteOrmSyncOperationEnum];
    requestId: string;
    tableName: string;
  }[];
}

export interface ICloudDataPushResponse {
  requestId: string;
  accepted: boolean;
}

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

interface ISqliteOrmTransaction_Create<T> {
  kind: "create";
  data: T;
  featureEntity: string;
  tableName: string;
}

interface ISqliteOrmTransaction_Update<T> {
  kind: "update";
  data: T;
  dataId: string;
  featureEntity: string;
  tableName: string;
}

interface ISqliteOrmTransaction_Delete<T> {
  kind: "delete";
  dataId: string;
  featureEntity: string;
  tableName: string;
}

export type ISqliteOrmTransaction<T> =
  ISqliteOrmTransaction_Create<T> | ISqliteOrmTransaction_Update<T> | ISqliteOrmTransaction_Delete<T>;
