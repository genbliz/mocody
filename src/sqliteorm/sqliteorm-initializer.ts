import { randomBytes } from "node:crypto";
import path from "node:path";
import throat from "throat";
import type { IMocodyCoreEntityModel } from "../core/base-schema";
import { MocodyGenericError } from "../helpers/errors";
import { LoggingService } from "../helpers/logging-service";
import { UtilService } from "../helpers/util-service";
import { SqliteOrm } from "./sqliteorm-base";
import { SqliteOrmAdditionalSyncColumnStatic, SqliteOrmCoreColumnStatic } from "./sqliteorm-constants";
import {
  SqliteOrmSyncOperationEnum,
  SqliteOrmSyncStatusEnum,
  type ICloudDataPushRequest,
  type ICloudDataPushResponse,
  type ISqliteOrmMangoQuery,
  type ISqliteOrmTransaction,
  type PeriodicSyncController,
  type PeriodicSyncOptions,
} from "./sqliteorm-types";

const concurrency = throat(1);

type ITableName = "documents" | "documents_sync_changes" | (string & {});

const SqliteOrmPurposeEnum = {
  SYNC_PUSH: "SYNC_PUSH",
  SAVE_PULL: "SAVE_PULL",
} as const;

type SqliteOrmPurposeEnum = (typeof SqliteOrmPurposeEnum)[keyof typeof SqliteOrmPurposeEnum];

interface IOptionsBase {
  localSqliteDbConfig: {
    fileName: string;
    folderFullPath: string;
    isEnabled: boolean;
    /** Default is `documents` */
    dbTableName?: ITableName;
    canRunPeriodicExpireRecordsCleanup: boolean;
  };
  indexes?: { indexName: string; fields: string[] }[];
}

interface IOptionSync extends IOptionsBase {
  purpose: typeof SqliteOrmPurposeEnum.SYNC_PUSH;
  actionCallbackHooks?: never;
  livePullConfig?: never;
  livePushConfig?: {
    isEnabled: boolean;
    pushUrl?: string;
    token?: string;
    /**
     * eg: 60_000 (sixty seconds)
     */
    backoffDelayInSeconds?: number;
    /**
     * eg: 30_000 (thirty seconds)
     */
    heartbeat?: number;
    /**
     * eg: 120
     *
     * eg: 100 (default)
     */
    batchSize?: number;
    /**
     * eg: filterSelector: { tenantId: { $eq: "ax1234" } }
     */
    filterSelector?: {
      [field: string]: { $eq: string } | { $in: string[] } | { $between: [string, string] };
    };
    filterSort?: { [field: string]: "asc" | "desc" };
    isSyncFilterSelectorRequired?: boolean;
  };
}

interface IOptionCore<T> extends IOptionsBase {
  purpose: typeof SqliteOrmPurposeEnum.SAVE_PULL;
  livePushConfig?: never;
  livePullConfig?: {
    isEnabled: boolean;
    pullUrl?: string;
    token?: string;
  };
  actionCallbackHooks?: {
    isEnabled: boolean;
    recordCreated?: (data: T, operation: string) => Promise<void>;
    recordUpdated?: (data: T, operation: string) => Promise<void>;
    recordDeleted?: (data: T, operation: string) => Promise<void>;
    recordFind?: (data: T[]) => Promise<void>;
    recordFindOne?: (data: T) => Promise<void>;
  };
}

type IOptions<T = any> = IOptionCore<T> | IOptionSync;

export class MocodyInitializerSqliteOrm<T extends IMocodyCoreEntityModel> {
  private _sqlInstance: SqliteOrm<T> | undefined;
  private readonly baseConfig: IOptions<T>;
  private dbTableName: ITableName = "documents";
  private isFetchAndSyncDataChangesRunning = false;

  private cleanupTimer: NodeJS.Timeout | undefined;
  private cleanupIntervalMs: number = 60_000;

  private syncTimer: NodeJS.Timeout | undefined | null;
  private syncIntervalMs: number = 60_000;

  constructor(opt: IOptions) {
    this.baseConfig = opt;
    if (opt.localSqliteDbConfig?.dbTableName) {
      this.dbTableName = opt.localSqliteDbConfig.dbTableName;
    } else {
      if (opt.purpose === SqliteOrmPurposeEnum.SYNC_PUSH) {
        this.dbTableName = "documents_sync_changes";
      }
    }
  }

  async sqliteorm_deleteIndex({ indexName }: { indexName: string }) {
    const db01 = await this.sqliteorm_getDbInstance();
    return await db01.deleteIndex({ indexName });
  }

  async sqliteorm_getIndexes() {
    const db01 = await this.sqliteorm_getDbInstance();
    return await db01.getIndexes();
  }

  async sqliteorm_compactDb() {
    const db01 = await this.sqliteorm_getDbInstance();
    return await db01.compactDb();
  }

  private sqliteorm_scheduleExpiredRecordsCleanup() {
    if (!this._sqlInstance) return;

    if (this.cleanupTimer) {
      clearInterval(this.cleanupTimer);
      this.cleanupTimer = undefined;
    }

    this.cleanupTimer = setInterval(() => {
      LoggingService.log("SqliteOrm: Running cleanExpiredRecords");
      this._sqlInstance?.deleteExpiredRecords().catch(() => {});
    }, this.cleanupIntervalMs);

    this.cleanupTimer.unref();
  }

  async sqliteorm_closeDbConnection() {
    const db01 = await this.sqliteorm_getDbInstance();
    return await db01.closeDbConnection();
  }

  async sqliteorm_transactionExecute(tasks: ISqliteOrmTransaction<T>[]) {
    const db01 = await this.sqliteorm_getDbInstance();
    return await db01.transactionExecute(tasks);
  }

  async sqliteorm_getIndexByName({ indexName }: { indexName: string }) {
    const db01 = await this.sqliteorm_getDbInstance();
    return await db01.getIndexByName({ indexName });
  }

  async sqliteorm_createIndex({ indexName, fields }: { indexName: string; fields: string[] }) {
    const db01 = await this.sqliteorm_getDbInstance();
    return await db01.createIndex({ fields, indexName });
  }

  async sqliteorm_getById({ dataId, featureEntity }: { dataId: string; featureEntity: string }) {
    const db01 = await this.sqliteorm_getDbInstance();
    const result = await db01.getById({ dataId, featureEntity });

    if (this.baseConfig.purpose === SqliteOrmPurposeEnum.SAVE_PULL) {
      if (this.baseConfig.actionCallbackHooks?.isEnabled) {
        if (result && typeof this.baseConfig.actionCallbackHooks?.recordFindOne === "function") {
          try {
            await this.baseConfig.actionCallbackHooks.recordFindOne(result);
          } catch (error) {
            LoggingService.error(error);
          }
        }
      }
    }
    return result;
  }

  async sqliteorm_getManyByIds({
    dataIds,
    fields,
    featureEntity,
  }: {
    dataIds: string[];
    featureEntity: string;
    fields?: string[] | undefined;
  }) {
    const db01 = await this.sqliteorm_getDbInstance();
    const dataList = await db01.getByIds({ dataIds, fields, featureEntity });
    return dataList;
  }

  private async sqliteorm_create_BASE({ validatedData }: { validatedData: any }) {
    const db01 = await this.sqliteorm_getDbInstance();
    const result = await db01.createDocument(validatedData);
    return result;
  }

  async sqliteorm_create({ validatedData }: { validatedData: any }) {
    const result = await this.sqliteorm_create_BASE({ validatedData });

    if (this.baseConfig.purpose === SqliteOrmPurposeEnum.SAVE_PULL) {
      if (this.baseConfig.actionCallbackHooks?.isEnabled) {
        if (typeof this.baseConfig.actionCallbackHooks?.recordCreated === "function") {
          try {
            await this.baseConfig.actionCallbackHooks.recordCreated(result, SqliteOrmSyncOperationEnum.CREATE);
          } catch (error) {
            LoggingService.error(error);
          }
        }
      }
    }
    return result;
  }

  async sqliteorm_update({
    dataId,
    validatedData,
    featureEntity,
  }: {
    dataId: string;
    validatedData: any;
    featureEntity: string;
  }) {
    const db01 = await this.sqliteorm_getDbInstance();
    const result = await db01.update({
      dataId,
      featureEntity,
      updateData: validatedData,
    });

    if (this.baseConfig.purpose === SqliteOrmPurposeEnum.SAVE_PULL) {
      if (this.baseConfig.actionCallbackHooks?.isEnabled) {
        if (typeof this.baseConfig.actionCallbackHooks?.recordUpdated === "function") {
          try {
            await this.baseConfig.actionCallbackHooks.recordUpdated(result, SqliteOrmSyncOperationEnum.UPDATE);
          } catch (error) {
            LoggingService.error(error);
          }
        }
      }
    }
    return result;
  }

  private async sqliteorm_find__Base<Tk = T>({ queryOption }: { queryOption: ISqliteOrmMangoQuery<Tk> }) {
    const db01 = await this.sqliteorm_getDbInstance();
    const result = await db01.queryReady<Tk>(queryOption);
    return result;
  }

  async sqliteorm_find<Tk = T>({ queryOption }: { queryOption: ISqliteOrmMangoQuery<Tk> }) {
    const result = await this.sqliteorm_find__Base({ queryOption });

    if (this.baseConfig.purpose === SqliteOrmPurposeEnum.SAVE_PULL) {
      if (this.baseConfig.actionCallbackHooks?.isEnabled) {
        if (typeof this.baseConfig.actionCallbackHooks?.recordFind === "function") {
          try {
            await this.baseConfig.actionCallbackHooks.recordFind(result as any[]);
          } catch (error) {
            LoggingService.error(error);
          }
        }
      }
    }
    return result;
  }

  async sqliteorm_deleteById({ dataId, featureEntity }: { dataId: string; featureEntity: string }) {
    const db01 = await this.sqliteorm_getDbInstance();

    const result = await db01.deleteById({ dataId, featureEntity });

    if (this.baseConfig.purpose === SqliteOrmPurposeEnum.SAVE_PULL) {
      if (this.baseConfig.actionCallbackHooks?.isEnabled) {
        if (typeof this.baseConfig.actionCallbackHooks?.recordDeleted === "function") {
          try {
            await this.baseConfig.actionCallbackHooks.recordDeleted(result, SqliteOrmSyncOperationEnum.DELETE);
          } catch (error) {
            LoggingService.error(error);
          }
        }
      }
    }
    return result;
  }

  async sqliteorm_getDbInstance() {
    return await concurrency(() => this.sqliteorm_getDbInstanceBase());
  }

  private async sqliteorm_getDbInstanceBase() {
    if (this._sqlInstance) return this._sqlInstance;

    const { indexes, localSqliteDbConfig } = this.baseConfig;

    if (!localSqliteDbConfig?.isEnabled) {
      this._sqlInstance = undefined;
      throw new MocodyGenericError("localSqliteDbConfig not enabled");
    }

    const localSqliteDbFilePath = (() => {
      if (!localSqliteDbConfig?.isEnabled) return null;

      const dbName01 = localSqliteDbConfig?.fileName;
      const folderFullPath01 = localSqliteDbConfig?.folderFullPath;

      if (!folderFullPath01) return null;
      if (!dbName01) return null;
      //
      return path.join(folderFullPath01, dbName01);
    })();

    if (localSqliteDbFilePath) {
      if (!localSqliteDbConfig?.isEnabled) {
        this._sqlInstance = undefined;
        throw new MocodyGenericError("localSqliteDbFilePath not enabled");
      }

      const dbPath = (() => {
        if (localSqliteDbFilePath.endsWith(`.sqlite`)) return localSqliteDbFilePath.slice(0, -7);
        if (localSqliteDbFilePath.endsWith(`.db`)) return localSqliteDbFilePath.slice(0, -3);
        return localSqliteDbFilePath;
      })();

      {
        this._sqlInstance = new SqliteOrm({
          dbPath: `${dbPath}.sqlite`,
          tableName: this.dbTableName,
        });

        await this.applyIndexes({
          dbx: this._sqlInstance,
          indexData: indexes,
          domain: "@localSqliteDbFilePath",
        });
      }
    } else {
      this._sqlInstance = undefined;
      throw new MocodyGenericError("Invalid connection type");
    }

    if (!this._sqlInstance) {
      this._sqlInstance = undefined;
      throw new MocodyGenericError("Instance not initialized");
    }

    if (localSqliteDbConfig.canRunPeriodicExpireRecordsCleanup) {
      this.sqliteorm_scheduleExpiredRecordsCleanup();
    }

    this.sqliteorm_scheduleDataSyncToRemote();

    return Promise.resolve(this._sqlInstance);
  }

  private async applyIndexes({ indexData, dbx, domain }: { indexData: IOptions["indexes"]; dbx: SqliteOrm<T>; domain: string }) {
    if (indexData?.length && dbx) {
      for (const indexItem of indexData) {
        try {
          const indexItem_result = await dbx.createIndex({
            fields: indexItem.fields,
            indexName: indexItem.indexName,
          });
          if (indexItem_result) {
            //
          }
          // LoggingService.log({
          //   indexItem,
          //   domain,
          //   indexItem_result,
          // });
        } catch (error) {
          LoggingService.error(error);
        }
      }
      const indexItemList = await dbx.getIndexes();
      LoggingService.log({ domain, indexItemList });
    }
  }

  async sqliteorm_startPeriodicSync<T extends {} = {}>({
    pushToRemoteUrl,
    proxyAuthToken,
    syncCallback,
    options = {},
  }: {
    pushToRemoteUrl: string;
    proxyAuthToken: string;
    syncCallback: (token: string, url: string) => Promise<string>;
    options?: PeriodicSyncOptions<T>;
  }): Promise<PeriodicSyncController> {
    const {
      normalInterval = 300_000,
      maxBackoff = 600_000,
      back_off_function = (delay: number): number => {
        if (delay === 0) {
          return Math.round(Math.random() * 2000);
        }
        return delay * 2;
      },
      onSuccess,
      onError,
    } = options;

    let currentBackoff = 0;
    let timerId: ReturnType<typeof setTimeout> | null = null;
    let activeSync: Response | null = null;
    let isStopped = false;

    async function runSync(): Promise<void> {
      if (isStopped) return;

      try {
        const result = await syncCallback(proxyAuthToken, pushToRemoteUrl);

        currentBackoff = 0;
        onSuccess?.(result);
        scheduleNext(normalInterval);
      } catch (err: unknown) {
        if (isStopped) return;

        currentBackoff = Math.min(back_off_function(currentBackoff), maxBackoff);
        onError?.(err, currentBackoff);
        scheduleNext(currentBackoff);
      } finally {
        activeSync = null;
      }
    }

    function scheduleNext(delay: number): void {
      if (isStopped) return;
      timerId = setTimeout(runSync, delay);
    }

    await runSync();

    return {
      stop(): void {
        isStopped = true;
        if (timerId !== null) {
          clearTimeout(timerId);
          timerId = null;
        }
        if (activeSync) {
          // activeSync();
        }
      },
    };
  }

  private createSyncDataId() {
    const randId = randomBytes(10).toHex();
    const nowDate = new Date().toISOString().slice(0, 19).replaceAll(":", "-");
    return [nowDate, randId].join("-");
  }

  async sqliteorm_createForSync({ data, operation }: { data: T; operation: string }) {
    const isValidOp = Object.values(SqliteOrmSyncOperationEnum)
      .map((f) => f.trim())
      .includes(operation);

    if (!isValidOp) {
      throw new MocodyGenericError(`Invalid input operation: ${operation}`);
    }

    const data01 = {
      ...data,
      [SqliteOrmCoreColumnStatic.id]: this.createSyncDataId(),
      //
      [SqliteOrmAdditionalSyncColumnStatic.tbl__sync_original_id]: data[SqliteOrmCoreColumnStatic.id],
      [SqliteOrmAdditionalSyncColumnStatic.tbl__sync_status]: SqliteOrmSyncStatusEnum.PENDING,
      [SqliteOrmAdditionalSyncColumnStatic.tbl__sync_operation]: operation,
      [SqliteOrmAdditionalSyncColumnStatic.tbl__sync_item_data]: data,
      [SqliteOrmAdditionalSyncColumnStatic.tbl__sync_created_at]: new Date().toISOString(),
    };
    const result = await this.sqliteorm_create_BASE({
      validatedData: data01,
    });
    return result;
  }

  private async sqliteorm_pushChangesToRemote({
    token,
    url,
    bodyData,
  }: {
    token: string;
    url: string;
    bodyData: ICloudDataPushRequest;
  }) {
    const headers = new Headers();
    headers.set("Authorization", `Bearer ${token}`);
    headers.set("Content-Type", "application/json");
    headers.set("Accept", "application/json");
    const url01 = new URL(url);

    bodyData.requestFrom = "sqliteorm";

    const activeSync = await fetch(url01, {
      headers,
      method: "POST",
      body: JSON.stringify(bodyData),
    });

    if (activeSync.ok) {
      const result01: ICloudDataPushResponse[] = await activeSync.json();
      return result01;
    }
    const message = (await activeSync.json())?.message;
    const errorText01 = await activeSync.text();
    LoggingService.error(errorText01);
    throw new MocodyGenericError(message || `Could not sync`);
  }

  private async sqliteorm_fetchAndSyncDataChanges() {
    try {
      if (this.baseConfig.purpose !== SqliteOrmPurposeEnum.SYNC_PUSH) return;
      if (this.isFetchAndSyncDataChangesRunning) return;

      const livePushConfig = this.baseConfig.livePushConfig;
      LoggingService.logAsString({ "@fetchAndSyncDataChanges": true, livePushConfig });
      if (!livePushConfig) return;

      const { filterSelector, filterSort, batchSize, pushUrl, token } = livePushConfig;

      // if (!(filterSelector && Object.keys(filterSelector).length)) return;
      if (!pushUrl) return;
      if (!token) return;

      this.isFetchAndSyncDataChangesRunning = true;

      const limit = Math.max(batchSize || 100, 100);

      const filterSelector01 = { ...filterSelector };

      filterSelector01[SqliteOrmAdditionalSyncColumnStatic.tbl__sync_status] = {
        $in: [
          //
          SqliteOrmSyncStatusEnum.PENDING,
          SqliteOrmSyncStatusEnum.REJECTED,
        ],
      };

      LoggingService.logAsString({
        "@fetchAndSyncDataChanges": true,
        filterSelector01,
      });

      const readyToSyncLists = await this.sqliteorm_find__Base<T>({
        queryOption: {
          limit,
          selector: filterSelector01 as any,
          sort: filterSort && Object.keys(filterSort).length ? [filterSort] : undefined,
        },
      });

      LoggingService.logAsString({
        readyToSyncLists__COUNT: readyToSyncLists.length,
        "readyToSyncLists[0]": readyToSyncLists[0],
      });

      const bodyData01 = new Map<string, T>();
      const dataToPush: ICloudDataPushRequest = { changes: [] };

      readyToSyncLists.forEach((data) => {
        const item: T = data[SqliteOrmAdditionalSyncColumnStatic.tbl__sync_item_data];
        const operation = data[SqliteOrmAdditionalSyncColumnStatic.tbl__sync_operation];

        if (item?.id) {
          const requestId = UtilService.getUUID();
          delete item[SqliteOrmCoreColumnStatic._compositeId];
          dataToPush.changes.push({
            item,
            operation,
            requestId,
          });
          bodyData01.set(requestId, data);
        }
      });

      const syncResultFromRemote = await this.sqliteorm_pushChangesToRemote({
        token,
        url: pushUrl,
        bodyData: dataToPush,
      });

      LoggingService.logAsString({
        syncResultFromRemote__COUNT: syncResultFromRemote.length,
        "syncResultFromRemote[0]": syncResultFromRemote[0],
      });

      if (syncResultFromRemote?.length) {
        for (const result of syncResultFromRemote) {
          try {
            if (result?.requestId) {
              const dataSyncOriginal = bodyData01.get(result.requestId);
              if (dataSyncOriginal) {
                LoggingService.logAsString({ accepted_Status: result.accepted });

                if (result.accepted) {
                  await this.sqliteorm_update({
                    dataId: dataSyncOriginal.id,
                    featureEntity: dataSyncOriginal.featureEntity,
                    validatedData: {
                      ...dataSyncOriginal,
                      [SqliteOrmAdditionalSyncColumnStatic.tbl__sync_status]: SqliteOrmSyncStatusEnum.ACCEPTED,
                      [SqliteOrmAdditionalSyncColumnStatic.tbl__sync_done_at]: new Date().toISOString(),
                    },
                  });
                } else {
                  const failCount = (dataSyncOriginal[SqliteOrmAdditionalSyncColumnStatic.tbl__sync_fail_count] || 0) + 1;

                  await this.sqliteorm_update({
                    dataId: dataSyncOriginal.id,
                    featureEntity: dataSyncOriginal.featureEntity,
                    validatedData: {
                      ...dataSyncOriginal,
                      [SqliteOrmAdditionalSyncColumnStatic.tbl__sync_status]: SqliteOrmSyncStatusEnum.REJECTED,
                      [SqliteOrmAdditionalSyncColumnStatic.tbl__sync_fail_count]: failCount,
                    },
                  });
                }
              }
            }
          } catch (error) {
            LoggingService.error(error);
          }
        }
      }

      this.isFetchAndSyncDataChangesRunning = false;
    } catch (error) {
      this.isFetchAndSyncDataChangesRunning = false;
      LoggingService.error(error);
    }
  }

  private sqliteorm_scheduleDataSyncToRemote() {
    LoggingService.log({
      "@sqliteorm_scheduleDataSyncToRemote": true,
      livePushConfig: this.baseConfig["livePushConfig"],
    });

    if (!this._sqlInstance) return;
    if (this.baseConfig.purpose !== SqliteOrmPurposeEnum.SYNC_PUSH) return;
    if (!this.baseConfig?.livePushConfig?.isEnabled) return;

    if (this.syncTimer) {
      clearInterval(this.syncTimer);
      this.syncTimer = null;
    }

    const syncInterval01 = this.baseConfig.livePushConfig?.heartbeat || this.syncIntervalMs;
    const syncIntervalMs = Math.max(Math.min(syncInterval01, 10_000), Math.min(syncInterval01, 300_000));

    LoggingService.log({ syncIntervalMs });

    this.syncTimer = setInterval(() => {
      LoggingService.log("SqliteOrm: Running sqliteorm_scheduleDataSyncToRemote");
      this.sqliteorm_fetchAndSyncDataChanges().catch(() => {});
    }, syncIntervalMs);

    this.syncTimer.unref();
  }
}
