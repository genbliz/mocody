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
} from "./sqliteorm-types";

const concurrency = throat(1);

const SqliteOrmPurposeEnum = {
  METADATA_FOR_SYNC: "METADATA_FOR_SYNC",
  MAIN: "MAIN",
  TEMP: "TEMP",
} as const;

type SqliteOrmPurposeEnum = (typeof SqliteOrmPurposeEnum)[keyof typeof SqliteOrmPurposeEnum];

type IFilterSelector =
  | { $eq: string }
  | { $gt: string }
  | { $gte: string }
  | { $lt: string | number }
  | { $lte: string | number }
  | { $in: string[] }
  | { $between: [string, string] };

type ICallBackParams<T> = {
  data: T;
  operation: SqliteOrmSyncOperationEnum;
  tableName: string;
};

type ICallBackFindParams<T> = {
  data: T;
  tableName: string;
};

interface IOptionsBase {
  localSqliteDbConfig: {
    fileName: string;
    folderFullPath: string;
    isEnabled: boolean;
    canRunPeriodicExpireRecordsCleanup: boolean;
  };
  definedTablesConfig: {
    tableName: string;
    canRunActionCallbackHook: boolean;
    purpose: SqliteOrmPurposeEnum;
  }[];
  indexes?: { indexName: string; fields: string[] }[];
  excludeFeatureEntityFromSync?: string[];
}

interface IOptionCore<T> extends IOptionsBase {
  syncTableName: string;
  livePullConfig?: {
    isEnabled: boolean;
    pullUrl?: string;
    token?: string;
  };
  actionCallbackHooks?: {
    isEnabled: boolean;
    recordCreated?: (params: ICallBackParams<T>) => Promise<void>;
    recordUpdated?: (params: ICallBackParams<T>) => Promise<void>;
    recordDeleted?: (params: ICallBackParams<T>) => Promise<void>;
    recordFind?: (params: ICallBackFindParams<T[]>) => Promise<void>;
    recordFindOne?: (params: ICallBackFindParams<T>) => Promise<void>;
  };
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
    failedSyncRetryCountMax?: number;
    /**
     * eg: filterSelector: { tenantId: { $eq: "ax1234" } }
     */
    filterSelector?: {
      [field: string]: IFilterSelector;
    };
    filterSort?: { [field: string]: "asc" | "desc" };
    isSyncFilterSelectorRequired?: boolean;
  };
}

type IOptions<T = any> = IOptionCore<T>;

export class MocodyInitializerSqliteOrm<T extends IMocodyCoreEntityModel> {
  private _sqlInstance: SqliteOrm<T> | undefined;
  private readonly baseConfig: IOptions<T>;
  private isFetchAndSyncDataChangesRunning = false;

  private cleanupTimer: NodeJS.Timeout | undefined;
  private cleanupIntervalMs: number = 60_000;

  private syncTimer: NodeJS.Timeout | undefined | null;
  private syncIntervalMs: number = 60_000;

  constructor(opt: IOptions) {
    this.baseConfig = opt;
  }

  async sqliteorm_deleteIndex({ indexName, tableName }: { indexName: string; tableName: string }) {
    const db01 = await this.sqliteorm_getDbInstance();
    return await db01.deleteIndex({ indexName, tableName });
  }

  async sqliteorm_getIndexes({ tableName }: { tableName: string }) {
    const db01 = await this.sqliteorm_getDbInstance();
    return await db01.getIndexes({ tableName });
  }

  async sqliteorm_compactDb() {
    const db01 = await this.sqliteorm_getDbInstance();
    return await db01.compactDb();
  }

  private async sqliteorm_deleteExpiredRecords() {
    const db01 = await this.sqliteorm_getDbInstance();

    if (this.baseConfig.definedTablesConfig?.length) {
      for (const { tableName } of this.baseConfig.definedTablesConfig) {
        try {
          await db01?.deleteExpiredRecords({ tableName });
        } catch (error) {
          LoggingService.errorMust(error);
        }
      }
    }
  }

  private sqliteorm_scheduleExpiredRecordsCleanup() {
    if (!this._sqlInstance) return;

    if (this.cleanupTimer) {
      clearInterval(this.cleanupTimer);
      this.cleanupTimer = undefined;
    }

    this.cleanupTimer = setInterval(() => {
      LoggingService.log("SqliteOrm: Running cleanExpiredRecords");
      this.sqliteorm_deleteExpiredRecords().catch(() => {});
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

  async sqliteorm_getIndexByName({ indexName, tableName }: { indexName: string; tableName: string }) {
    const db01 = await this.sqliteorm_getDbInstance();
    return await db01.getIndexByName({ indexName, tableName });
  }

  async sqliteorm_createIndex({ indexName, fields, tableName }: { indexName: string; fields: string[]; tableName: string }) {
    const db01 = await this.sqliteorm_getDbInstance();
    return await db01.createIndex({ fields, indexName, tableName });
  }

  async sqliteorm_getManyByIds({
    dataIds,
    fields,
    featureEntity,
    tableName,
  }: {
    dataIds: string[];
    featureEntity: string;
    fields?: string[] | undefined;
    tableName: string;
  }) {
    const db01 = await this.sqliteorm_getDbInstance();
    const dataList = await db01.getByIds({
      dataIds,
      fields,
      featureEntity,
      tableName,
    });
    return dataList;
  }

  private async sqliteorm_create_BASE({ validatedData, tableName }: { validatedData: any; tableName: string }) {
    const db01 = await this.sqliteorm_getDbInstance();
    const result = await db01.createDocument({ dataInput: validatedData, tableName });
    return result;
  }

  private canRunCallbackHook(tableName: string) {
    if (!this.baseConfig?.actionCallbackHooks?.isEnabled) return false;
    if (!this.baseConfig?.definedTablesConfig?.length) return false;
    return this.baseConfig.definedTablesConfig.some((f) => {
      return f.tableName === tableName && f.canRunActionCallbackHook === true;
    });
  }

  async sqliteorm_create({ validatedData, tableName }: { validatedData: any; tableName: string }) {
    const result = await this.sqliteorm_create_BASE({ validatedData, tableName });

    const canRunCallback = this.canRunCallbackHook(tableName);

    LoggingService.log({ canRunCallback, result });

    if (canRunCallback) {
      if (typeof this.baseConfig.actionCallbackHooks?.recordCreated === "function") {
        try {
          await this.baseConfig.actionCallbackHooks.recordCreated({
            tableName,
            data: result,
            operation: SqliteOrmSyncOperationEnum.CREATE,
          });
        } catch (error) {
          LoggingService.error(error);
        }
      }
    }
    return result;
  }

  async sqliteorm_update({
    dataId,
    validatedData,
    featureEntity,
    tableName,
  }: {
    dataId: string;
    validatedData: any;
    featureEntity: string;
    tableName: string;
  }) {
    const db01 = await this.sqliteorm_getDbInstance();
    const result = await db01.update({
      dataId,
      tableName,
      featureEntity,
      updateData: validatedData,
    });

    const canRunCallback = this.canRunCallbackHook(tableName);

    LoggingService.log({ canRunCallback, result });

    if (canRunCallback) {
      if (typeof this.baseConfig.actionCallbackHooks?.recordUpdated === "function") {
        try {
          await this.baseConfig.actionCallbackHooks.recordUpdated({
            tableName,
            data: result,
            operation: SqliteOrmSyncOperationEnum.UPDATE,
          });
        } catch (error) {
          LoggingService.error(error);
        }
      }
    }
    return result;
  }

  async sqliteorm_getById({ dataId, featureEntity, tableName }: { dataId: string; featureEntity: string; tableName: string }) {
    const db01 = await this.sqliteorm_getDbInstance();
    const result = await db01.getById({ dataId, featureEntity, tableName });

    const canRunCallback = this.canRunCallbackHook(tableName);

    LoggingService.log({ canRunCallback, result });

    if (canRunCallback) {
      if (result && typeof this.baseConfig.actionCallbackHooks?.recordFindOne === "function") {
        try {
          await this.baseConfig.actionCallbackHooks.recordFindOne({
            data: result,
            tableName,
          });
        } catch (error) {
          LoggingService.error(error);
        }
      }
    }
    return result;
  }

  private async sqliteorm_find__Base<Tk = T>({
    queryOption,
    tableName,
  }: {
    queryOption: ISqliteOrmMangoQuery<Tk>;
    tableName: string;
  }) {
    const db01 = await this.sqliteorm_getDbInstance();
    const result = await db01.queryReady<Tk>({ query: queryOption, tableName });
    return result;
  }

  async sqliteorm_find<Tk = T>({ queryOption, tableName }: { queryOption: ISqliteOrmMangoQuery<Tk>; tableName: string }) {
    const result = await this.sqliteorm_find__Base({ queryOption, tableName });

    const canRunCallback = this.canRunCallbackHook(tableName);

    LoggingService.log({ canRunCallback, result });

    if (canRunCallback) {
      if (typeof this.baseConfig.actionCallbackHooks?.recordFind === "function") {
        try {
          await this.baseConfig.actionCallbackHooks.recordFind({
            tableName,
            data: result as any[],
          });
        } catch (error) {
          LoggingService.error(error);
        }
      }
    }
    return result;
  }

  async sqliteorm_deleteById({ dataId, featureEntity, tableName }: { dataId: string; featureEntity: string; tableName: string }) {
    const db01 = await this.sqliteorm_getDbInstance();

    const result = await db01.deleteById({ dataId, featureEntity, tableName });

    const canRunCallback = this.canRunCallbackHook(tableName);

    LoggingService.log({ canRunCallback, result });

    if (canRunCallback) {
      if (typeof this.baseConfig.actionCallbackHooks?.recordDeleted === "function") {
        try {
          await this.baseConfig.actionCallbackHooks.recordDeleted({
            tableName,
            data: result,
            operation: SqliteOrmSyncOperationEnum.DELETE,
          });
        } catch (error) {
          LoggingService.error(error);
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
        });

        if (this.baseConfig.definedTablesConfig?.length) {
          for (const item of this.baseConfig.definedTablesConfig) {
            await this._sqlInstance.initializeTable({ tableName: item.tableName });
          }

          for (const item of this.baseConfig.definedTablesConfig) {
            await this.applyIndexes({
              tableName: item.tableName,
              dbx: this._sqlInstance,
              indexData: indexes,
              domain: "@localSqliteDbConfig",
            });
          }
        }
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

  private async applyIndexes({
    indexData,
    dbx,
    domain,
    tableName,
  }: {
    indexData: IOptions["indexes"];
    dbx: SqliteOrm<T>;
    domain: string;
    tableName: string;
  }) {
    if (indexData?.length && dbx) {
      for (const indexItem of indexData) {
        try {
          const indexItem_result = await dbx.createIndex({
            tableName,
            fields: indexItem.fields,
            indexName: indexItem.indexName,
          });
          if (indexItem_result) {
            //
          }
          // LoggingService.log({
          //   tableName,
          //   indexItem,
          //   domain,
          //   indexItem_result,
          // });
        } catch (error) {
          LoggingService.error(error);
        }
      }
      const indexItemList = await dbx.getIndexes({ tableName });
      LoggingService.log({ domain, indexItemList });
    }
  }

  private createSyncDataId() {
    const randId = randomBytes(10).toHex();
    const nowDate = new Date().toISOString().slice(0, 19).replaceAll(":", "-");
    return [nowDate, randId].join("-");
  }

  private isSouceTableForSyncing(sourceTableName: string) {
    if (!sourceTableName) return false;
    const item = this.baseConfig?.definedTablesConfig?.find((f) => f.tableName === sourceTableName);
    if (!item?.tableName) return false;
    if (item.purpose === SqliteOrmPurposeEnum.METADATA_FOR_SYNC) return false;
    return item.tableName === sourceTableName;
  }

  private getSyncingDestinationTable() {
    const tableName = this.baseConfig.syncTableName;
    if (!tableName) return null;
    const item = this.baseConfig?.definedTablesConfig?.find((f) => f.tableName === tableName);
    if (!item?.tableName) return null;
    if (item.purpose !== SqliteOrmPurposeEnum.METADATA_FOR_SYNC) return null;
    return tableName;
  }

  async sqliteorm_operateSyncing({ data, operation, sourceTableName }: { data: T; operation: string; sourceTableName: string }) {
    LoggingService.log({ "@sqliteorm__operateSyncing": true, operation, sourceTableName, data });
    if (!data?.id) return;
    if (!data?.featureEntity) return;
    if (!sourceTableName) return;
    if (!this.isSouceTableForSyncing(sourceTableName)) return;
    //
    const tableName = this.getSyncingDestinationTable();
    if (!tableName) return;

    if (this.baseConfig.excludeFeatureEntityFromSync?.length) {
      if (this.baseConfig.excludeFeatureEntityFromSync.includes(data.featureEntity)) return;
    }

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
      [SqliteOrmAdditionalSyncColumnStatic.tbl__sync_source_table_name]: sourceTableName,
      [SqliteOrmAdditionalSyncColumnStatic.tbl__sync_fail_count]: 0,
      [SqliteOrmAdditionalSyncColumnStatic.tbl__sync_created_at]: new Date().toISOString(),
    };

    const result = await this.sqliteorm_create_BASE({
      tableName,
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
      if (this.isFetchAndSyncDataChangesRunning) return;

      const livePushConfig = this.baseConfig.livePushConfig;
      const tableName = this.baseConfig.syncTableName;

      LoggingService.logAsString({
        "@fetchAndSyncDataChanges": true,
        tableName,
        livePushConfig,
      });

      if (!livePushConfig) return;
      if (!tableName) return;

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

      filterSelector01[SqliteOrmAdditionalSyncColumnStatic.tbl__sync_fail_count] = {
        $lte: Number(livePushConfig?.failedSyncRetryCountMax || 10) || 10,
      };

      LoggingService.logAsString({
        "@fetchAndSyncDataChanges": true,
        filterSelector01,
      });

      const readyToSyncLists = await this.sqliteorm_find__Base<T>({
        tableName,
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

      if (readyToSyncLists?.length) {
        const bodyData01 = new Map<string, T>();
        const dataToPush: ICloudDataPushRequest = { changes: [] };

        readyToSyncLists.forEach((data) => {
          const item: T = data[SqliteOrmAdditionalSyncColumnStatic.tbl__sync_item_data];
          const operation = data[SqliteOrmAdditionalSyncColumnStatic.tbl__sync_operation];
          const tableName = data[SqliteOrmAdditionalSyncColumnStatic.tbl__sync_source_table_name];

          if (item?.id && tableName) {
            const requestId = UtilService.getUUID();
            delete item[SqliteOrmCoreColumnStatic._compositeId];
            dataToPush.changes.push({
              item,
              operation,
              requestId,
              tableName,
            });
            bodyData01.set(requestId, data);
          }
        });

        if (dataToPush?.changes?.length) {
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
                        tableName,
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
                        tableName,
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
    if (!this.baseConfig?.livePushConfig?.isEnabled) return;

    if (this.syncTimer) {
      clearInterval(this.syncTimer);
      this.syncTimer = null;
    }

    const min_Interval: number = 10_000;
    const max_Interval: number = 300_000;
    //
    const syncInterval01 = this.baseConfig.livePushConfig?.heartbeat || this.syncIntervalMs;
    const syncIntervalMs = Math.min(Math.max(syncInterval01, min_Interval), max_Interval);

    LoggingService.log({ syncIntervalMs });

    this.syncTimer = setInterval(() => {
      LoggingService.log("SqliteOrm: Running sqliteorm_scheduleDataSyncToRemote");
      this.sqliteorm_fetchAndSyncDataChanges().catch(() => {});
    }, syncIntervalMs);

    this.syncTimer.unref();
  }
}
