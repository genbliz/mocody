import path from "node:path";
import throat from "throat";
import type { IMocodyCoreEntityModel } from "../core/base-schema";
import { MocodyGenericError } from "../helpers/errors";
import { LoggingService } from "../helpers/logging-service";
import { SqliteOrm } from "./sqliteorm-base";
import type { ISqliteOrmMangoQuery, ISqliteOrmTransaction, PeriodicSyncController, PeriodicSyncOptions } from "./sqliteorm-types";

const concurrency = throat(1);

type IOptions<T = any> = {
  localSqliteDbConfig?: {
    fileName: string;
    folderFullPath: string;
    isEnabled: boolean;
    canRunPeriodicExpireRecordsCleanup?: boolean;
  };
  remoteProxyConnectionConfig?: {
    /**
     * proxy sample: http://127.0.0.1:8701/db-sync
     *
     * proxy sample: http://sync.example.com/db-sync
     */
    connectionUrl: string;
    token?: string;
    isEnabled: boolean;
  };
  syncConfig?: {
    isLiveSync?: boolean;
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
    filterSelector?: { [field: string]: { $eq: string } };
    isSyncFilterSelectorRequired: boolean;
  };
  syncCallbackConfig?: {
    recordCreated?: (data: T) => Promise<void>;
    recordUpdated?: (data: T) => Promise<void>;
    recordDeleted?: (data: T) => Promise<void>;
    recordFind?: (data: T[]) => Promise<void>;
    recordFindOne?: (data: T) => Promise<void>;
  };
  indexes?: { indexName: string; fields: string[] }[];
};

export class MocodyInitializerSqliteOrm<T extends IMocodyCoreEntityModel> {
  private _sqlInstance: SqliteOrm<T> | undefined;
  private readonly baseConfig: IOptions<T>;
  private cleanupTimer: NodeJS.Timeout | undefined;
  private cleanupIntervalMs: number = 60_000;
  private readonly dbTableName: ConstructorParameters<typeof SqliteOrm>[number]["tableName"] = "documents";

  constructor(baseConfig: IOptions) {
    this.baseConfig = baseConfig;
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

  private async sqliteorm_scheduleExpiredRecordsCleanup() {
    if (!this._sqlInstance) return;

    if (this.cleanupTimer) {
      clearInterval(this.cleanupTimer);
      this.cleanupTimer = undefined;
    }

    this.cleanupTimer = setInterval(async () => {
      LoggingService.log("SqliteOrm: Running cleanExpiredRecords");
      await this._sqlInstance?.deleteExpiredRecords();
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

    if (result && typeof this.baseConfig.syncCallbackConfig?.recordFindOne === "function") {
      try {
        await this.baseConfig.syncCallbackConfig.recordFindOne(result);
      } catch (error) {
        LoggingService.error(error);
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

  async sqliteorm_create({ validatedData }: { validatedData: any }) {
    const db01 = await this.sqliteorm_getDbInstance();
    const result = await db01.createDocument(validatedData);

    if (typeof this.baseConfig.syncCallbackConfig?.recordCreated === "function") {
      try {
        await this.baseConfig.syncCallbackConfig.recordCreated(result);
      } catch (error) {
        LoggingService.error(error);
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
      updateData: validatedData,
      dataId,
      featureEntity,
    });

    if (typeof this.baseConfig.syncCallbackConfig?.recordUpdated === "function") {
      try {
        await this.baseConfig.syncCallbackConfig.recordUpdated(result);
      } catch (error) {
        LoggingService.error(error);
      }
    }
    return result;
  }

  async sqliteorm_find<Tk = T>({ queryOption }: { queryOption: ISqliteOrmMangoQuery<Tk> }) {
    const db01 = await this.sqliteorm_getDbInstance();
    const result = await db01.queryReady<Tk>(queryOption);

    if (typeof this.baseConfig.syncCallbackConfig?.recordFind === "function") {
      try {
        await this.baseConfig.syncCallbackConfig.recordFind(result as any[]);
      } catch (error) {
        LoggingService.error(error);
      }
    }
    return result;
  }

  async sqliteorm_deleteById({ dataId, featureEntity }: { dataId: string; featureEntity: string }) {
    const db01 = await this.sqliteorm_getDbInstance();

    const result = await db01.deleteById({ dataId, featureEntity });

    if (typeof this.baseConfig.syncCallbackConfig?.recordDeleted === "function") {
      try {
        await this.baseConfig.syncCallbackConfig.recordDeleted(result);
      } catch (error) {
        LoggingService.error(error);
      }
    }
    return result;
  }

  async sqliteorm_getDbInstance() {
    return await concurrency(() => this.sqliteorm_getDbInstanceBase());
  }

  private async sqliteorm_getDbInstanceBase() {
    if (this._sqlInstance) return this._sqlInstance;

    const {
      //
      indexes,
      localSqliteDbConfig,
      remoteProxyConnectionConfig,
    } = this.baseConfig;

    // const remoteConnectionUrl = (() => {
    //   if (remoteProxyConnectionConfig?.isEnabled) {
    //     const connUrl02 = remoteProxyConnectionConfig?.connectionUrl;
    //     if (connUrl02) return connUrl02;
    //     this._sqlInstance = undefined;
    //     throw new MocodyGenericError("remoteProxyConnectionConfig.connectionUrl not defined");
    //   }
    //   return null;
    // })();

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

    if (remoteProxyConnectionConfig?.isEnabled && !localSqliteDbFilePath) {
      this._sqlInstance = undefined;
      throw new MocodyGenericError("localSqliteDbFilePath not defined");
    }

    if (localSqliteDbFilePath) {
      if (!localSqliteDbConfig?.isEnabled) {
        this._sqlInstance = undefined;
        throw new MocodyGenericError("localSqliteDbFilePath not enabled");
      }

      const dbPath = (() => {
        if (localSqliteDbFilePath.endsWith(`.sqlite`)) return localSqliteDbFilePath.slice(0, -7);
        if (localSqliteDbFilePath.endsWith(`.db`)) return localSqliteDbFilePath.slice(0, -3);
        return `${localSqliteDbFilePath}.sqlite`;
      })();

      this._sqlInstance = new SqliteOrm({
        dbPath,
        tableName: this.dbTableName,
      });

      await this.applyIndexes({
        dbx: this._sqlInstance,
        indexData: indexes,
        domain: "@localSqliteDbFilePath",
      });
    } else {
      throw new MocodyGenericError("Invalid connection type");
    }

    if (!this._sqlInstance) {
      this._sqlInstance = undefined;
      throw new MocodyGenericError("Instance not initialized");
    }

    if (localSqliteDbConfig.canRunPeriodicExpireRecordsCleanup) {
      await this.sqliteorm_scheduleExpiredRecordsCleanup();
    }

    return Promise.resolve(this._sqlInstance);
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

  async sqliteorm_resolveSync(token: string, url: string) {
    const headers = new Headers();
    headers.set("Authorization", `Bearer ${token}`);
    headers.set("Content-Type", "application/json");
    headers.set("Accept", "application/json");
    const activeSync = await fetch(url, {
      headers,
      credentials: "omit",
    });
    const result = await activeSync.json();
    return result;
  }

  private async applyIndexes({ indexData, dbx, domain }: { indexData: IOptions["indexes"]; dbx: SqliteOrm<T>; domain: string }) {
    if (indexData?.length && dbx) {
      for (const indexItem of indexData) {
        try {
          const indexItem_result = await dbx.createIndex({
            fields: indexItem.fields,
            indexName: indexItem.indexName,
          });
          LoggingService.log({
            indexItem,
            domain,
            indexItem_result,
          });
        } catch (error) {
          LoggingService.error(error);
        }
      }
      const indexItemList = await dbx.getIndexes();
      LoggingService.log({ domain, indexItemList });
    }
  }
}
