import path from "node:path";
import throat from "throat";
import type { IMocodyCoreEntityModel } from "../core/base-schema";
import { MocodyGenericError } from "../helpers/errors";
import { SqliteOrm } from "./sqliteorm-base";
import type { MangoQuery, PeriodicSyncController, PeriodicSyncOptions } from "./sqliteorm-types";

const concurrency = throat(1);

type IOptions = {
  localSqliteDbConfig?: {
    fileName: string;
    folderFullPath: string;
    isEnabled: boolean;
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
  indexes?: { indexName: string; fields: string[] }[];
};

export class MocodyInitializerSqliteOrm<T extends IMocodyCoreEntityModel> {
  private _sqlInstance: SqliteOrm<T> | undefined;
  private readonly baseConfig: IOptions;

  constructor(baseConfig: IOptions) {
    this.baseConfig = baseConfig;
  }

  // async deleteIndex({ ddoc, name }: { ddoc: string; name: string }) {
  //   return await this.pouch_deleteIndex({ ddoc, name });
  // }

  // private async pouch_deleteIndex({ ddoc, name }: { ddoc: string; name: string }) {
  //   const db01 = await this.pouch_getDbInstance();
  //   return await db01.deleteIndex({ ddoc, name });
  // }

  // async getIndexes() {
  //   return await this.pouch_getIndexes();
  // }

  // private async pouch_getIndexes() {
  //   const db01 = await this.pouch_getDbInstance();
  //   return await db01.getIndexes();
  // }

  // async createIndex({ indexName, fields }: { indexName: string; fields: string[] }) {
  //   return await this.pouch_createIndex({ indexName, fields });
  // }

  // private async pouch_createIndex({
  //   indexName,
  //   fields,
  //   dbx,
  // }: {
  //   indexName: string;
  //   fields: string[];
  //   dbx?: PouchDB.Database<T>;
  // }) {
  //   const db01 = dbx || (await this.pouch_getDbInstance());
  //   const created0 = await db01.createIndex({
  //     index: {
  //       fields: fields,
  //       name: indexName,
  //       ddoc: `${indexName}_doc`,
  //     },
  //   });
  //   return created0.result;
  // }

  async pouch_getById({ dataId }: { dataId: string }) {
    const db01 = await this.pouch_getDbInstance();
    return await db01.getById({ dataId: dataId });
  }

  async pouch_getManyByIds({ dataIds, fields }: { dataIds: string[]; fields?: string[] | undefined }) {
    const db01 = await this.pouch_getDbInstance();
    const dataList = await db01.getByIds({ dataIds, fields });
    return dataList;
  }

  async pouch_createDoc({ validatedData }: { validatedData: any }) {
    const db01 = await this.pouch_getDbInstance();
    return await db01.createDocument(validatedData);
  }

  async pouch_updateDoc({ dataId, validatedData }: { dataId: string; validatedData: any }) {
    const db01 = await this.pouch_getDbInstance();
    return await db01.update({ updateData: validatedData, dataId });
  }

  async findPartitionedDocs<Tk = T>({ queryOption }: { queryOption: MangoQuery<Tk> }) {
    const db01 = await this.pouch_getDbInstance();
    const result01 = await db01.queryReady<Tk>(queryOption);
    return result01;
  }

  async pouch_deleteById({ dataId }: { dataId: string }) {
    const db01 = await this.pouch_getDbInstance();
    const doc = await this.pouch_getById({ dataId });
    if (!doc?.id) {
      throw new MocodyGenericError(`Record does not exists`);
    }
    const response = await db01.deleteById(dataId);
    return response;
  }

  async pouch_getDbInstance() {
    return await concurrency(() => this.pouch_getDbInstanceBase());
  }

  private async pouch_getDbInstanceBase() {
    if (this._sqlInstance) return this._sqlInstance;

    const { localSqliteDbConfig, remoteProxyConnectionConfig } = this.baseConfig;

    const remoteConnectionUrl = (() => {
      if (remoteProxyConnectionConfig?.isEnabled) {
        const connUrl02 = remoteProxyConnectionConfig?.connectionUrl;
        if (connUrl02) return connUrl02;
        this._sqlInstance = undefined;
        throw new MocodyGenericError("remoteProxyConnectionConfig.connectionUrl not defined");
      }
      return null;
    })();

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

      this._sqlInstance = new SqliteOrm({ dbPath: localSqliteDbFilePath });

      if (this._sqlInstance) {
        // await this.applyIndexes({
        //   dbx: this._pouchInstance,
        //   indexData: indexes,
        //   domain: "@localSqliteDbFilePath",
        // });
      }
    } else {
      throw new MocodyGenericError("Invalid connection type");
    }

    if (!this._sqlInstance) {
      this._sqlInstance = undefined;
      throw new MocodyGenericError("Instance not initialized");
    }

    return Promise.resolve(this._sqlInstance);
  }

  startPeriodicSync<T extends {} = {}>(
    pullToLocalUrl: string,
    pushToRemoteUrl: string,
    proxyAuthToken: string,
    options: PeriodicSyncOptions<T> = {},
  ): PeriodicSyncController {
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
        const headers = new Headers();

        headers.set("Authorization", `Bearer ${proxyAuthToken}`);
        headers.set("Content-Type", "application/json");
        headers.set("Accept", "application/json");

        activeSync = await fetch(pushToRemoteUrl, {
          headers,
          credentials: "omit",
        });

        const result = await activeSync.json();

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

    // Start immediately
    void runSync();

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

  // async applyIndexes({ indexData, dbx, domain }: { indexData: IOptions["indexes"]; dbx: PouchDB.Database<T>; domain: string }) {
  //   if (indexData?.length && dbx) {
  //     for (const indexItem of indexData) {
  //       try {
  //         const indexItem_result = await this.pouch_createIndex({
  //           fields: indexItem.fields,
  //           indexName: indexItem.indexName,
  //           dbx,
  //         });
  //         LoggingService.log({
  //           indexItem,
  //           domain,
  //           indexItem_result,
  //         });
  //       } catch (error) {
  //         LoggingService.error(error);
  //       }
  //     }
  //     const indexItemList = await dbx.getIndexes();
  //     LoggingService.log({ domain, indexItemList });
  //     LoggingService.logAsString({ domain, indexItemList });
  //   }
  // }
}
