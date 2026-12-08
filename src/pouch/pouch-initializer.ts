import throat from "throat";
import path from "node:path";
import PouchDB from "./custom-pouch";
import { LoggingService } from "../helpers/logging-service";
import type { IMocodyCoreEntityModel } from "../core/base-schema";
import { MocodyGenericError } from "../helpers/errors";
import { UtilService } from "../helpers/util-service";

const concurrency = throat(1);

type IFindOptions = {
  skip: number | undefined;
  limit: number | undefined;
  selector: PouchDB.Find.Selector;
  fields: string[] | undefined;
  use_index: string;
  sort?: { [propName: string]: "asc" | "desc" }[];
};

type IOptions = {
  connType: "LOCAL_FIRST" | "REMOTE_FIRST";
  localSqliteDbConfig?: {
    fileName: string;
    folderFullPath: string;
    isEnabled: boolean;
  };
  remoteConnectionConfig?: {
    /**
     * sample: http://username:password@localhost:5984/my_database
     *
     * proxy sample: http://127.0.0.1:8701/db-sync
     *
     * proxy sample: http://sync.example.com/db-sync
     */
    connectionUrl?: string;
    //
    databaseName?: string;
    host?: string;
    port?: number;
    username?: string;
    password?: string;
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

export class MocodyInitializerPouch<T extends IMocodyCoreEntityModel> {
  private _pouchInstance: PouchDB.Database<T> | undefined;
  private readonly _docMetaFieldsObJ = this.docMetaFieldsObject();
  private readonly baseConfig: IOptions;
  private readonly db_adapter: "leveldb" | "sqlite3" | "nodesqlite" = "sqlite3";

  constructor(baseConfig: IOptions) {
    this.baseConfig = baseConfig;
  }

  async deleteIndex({ ddoc, name }: { ddoc: string; name: string }) {
    return await this.pouch_deleteIndex({ ddoc, name });
  }

  private async pouch_deleteIndex({ ddoc, name }: { ddoc: string; name: string }) {
    const db01 = await this.pouch_getDbInstance();
    return await db01.deleteIndex({ ddoc, name });
  }

  async getIndexes() {
    return await this.pouch_getIndexes();
  }

  private async pouch_getIndexes() {
    const db01 = await this.pouch_getDbInstance();
    return await db01.getIndexes();
  }

  async createIndex({ indexName, fields }: { indexName: string; fields: string[] }) {
    return await this.pouch_createIndex({ indexName, fields });
  }

  private async pouch_createIndex({
    indexName,
    fields,
    dbx,
  }: {
    indexName: string;
    fields: string[];
    dbx?: PouchDB.Database<T>;
  }) {
    const db01 = dbx || (await this.pouch_getDbInstance());
    const created0 = await db01.createIndex({
      index: {
        fields: fields,
        name: indexName,
        ddoc: `${indexName}_doc`,
      },
    });
    return created0.result;
  }

  async getById({ nativeId }: { nativeId: string }) {
    const doc = await this.pouch_getById({ nativeId });
    if (!doc) return null;
    return this.toBasicDoc_RemovePouchMeta(doc);
  }

  async pouch_getById({ nativeId }: { nativeId: string }) {
    try {
      const db01 = await this.pouch_getDbInstance();
      return await db01.get(nativeId);
    } catch (error: any) {
      if (error?.status === 404) return null;
      throw error;
    }
  }

  async getManyByIds({ nativeIds }: { nativeIds: string[] }) {
    const results = await this.pouch_getManyByIds({ nativeIds });
    const dataList: T[] = [];
    for (const item of results.rows) {
      if (item && "doc" in item && item.doc) {
        const doc01 = this.toBasicDoc_RemovePouchMeta(item.doc);
        if (doc01) dataList.push(doc01);
      }
    }
    return dataList;
  }

  async pouch_getManyByIds({ nativeIds }: { nativeIds: string[] }) {
    const db01 = await this.pouch_getDbInstance();
    const dataList = await db01.allDocs({
      keys: nativeIds,
      include_docs: true,
    });
    return dataList;
  }

  async createDoc({ validatedData }: { validatedData: any }) {
    return await this.pouch_createDoc({ validatedData });
  }

  private async pouch_createDoc({ validatedData }: { validatedData: any }) {
    const db01 = await this.pouch_getDbInstance();
    return await db01.put(validatedData);
  }

  async updateDoc({ docRev, validatedData }: { docRev: string; validatedData: any }) {
    return await this.pouch_updateDoc({ validatedData, docRev });
  }

  private async pouch_updateDoc({ docRev, validatedData }: { docRev: string; validatedData: any }) {
    const db01 = await this.pouch_getDbInstance();
    return await db01.put({ ...validatedData, _rev: docRev });
  }

  async pouch_getList({ featureEntity, size, skip }: { featureEntity: string; size?: number | null; skip?: number | null }) {
    const db01 = await this.pouch_getDbInstance();
    const data01 = await db01.allDocs({
      include_docs: true,
      startkey: featureEntity,
      endkey: `${featureEntity}\ufff0`,
      inclusive_end: true,
      limit: size ?? undefined,
      skip: skip ?? undefined,
    });
    return data01;
  }

  async findPartitionedDocs({ selector, fields, use_index, sort, limit, skip }: IFindOptions) {
    const db01 = await this.pouch_getDbInstance();
    const indexeList = await db01.getIndexes();
    const useIndexData = indexeList.indexes.find((f) => f.name === use_index);

    const useIndex01: [string, string] | undefined = (() => {
      if (useIndexData?.ddoc) {
        return [useIndexData.ddoc, useIndexData.name];
      }
      return undefined;
    })();

    LoggingService.logAsString({
      "@pouch_findPartitionedDocs": true,
      useIndex01,
    });

    const params: PouchDB.Find.FindRequest<T> = {
      selector,
      fields,
      use_index: useIndex01,
      sort: sort?.length ? sort : undefined,
      limit,
      skip,
    };

    LoggingService.logAsString({
      "@pouch_findPartitionedDocs": true,
      params,
    });

    const result01 = await db01.find(params);

    LoggingService.logAsString({
      "@pouch_findPartitionedDocs": true,
      result01,
    });
    return result01;
  }

  async pouch_deleteById({ nativeId }: { nativeId: string }) {
    const db01 = await this.pouch_getDbInstance();
    const doc = await this.pouch_getById({ nativeId });
    if (!doc?._id) {
      throw new MocodyGenericError(`Record does not exists`);
    }
    const response = await db01.remove({
      _id: doc._id,
      _rev: doc._rev,
    });
    return response;
  }

  async pouch_getDbInstance() {
    return await concurrency(() => this.pouch_getDbInstanceBase());
  }

  private createRemoteDB({
    proxyAuthToken,
    remoteConnectionUrl,
  }: {
    proxyAuthToken?: string;
    remoteConnectionUrl: string;
  }): PouchDB.Database<T> {
    if (proxyAuthToken) {
      return new PouchDB<T>(remoteConnectionUrl, {
        fetch: (url, opts) => {
          const headers = new Headers(opts?.headers);
          if (proxyAuthToken) {
            headers.set("Authorization", `Bearer ${proxyAuthToken}`);
          }
          return PouchDB.fetch(url, {
            ...opts,
            headers,
            credentials: "omit",
          });
        },
      });
    }
    return new PouchDB<T>(remoteConnectionUrl);
  }

  // public async pouch_manualSync() {
  //   if (!this._syncTargetDb) {
  //     throw new MocodyGenericError("Sync target database not initialized");
  //   }
  //   const localOrPrimaryDb = await this.pouch_getDbInstanceBase();
  //   return localOrPrimaryDb.sync(this._syncTargetDb, {
  //     selector: this.baseConfig.syncConfig?.filterSelector,
  //   });
  // }

  async applyIndexes({ indexData, dbx, domain }: { indexData: IOptions["indexes"]; dbx: PouchDB.Database<T>; domain: string }) {
    if (indexData?.length && dbx) {
      for (const indexItem of indexData) {
        try {
          const indexItem_result = await this.pouch_createIndex({
            fields: indexItem.fields,
            indexName: indexItem.indexName,
            dbx,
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
      LoggingService.logAsString({ domain, indexItemList });
    }
  }

  private async pouch_getDbInstanceBase() {
    if (this._pouchInstance) return this._pouchInstance;

    const {
      //
      indexes,
      connType,
      localSqliteDbConfig,
      remoteConnectionConfig,
      syncConfig,
      remoteProxyConnectionConfig,
    } = this.baseConfig;

    const isLocalFirst = connType === "LOCAL_FIRST";
    const isRemoteFirst = connType === "REMOTE_FIRST";

    const isProxyConnection = (() => {
      if (!remoteProxyConnectionConfig?.isEnabled) return false;
      //
      const connectionUrl = remoteProxyConnectionConfig?.connectionUrl;
      const token01 = remoteProxyConnectionConfig?.token; // Fixed typo here
      return Boolean(connectionUrl && token01);
    })();

    const isAnyRemoteEnabled = (() => {
      if (remoteConnectionConfig?.isEnabled) return true;
      if (remoteProxyConnectionConfig?.isEnabled) return true;
      return false;
    })();

    const isLocalEnabled = (() => {
      if (localSqliteDbConfig?.isEnabled) return true;
      return false;
    })();

    const remoteConnectionUrl = (() => {
      if (remoteConnectionConfig?.isEnabled) {
        const connUrl01 = remoteConnectionConfig?.connectionUrl;
        if (connUrl01) return connUrl01;

        const db = remoteConnectionConfig?.databaseName;
        const host = remoteConnectionConfig?.host;
        const username = remoteConnectionConfig?.username;
        const password = remoteConnectionConfig?.password;
        const port = remoteConnectionConfig?.port;

        if (host && port) {
          if (username && password) {
            // http://username:password@localhost:5984/my_database
            if (db) {
              return `http://${username}:${password}@${host}:${port}/${db}`;
            }
            return `http://${username}:${password}@${host}:${port}`;
          }
          if (db) {
            return `http://${host}:${port}/${db}`;
          }
          return `http://${host}:${port}`;
        }
        return null;
      }

      if (remoteProxyConnectionConfig?.isEnabled) {
        const connUrl02 = remoteProxyConnectionConfig?.connectionUrl;
        if (connUrl02) return connUrl02;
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

    if (isLocalFirst) {
      if (!localSqliteDbConfig?.isEnabled) {
        this._pouchInstance = undefined;
        throw new MocodyGenericError("localSqliteDbFilePath not enabled");
      }

      if (!localSqliteDbFilePath) {
        this._pouchInstance = undefined;
        throw new MocodyGenericError("localSqliteDbFilePath not defined");
      }

      this._pouchInstance = new PouchDB(localSqliteDbFilePath, { adapter: this.db_adapter });

      if (this._pouchInstance) {
        await this.applyIndexes({
          dbx: this._pouchInstance,
          indexData: indexes,
          domain: "@localSqliteDbFilePath",
        });
      }
    } else if (isRemoteFirst) {
      if (!remoteConnectionUrl) {
        this._pouchInstance = undefined;
        throw new MocodyGenericError("couchRemoteConnectionUrl not defined");
      }

      this._pouchInstance = this.createRemoteDB({
        remoteConnectionUrl,
        proxyAuthToken: isProxyConnection ? remoteProxyConnectionConfig?.token : undefined,
      });

      if (!isProxyConnection && this._pouchInstance) {
        await this.applyIndexes({
          dbx: this._pouchInstance,
          indexData: indexes,
          domain: "@couchRemoteConnectionUrl",
        });
      }
    } else {
      throw new MocodyGenericError("Invalid connection type");
    }

    const filterSelector01 = syncConfig?.filterSelector || undefined;
    const heartbeat01 = syncConfig?.heartbeat || 20_000;
    const batchSize01 = syncConfig?.batchSize || 100;
    const backoffDelaySeconds01 = syncConfig?.backoffDelayInSeconds || 40_000;

    if (syncConfig?.isSyncFilterSelectorRequired && !filterSelector01) {
      throw new MocodyGenericError("filterSelector not defined");
    }

    // Build the sync options once
    const syncOptions: PouchDB.Replication.SyncOptions = syncConfig?.isLiveSync
      ? {
          live: true,
          retry: true,
          batch_size: batchSize01,
          heartbeat: heartbeat01,
          timeout: heartbeat01 * 2,
          selector: filterSelector01,
          back_off_function: (delay) => {
            if (delay === 0) return 2_000;
            return Math.min(delay * 2, backoffDelaySeconds01);
          },
        }
      : {
          selector: filterSelector01,
        };

    // Determine the opposite target database to sync with
    let syncTargetDb: PouchDB.Database<T> | null = null;

    if (isLocalFirst) {
      if (isAnyRemoteEnabled) {
        if (!remoteConnectionUrl) {
          this._pouchInstance = undefined;
          throw new MocodyGenericError("couchRemoteConnectionUrl not defined for sync");
        }
        // Local instance syncs WITH the Remote instance
        syncTargetDb = this.createRemoteDB({
          remoteConnectionUrl,
          proxyAuthToken: isProxyConnection ? remoteProxyConnectionConfig?.token : undefined,
        });

        if (!isProxyConnection && syncTargetDb && this._pouchInstance) {
          await this.applyIndexes({
            dbx: syncTargetDb,
            indexData: indexes,
            domain: "@SYNC__couchRemoteConnectionUrl",
          });
        }
      }
    } else if (isRemoteFirst) {
      if (isLocalEnabled) {
        if (!localSqliteDbFilePath) {
          this._pouchInstance = undefined;
          throw new MocodyGenericError("localSqliteDbFilePath not defined for local");
        }

        syncTargetDb = new PouchDB<T>(localSqliteDbFilePath, { adapter: this.db_adapter });

        if (syncTargetDb && this._pouchInstance) {
          await this.applyIndexes({
            dbx: syncTargetDb,
            indexData: indexes,
            domain: "@SYNC__localSqliteDbFilePath",
          });
        }
      }
    }

    if (!this._pouchInstance) {
      throw new MocodyGenericError("Instance not initialized");
    }

    if (syncTargetDb) {
      this._pouchInstance
        .sync(syncTargetDb, syncOptions)
        .on("change", (change) => {
          LoggingService.log({ pouch_replication_change: change || null });
        })
        .on("paused", (info) => {
          LoggingService.log({ pouch_replication_paused: info || null });
        })
        .on("error", (err) => {
          LoggingService.log({ pouch_replication_error: err || null });
        })
        .on("active", () => {
          LoggingService.log(`Pouch:::Connection active`);
        })
        .on("denied", (err) => {
          LoggingService.log({ pouch_replication_denied: err || null });
        });
    }

    await UtilService.waitUntilMilliseconds(800);

    return await Promise.resolve(this._pouchInstance);
  }

  private toBasicDoc_RemovePouchMeta(doc: PouchDB.Core.Document<T> | T | Partial<T>) {
    if (!doc) return null;
    const cleanDoc = {} as T;
    if (!doc) return cleanDoc;
    for (const key in doc) {
      if (Object.prototype.hasOwnProperty.call(doc, key) && !this._docMetaFieldsObJ[key]) {
        cleanDoc[key] = doc[key];
      }
    }
    return cleanDoc;
  }

  private docMetaFieldsObject() {
    const docMetaFields = ["_conflicts", "_rev", "_revs_info", "_revisions", "_attachments"];
    const fld: Record<string, string> = {};
    docMetaFields.forEach((f) => {
      fld[f] = f;
    });
    return fld;
  }
}
