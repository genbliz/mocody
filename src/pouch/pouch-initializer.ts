import type Nano from "nano";
import throat from "throat";
import path from "node:path";
//
import PouchDB00 from "pouchdb-core";
import pouchdbFind from "pouchdb-find";
import pouchdbhttp from "pouchdb-adapter-http";
import pouchdbmapreduce from "pouchdb-mapreduce";
import pouchdbreplication from "pouchdb-replication";
//
import { LoggingService } from "../helpers/logging-service";
import type { IMocodyCoreEntityModel } from "../core/base-schema";
import { MocodyGenericError } from "../helpers/errors";
import { UtilService } from "../helpers/util-service";

const concurrency = throat(1);

type IFindOptions = {
  featureEntity: string;
  skip: number | undefined;
  limit: number | undefined;
  selector: Nano.MangoSelector;
  fields: string[] | undefined;
  use_index: string;
  sort?: { [propName: string]: "asc" | "desc" }[];
};

type IOptions = {
  connType: "LOCAL_FIRST" | "REMOTE_FIRST";
  localSqliteDbConfig?: {
    fileName: string;
    folderFullPath: string;
    fileExt?: ".sqlite" | ".db";
  };
  remoteConnectionConfig?: {
    /**
     * sample: http://username:password@localhost:5984/my_database
     *
     * proxy sample: http://127.0.0.1:8701/db-sync
     *
     * proxy sample: http://sync.example.com/db-sync
     */
    connectionUrl: string;
    databaseName?: string;
    proxyAuthToken?: string;
    isProxy?: boolean;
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
  private pouchWithPlugins: typeof PouchDB00 | null = null;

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
    await db01.createIndex({
      index: {
        fields: fields,
        name: indexName,
        ddoc: indexName,
        type: "json",
      },
    });
  }

  async getById({ nativeId }: { nativeId: string }) {
    const doc = await this.pouch_getById({ nativeId });
    return this.toBasicDoc_RemovePouchMeta(doc);
  }

  async pouch_getById({ nativeId }: { nativeId: string }) {
    const db01 = await this.pouch_getDbInstance();
    return await db01.get(nativeId);
  }

  async getManyByIds({ nativeIds }: { nativeIds: string[] }) {
    const results = await this.pouch_getManyByIds({ nativeIds });
    const dataList: T[] = [];
    for (const item of results.rows) {
      if (item && "doc" in item && item.doc) {
        const doc01 = this.toBasicDoc_RemovePouchMeta(item.doc);
        dataList.push(doc01);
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

  async findPartitionedDocs({ featureEntity, selector, fields, use_index, sort, limit, skip }: IFindOptions) {
    return await this.pouch_findPartitionedDocs({
      featureEntity,
      selector,
      fields,
      use_index,
      sort,
      limit,
      skip,
    });
  }

  private async pouch_findPartitionedDocs({ featureEntity, selector, fields, use_index, sort, limit, skip }: IFindOptions) {
    const db01 = await this.pouch_getDbInstance();
    const paramsQ = {
      selector: { ...selector },
      fields,
      use_index,
      sort: sort?.length ? sort : undefined,
      limit,
      skip,
    };
    LoggingService.logAsString(paramsQ);
    return await db01.find(paramsQ);
  }

  async deleteById({ nativeId }: { nativeId: string }) {
    const db01 = await this.pouch_deleteById({ nativeId });
    return db01;
  }

  async pouch_deleteById({ nativeId }: { nativeId: string }) {
    const db01 = await this.pouch_getDbInstance();
    const doc = await this.pouch_getById({ nativeId });
    const response = await db01.remove({
      _id: doc._id,
      _rev: doc._id,
    });
    return response;
  }

  async pouch_getDbInstance() {
    return await concurrency(() => this.pouch_getDbInstanceBase());
  }

  // private getPouchWithPlugins() {
  //   return (
  //     PouchDB00.plugin(pouchdbhttp)
  //       //
  //       .plugin(pouchdbmapreduce)
  //       .plugin(pouchdbreplication)
  //       .plugin(pouchdbFind)
  //   );
  // }

  private getPouchWithPlugins() {
    if (!this.pouchWithPlugins) {
      this.pouchWithPlugins = PouchDB00.plugin(pouchdbhttp)
        .plugin(pouchdbmapreduce)
        .plugin(pouchdbreplication)
        .plugin(pouchdbFind);
    }
    return this.pouchWithPlugins;
  }

  private createRemoteDB({
    proxyAuthToken,
    remoteConnectionUrl,
  }: {
    proxyAuthToken?: string;
    remoteConnectionUrl: string;
  }): PouchDB.Database<T> {
    const PouchDB = this.getPouchWithPlugins();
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

  private async pouch_getDbInstanceBase() {
    if (this._pouchInstance) return this._pouchInstance;

    const {
      //
      indexes,
      connType,
      localSqliteDbConfig,
      remoteConnectionConfig,
      syncConfig,
    } = this.baseConfig;

    const isLocalFirst = connType === "LOCAL_FIRST";
    const isRemoteFirst = connType === "REMOTE_FIRST";

    const remoteConnectionUrl = (() => {
      const connUrl = remoteConnectionConfig?.connectionUrl;
      if (!connUrl) return undefined;
      return connUrl;
    })();

    const localSqliteDbFilePath = (() => {
      const dbName01 = localSqliteDbConfig?.fileName;
      const fileExtension01 = localSqliteDbConfig?.fileExt || ".sqlite";

      if (!localSqliteDbConfig?.folderFullPath) return undefined;
      if (!localSqliteDbConfig?.fileExt) return undefined;
      if (!dbName01) return undefined;
      //
      const fileName = `${dbName01}${fileExtension01}`;
      return path.join(localSqliteDbConfig.folderFullPath, fileName);
    })();

    if (isLocalFirst) {
      if (!localSqliteDbFilePath) {
        throw new MocodyGenericError("localSqliteDbFilePath not defined");
      }

      const PouchDB = this.getPouchWithPlugins();

      this._pouchInstance = new PouchDB(localSqliteDbFilePath, { adapter: "nodesqlite" });
    } else {
      if (!remoteConnectionUrl) {
        throw new MocodyGenericError("couchRemoteConnectionUrl not defined");
      }
      this._pouchInstance = this.createRemoteDB({
        remoteConnectionUrl,
        proxyAuthToken: remoteConnectionConfig?.proxyAuthToken,
      });
    }

    try {
      if (indexes?.length) {
        for (const indexItem of indexes) {
          await this.pouch_createIndex({ ...indexItem, dbx: this._pouchInstance });
        }
      }
    } catch (error) {
      LoggingService.error(error);
    }

    const filterSelector01 = syncConfig?.filterSelector || undefined;
    const heartbeat01 = syncConfig?.heartbeat || 20_000;
    const batchSize01 = syncConfig?.batchSize || 100;
    const backoffDelaySeconds01 = syncConfig?.backoffDelayInSeconds || 40_000;

    if (syncConfig?.isSyncFilterSelectorRequired && !filterSelector01) {
      throw new MocodyGenericError("filterSelector not defined");
    }

    if (isLocalFirst && remoteConnectionUrl) {
      if (syncConfig?.isLiveSync) {
        this._pouchInstance
          .sync(remoteConnectionUrl, {
            live: true,
            retry: true,
            batch_size: batchSize01,
            heartbeat: heartbeat01,
            timeout: heartbeat01 * 2,
            selector: filterSelector01,
            back_off_function: (delay) => {
              if (delay === 0) return 20_00; // Start retries at 2 seconds
              return Math.min(delay * 2, backoffDelaySeconds01); // Double up to max 60 seconds
            },
          })
          .on("change", (change) => {
            LoggingService.log({ pouch_replication_change: change });
          })
          .on("paused", (info) => {
            // replication was paused, usually because of a lost connection
            LoggingService.log({ pouch_replication_paused: info });
          })
          .on("error", (err) => {
            // totally unhandled error (shouldn't happen)
            LoggingService.log({ pouch_replication_error: err });
          })
          .on("active", () => {
            LoggingService.log(`Pouch:::Connection active`);
          })
          .on("denied", (err) => {
            LoggingService.log(`Pouch:::Connection denied`);
          });
      } else {
        this._pouchInstance
          .sync(remoteConnectionUrl, { selector: filterSelector01 })
          .on("change", (change) => {
            LoggingService.log({ pouch_replication_change: change });
          })
          .on("paused", (info) => {
            // replication was paused, usually because of a lost connection
            LoggingService.log({ pouch_replication_paused: info });
          })
          .on("error", (err) => {
            // totally unhandled error (shouldn't happen)
            LoggingService.log({ pouch_replication_error: err });
          })
          .on("active", () => {
            LoggingService.log(`Pouch:::Connection active`);
          })
          .on("denied", (err) => {
            LoggingService.log(`Pouch:::Connection denied`);
          });
      }
    } else if (isRemoteFirst && localSqliteDbFilePath) {
      if (syncConfig?.isLiveSync) {
        this._pouchInstance
          .sync(localSqliteDbFilePath, {
            live: true,
            retry: true,
            batch_size: batchSize01,
            heartbeat: heartbeat01,
            timeout: heartbeat01 * 2,
            selector: filterSelector01,
            back_off_function: (delay) => {
              if (delay === 0) return 20_00; // Start retries at 2 seconds
              return Math.min(delay * 2, backoffDelaySeconds01); // Double up to max 60 seconds
            },
          })
          .on("change", (change) => {
            LoggingService.log({ pouch_replication_change: change });
          })
          .on("paused", (info) => {
            // replication was paused, usually because of a lost connection
            LoggingService.log({ pouch_replication_paused: info });
          })
          .on("error", (err) => {
            // totally unhandled error (shouldn't happen)
            LoggingService.log({ pouch_replication_error: err });
          })
          .on("active", () => {
            LoggingService.log(`Pouch:::Connection active`);
          })
          .on("denied", (err) => {
            LoggingService.log(`Pouch:::Connection denied`);
          });
      } else {
        this._pouchInstance
          .sync(localSqliteDbFilePath, { selector: filterSelector01 })
          .on("change", (change) => {
            LoggingService.log({ pouch_replication_change: change });
          })
          .on("paused", (info) => {
            // replication was paused, usually because of a lost connection
            LoggingService.log({ pouch_replication_paused: info });
          })
          .on("error", (err) => {
            // totally unhandled error (shouldn't happen)
            LoggingService.log({ pouch_replication_error: err });
          })
          .on("active", () => {
            LoggingService.log(`Pouch:::Connection active`);
          })
          .on("denied", () => {
            LoggingService.log(`Pouch:::Connection denied`);
          });
      }
    }

    await UtilService.waitUntilMilliseconds(800);

    return await Promise.resolve(this._pouchInstance);
  }

  private toBasicDoc_RemovePouchMeta(doc: PouchDB.Core.Document<T> | T | Partial<T>) {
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
