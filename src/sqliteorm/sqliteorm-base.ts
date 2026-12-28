import { DatabaseSync, type SQLOutputValue } from "node:sqlite";
import type { IMocodyCoreEntityModel } from "../core/base-schema";
import { MocodyErrorUtilsService, MocodyGenericError } from "../helpers/errors";
import { LoggingService } from "../helpers/logging-service";
import { UtilService } from "../helpers/util-service";
import { SqliteOrmCoreColumnStatic, SqliteOrmInternalIndex } from "./sqliteorm-constants";
import { compileMangoToSqlite } from "./sqliteorm-filter-query-operation";
import type { ISqliteOrmMangoQuery, ISqliteOrmTransaction } from "./sqliteorm-types";

const columnsArrayStatic = Object.values(SqliteOrmCoreColumnStatic);

type IOptions = {
  dbPath: string;
};

type IDbParams = number | string | null;

type IIndexCreate = {
  indexName: string;
  fields: string[];
  tableName: string;
};

export class SqliteOrm<T extends IMocodyCoreEntityModel> {
  readonly dbInstance: DatabaseSync;
  private isDeleteExpiredRecordsRunning: Record<string, boolean> = {};

  private readonly queriableCoreFields: string[] = columnsArrayStatic.filter((f) => {
    return f !== SqliteOrmCoreColumnStatic.tbl_additional_items_content;
  });

  private readonly coreFields = [...columnsArrayStatic];

  constructor(opt: IOptions) {
    this.dbInstance = new DatabaseSync(opt.dbPath, { timeout: 5000 });
    //
    const wals = [`PRAGMA journal_mode = WAL;`, `PRAGMA synchronous = NORMAL;`];
    this.dbInstance.exec(wals.join("\n"));
  }

  async initializeTable({ tableName }: { tableName: string }) {
    this.createTable({ tableName });
    await this.createInternalIndexes({ tableName });
  }

  private createTable({ tableName }: { tableName: string }) {
    const sql = [
      //
      `${SqliteOrmCoreColumnStatic._compositeId} TEXT PRIMARY KEY`,
      `${SqliteOrmCoreColumnStatic.id} TEXT NOT NULL`,
      `${SqliteOrmCoreColumnStatic.featureEntity} TEXT NOT NULL`,
      `${SqliteOrmCoreColumnStatic.dangerouslyExpireAt} TEXT`,
      `${SqliteOrmCoreColumnStatic.dangerouslyExpireAtTTL} TEXT`,
      `${SqliteOrmCoreColumnStatic.tbl_additional_items_content} TEXT NOT NULL CHECK (json_valid(${SqliteOrmCoreColumnStatic.tbl_additional_items_content}))`,
    ].join(",\n");
    this.dbInstance.exec(`CREATE TABLE IF NOT EXISTS ${tableName} (${sql})`);
  }

  async deleteExpiredRecords({ tableName, limit = 500 }: { limit?: number; tableName: string }) {
    try {
      if (this.isDeleteExpiredRecordsRunning[tableName]) return;

      this.isDeleteExpiredRecordsRunning[tableName] = true;

      const nowDate = new Date().toISOString();

      const indexName01 = this.composeFullNameOfIndex({
        tableName,
        indexName: SqliteOrmInternalIndex[SqliteOrmCoreColumnStatic.dangerouslyExpireAt].indexName,
      });

      const sql01 = [
        `SELECT ${SqliteOrmCoreColumnStatic._compositeId}`,
        `FROM ${tableName} INDEXED BY ${indexName01}`,
        `WHERE ${SqliteOrmCoreColumnStatic.dangerouslyExpireAt} > ?`,
        `AND ${SqliteOrmCoreColumnStatic.dangerouslyExpireAt} <= ?`,
        `LIMIT ${limit || 500}`,
      ];

      const sqlSub = sql01.join(" ");

      const sql = [
        //
        `DELETE FROM ${tableName}`,
        `WHERE ${SqliteOrmCoreColumnStatic._compositeId} IN (${sqlSub})`,
      ].join(" ");

      const changesData = await this.prepare_run({
        sql: sql,
        params: ["1900-01-01", nowDate],
      });

      LoggingService.log({
        "@deleteExpiredRecords": true,
        deletedCount: changesData.changes,
      });

      this.isDeleteExpiredRecordsRunning[tableName] = false;

      return {
        deletedCount: changesData.changes,
      };
    } catch (error) {
      this.isDeleteExpiredRecordsRunning[tableName] = false;
      LoggingService.error(error);
      return null;
    }
  }

  async compactDb() {
    try {
      this.dbInstance.exec("PRAGMA wal_checkpoint(TRUNCATE);");
      await UtilService.waitUntilMilliseconds(100);
    } catch (error) {
      LoggingService.error(error);
    }
  }

  async closeDbConnection() {
    try {
      await this.compactDb();
      this.dbInstance.close();
      await UtilService.waitUntilMilliseconds(100);
    } catch (error) {
      LoggingService.error(error);
    }
  }

  private async createInternalIndexes({ tableName }: { tableName: string }) {
    for (const item of Object.values(SqliteOrmInternalIndex)) {
      try {
        await this.createIndex({
          indexName: item.indexName,
          fields: item.fields,
          tableName,
        });
      } catch (error) {
        LoggingService.error(error);
      }
    }
  }

  async createIndex({ indexName, fields, tableName }: IIndexCreate) {
    const checkIndex = await this.getIndexByName({ indexName, tableName });
    if (checkIndex) return { indexName: checkIndex };

    const virtualQuery: string[] = [];
    const indexName01 = this.composeFullNameOfIndex({ indexName, tableName });

    for (const field of fields) {
      if (!this.isFieldPartOfCore(field)) {
        const hasCol = await this.hasColumn({ field, tableName });

        if (!hasCol) {
          const columnPath = `json_extract(${SqliteOrmCoreColumnStatic.tbl_additional_items_content}, '$.${field}')`;

          const sqlVirtual = [
            //
            `ALTER TABLE ${tableName}`,
            `ADD COLUMN ${field} TEXT`,
            `GENERATED ALWAYS AS (${columnPath}) VIRTUAL`,
          ].join("\n");

          virtualQuery.push(sqlVirtual);
        }
      }
    }

    for (const query01 of virtualQuery) {
      LoggingService.logAsString({ "@virtualQuery_CREATE": true, sql: query01 });
      await this.base_exec(query01);
    }

    const sql = [
      //
      `CREATE INDEX IF NOT EXISTS ${indexName01}`,
      `ON ${tableName} (${fields.join(", \n")})`,
    ].join("\n");

    LoggingService.logAsString({ "@createIndex": true, sql });

    await this.base_exec(sql);

    await UtilService.waitUntilMilliseconds(10);

    const indexNameReturn = await this.getIndexByName({ indexName, tableName });
    if (!indexNameReturn) return null;
    return { indexName: indexNameReturn };
  }

  private composeFullNameOfIndex({ indexName, tableName }: { indexName: string; tableName: string }) {
    const prefix01 = `idx_${tableName}`;
    if (indexName.startsWith(prefix01)) return indexName;
    return [prefix01, indexName].join("__");
  }

  private composeNativeId({ featureEntity, dataId }: { featureEntity: string; dataId: string }) {
    MocodyErrorUtilsService.mocody_helper_validateRequiredString({ dataId, featureEntity });

    if (dataId.startsWith(`${featureEntity}:`)) return dataId;
    return [featureEntity, dataId].join(":");
  }

  async getIndexByName({ indexName, tableName }: { indexName: string; tableName: string }) {
    MocodyErrorUtilsService.mocody_helper_validateRequiredString({ indexName });
    const results = await this.getIndexes({ tableName });
    const name01 = this.composeFullNameOfIndex({ indexName, tableName });
    return results.find((f) => f.name.toLowerCase() === name01.toLowerCase())?.name;
  }

  async getColumns({ tableName }: { tableName: string }) {
    const columns = this.dbInstance.prepare(`PRAGMA table_xinfo('${tableName}')`).all();
    const results = columns.map((item) => {
      return {
        name: item["name"] as string,
        hidden: item["hidden"] as number,
      };
    });
    return Promise.resolve(results);
  }

  async hasColumn({ field, tableName }: { field: string; tableName: string }) {
    MocodyErrorUtilsService.mocody_helper_validateRequiredString({ field });
    const columns = await this.getColumns({ tableName });
    return columns.some((f) => f.name.toLowerCase() === field.toLowerCase());
  }

  async getIndexes({ tableName }: { tableName: string }) {
    const sql = [
      //
      `SELECT name, sql`,
      `FROM sqlite_schema`,
      `WHERE type = 'index'`,
      `AND tbl_name = ?`,
      `ORDER BY name`,
    ].join(" \n");

    LoggingService.logAsString({ "@getIndexes": true, sql });
    const result_details = this.dbInstance.prepare(sql).all(tableName);

    const results = result_details.map((item) => {
      return {
        name: item["name"] as string,
        sql: item["sql"] as string,
      };
    });

    return await Promise.resolve(results);
  }

  async deleteIndex({ indexName, tableName }: { indexName: string; tableName: string }) {
    MocodyErrorUtilsService.mocody_helper_validateRequiredString({ indexName });
    const indexName01 = this.composeFullNameOfIndex({ indexName, tableName });
    await this.base_exec(`DROP INDEX IF EXISTS $${indexName01}`);
  }

  private isFieldPartOfCore(field: string) {
    return this.queriableCoreFields.includes(field);
  }

  private async base_exec(sql: string) {
    const result = this.dbInstance.exec(sql);
    return await Promise.resolve(result);
  }

  private async prepare_get({ sql, params }: { sql: string; params: IDbParams[] }) {
    // LoggingService.logAsString({
    //   "@prepare_get": true,
    //   sql: this.flattenToSingleLine(sql),
    //   params,
    // });
    const result = this.dbInstance.prepare(sql).get(...params);
    LoggingService.log({ "@prepare_get": true, RAW_result: result });
    return await Promise.resolve(result);
  }

  private async prepare_all({ sql, params }: { sql: string; params: IDbParams[] }) {
    // LoggingService.logAsString({
    //   "@prepare_all": true,
    //   sql: this.flattenToSingleLine(sql),
    //   params,
    // });
    const result = this.dbInstance.prepare(sql).all(...params);

    LoggingService.log({
      "@prepare_all": true,
      RAW_result_TYPE: typeof result,
      RAW_result: result,
    });
    return await Promise.resolve(result);
  }

  private async prepare_run({ sql, params }: { sql: string; params: IDbParams[] }) {
    // LoggingService.logAsString({
    //   "@prepare_run": true,
    //   sql: this.flattenToSingleLine(sql),
    //   params,
    // });
    const result = this.dbInstance.prepare(sql).run(...params);
    LoggingService.log({ "@prepare_run": true, RAW_result: result });
    return await Promise.resolve(result);
  }

  //@ts-ignore
  private flattenToSingleLine(input: string): string {
    return input
      .replace(/(['"])\s*\+\s*\1/g, "")
      .replace(/\\n\s*/g, " ")
      .replace(/\s+/g, " ")
      .replace(/\(\s+/g, "(")
      .replace(/\s+\)/g, ")")
      .trim();
  }

  private toPlainObject<Tl = T>(obj: Record<string, any>) {
    return JSON.parse(JSON.stringify(obj)) as Tl;
  }

  private extractKeyAndOutput<Tl = T>({ result, fields }: { result: Record<string, SQLOutputValue>; fields: string[] }): Tl {
    const item01 = result[SqliteOrmCoreColumnStatic.tbl_additional_items_content];

    const values01 = (() => {
      try {
        if (!item01) return null;
        if (Buffer.isBuffer(item01)) return JSON.parse(item01.toString());
        if (typeof item01 === "object") return JSON.parse(JSON.stringify(item01));
        if (typeof item01 === "string") return JSON.parse(item01);
        return null;
      } catch (error) {
        LoggingService.error(error);
        return null;
      }
    })();

    if (!(values01 && typeof values01 === "object")) {
      return {
        ...result,
        _compositeId: result[SqliteOrmCoreColumnStatic._compositeId],
        id: result[SqliteOrmCoreColumnStatic.id],
        featureEntity: result[SqliteOrmCoreColumnStatic.featureEntity],
        dangerouslyExpireAt: result[SqliteOrmCoreColumnStatic.dangerouslyExpireAt] || undefined,
        dangerouslyExpireAtTTL: result[SqliteOrmCoreColumnStatic.dangerouslyExpireAtTTL] || undefined,
        [SqliteOrmCoreColumnStatic.tbl_additional_items_content]: undefined,
      } as Tl;
    }

    if (!fields?.length) {
      return {
        ...values01,
        _compositeId: result[SqliteOrmCoreColumnStatic._compositeId],
        id: result[SqliteOrmCoreColumnStatic.id],
        featureEntity: result[SqliteOrmCoreColumnStatic.featureEntity],
        dangerouslyExpireAt: result[SqliteOrmCoreColumnStatic.dangerouslyExpireAt] || undefined,
        dangerouslyExpireAtTTL: result[SqliteOrmCoreColumnStatic.dangerouslyExpireAtTTL] || undefined,
        [SqliteOrmCoreColumnStatic.tbl_additional_items_content]: undefined,
      } as Tl;
    }

    const additionalValues: Record<string, any> = {};

    const fields01 = Array.from(new Set(fields));

    fields01.forEach((field) => {
      const val01 = values01[field];

      if (val01 !== undefined) {
        additionalValues[field] = val01;
      }
    });

    return {
      ...additionalValues,
      _compositeId: result[SqliteOrmCoreColumnStatic._compositeId],
      id: result[SqliteOrmCoreColumnStatic.id],
      featureEntity: result[SqliteOrmCoreColumnStatic.featureEntity],
      dangerouslyExpireAt: result[SqliteOrmCoreColumnStatic.dangerouslyExpireAt] || undefined,
      dangerouslyExpireAtTTL: result[SqliteOrmCoreColumnStatic.dangerouslyExpireAtTTL] || undefined,
      [SqliteOrmCoreColumnStatic.tbl_additional_items_content]: undefined,
    } as Tl;
  }

  async getByIdStrict(params: Parameters<typeof this.getById>[number]) {
    const result01 = await this.getById(params);
    if (!result01) {
      throw new MocodyGenericError("Record not found");
    }
    return result01;
  }

  async findOneById({
    dataId,
    fields,
    featureEntity,
    tableName,
  }: {
    dataId: string;
    fields?: string[];
    featureEntity: string;
    tableName: string;
  }) {
    MocodyErrorUtilsService.mocody_helper_validateRequiredString({ dataId, featureEntity });

    const { out_fields, sql_fields } = this.prepareProjection({
      fields,
      itemsPath: SqliteOrmCoreColumnStatic.tbl_additional_items_content,
    });

    const compositeId = this.composeNativeId({ dataId, featureEntity });

    const sql = [
      //
      `SELECT ${sql_fields}`,
      `FROM "${tableName}"`,
      `WHERE ${SqliteOrmCoreColumnStatic._compositeId} = ?`,
      `AND ${SqliteOrmCoreColumnStatic.featureEntity} = ?`,
    ].join(" ");

    const result = await this.prepare_get({
      sql,
      params: [compositeId, featureEntity],
    });

    if (!result) return null;

    return this.extractKeyAndOutput({ fields: out_fields, result });
  }

  async getById({
    dataId,
    fields,
    featureEntity,
    tableName,
  }: {
    dataId: string;
    fields?: string[];
    featureEntity: string;
    tableName: string;
  }) {
    MocodyErrorUtilsService.mocody_helper_validateRequiredString({ dataId, featureEntity });

    const result = await this.findOneById({
      dataId,
      fields,
      featureEntity,
      tableName,
    });

    return result;
  }

  async update({
    dataId,
    updateData,
    featureEntity,
    tableName,
  }: {
    dataId: string;
    updateData: T;
    featureEntity: string;
    tableName: string;
  }) {
    MocodyErrorUtilsService.mocody_helper_validateRequiredString({ dataId, featureEntity });

    const { params, sql } = await this.updatePrepared({
      dataId,
      updateData,
      featureEntity,
      tableName,
    });

    const result = await this.prepare_run({
      sql,
      params,
    });

    if (result.changes > 0) {
      return await this.getByIdStrict({
        dataId,
        featureEntity,
        tableName,
      });
    }

    throw new MocodyGenericError("Could not update");
  }

  private async updatePrepared({
    dataId,
    updateData,
    featureEntity,
    tableName,
  }: {
    dataId: string;
    updateData: T;
    featureEntity: string;
    tableName: string;
  }) {
    MocodyErrorUtilsService.mocody_helper_validateRequiredString({ dataId, featureEntity });

    const params: IDbParams[] = [];
    const compositeId = this.composeNativeId({
      dataId,
      featureEntity,
    });

    const updateData02 = this.toPlainObject(updateData);

    await this.getByIdStrict({ dataId, featureEntity, tableName });

    const sql = [`UPDATE "${tableName}"`];

    {
      const { id, featureEntity, ...updateData01 } = this.toPlainObject(updateData);
      delete updateData01.dangerouslyExpireAt;
      delete updateData01.dangerouslyExpireAtTTL;
      delete updateData01[SqliteOrmCoreColumnStatic._compositeId];
      sql.push(`SET ${SqliteOrmCoreColumnStatic.tbl_additional_items_content} = json(?)`);
      params.push(JSON.stringify(updateData01));
    }

    if (updateData02.dangerouslyExpireAtTTL) {
      sql.push(`, ${SqliteOrmCoreColumnStatic.dangerouslyExpireAtTTL} = ?`);
      params.push(updateData02.dangerouslyExpireAtTTL.toString());
    }

    if (updateData02.dangerouslyExpireAt) {
      sql.push(`, ${SqliteOrmCoreColumnStatic.dangerouslyExpireAt} = ?`);
      params.push(updateData02.dangerouslyExpireAt.toString());
    }

    {
      sql.push(`WHERE ${SqliteOrmCoreColumnStatic._compositeId} = ?`);
      params.push(compositeId);
    }

    {
      sql.push(`AND ${SqliteOrmCoreColumnStatic.featureEntity} = ?`);
      params.push(featureEntity);
    }

    LoggingService.logAsString({ "@update": true, sql, params });

    return { sql: sql.join(" "), params };
  }

  async getByIds({
    dataIds,
    fields,
    featureEntity,
    tableName,
  }: {
    dataIds: string[];
    fields?: string[];
    featureEntity: string;
    tableName: string;
  }) {
    if (!dataIds?.length) return [];
    MocodyErrorUtilsService.mocody_helper_validateRequiredString({ featureEntity });

    const dataIdsParams = Array.from(new Set(dataIds));
    const placeholders = dataIdsParams.map(() => "?").join(", ");
    const dataIdsParamsComp = dataIdsParams.map((dataId) => {
      return this.composeNativeId({ dataId, featureEntity });
    });

    const { out_fields, sql_fields } = this.prepareProjection({
      fields,
      itemsPath: SqliteOrmCoreColumnStatic.tbl_additional_items_content,
    });

    const sql = [
      //
      `SELECT ${sql_fields}`,
      `FROM "${tableName}"`,
      `WHERE ${SqliteOrmCoreColumnStatic._compositeId} IN (${placeholders})`,
      `AND ${SqliteOrmCoreColumnStatic.featureEntity} = ?`,
    ].join(" ");

    LoggingService.logAsString({ "@getByIds": true, sql, params: dataIdsParams });

    const rows = await this.prepare_all({
      sql,
      params: [...dataIdsParamsComp, featureEntity],
    });

    const results = rows.map((result) => this.extractKeyAndOutput({ fields: out_fields, result }));
    return results;
  }

  private prepareProjection({ fields, itemsPath }: { fields?: string[]; itemsPath: string }) {
    const projs: string[] = [];
    const outFields = new Set<string>();

    fields?.forEach((fieldName) => {
      outFields.add(fieldName);
      if (this.queriableCoreFields.includes(fieldName)) {
        projs.push(fieldName);
      } else {
        projs.push(`json_extract("${itemsPath}", '$.${fieldName}') AS ${fieldName}`);
      }
    });

    if (projs?.length) {
      return {
        sql_fields: Array.from(new Set([...projs, itemsPath])).join(", "),
        out_fields: [...Array.from(outFields)],
      };
    }

    return {
      sql_fields: Array.from(new Set([...this.coreFields, itemsPath])).join(", "),
      out_fields: [],
    };
  }

  async queryReady<Tl = T>({ query, tableName }: { query: ISqliteOrmMangoQuery<Tl>; tableName: string }) {
    const queryOpt = compileMangoToSqlite(query);
    let indexNameInclude = "";

    if (query?.useIndex) {
      const indexName01 = this.composeFullNameOfIndex({
        indexName: query.useIndex,
        tableName,
      });
      indexNameInclude = `INDEXED BY ${indexName01}`;
    }

    const { sql_fields, out_fields } = this.prepareProjection({
      fields: query.fields,
      itemsPath: SqliteOrmCoreColumnStatic.tbl_additional_items_content,
    });

    const sql01 = [
      //
      `SELECT ${sql_fields}`,
      `FROM ${tableName} ${indexNameInclude}`,
      `WHERE ${queryOpt.where}`,
    ];

    if (queryOpt.orderBy) {
      sql01.push(queryOpt.orderBy);
    }

    if (queryOpt.paginationSql) {
      sql01.push(queryOpt.paginationSql);
    }

    const sql = sql01.join("\n");
    const params = queryOpt.params;

    LoggingService.logAsString({
      "@queryReady": true,
      sql: sql01.join(" "),
      params,
    });

    const rows = await this.prepare_all({
      sql,
      params,
    });

    LoggingService.logAsString({ rows });

    const results = rows.map((result) => this.extractKeyAndOutput<Tl>({ fields: out_fields, result }));
    LoggingService.logAsString({ results });
    return results;
  }

  async createDocument({ dataInput, tableName }: { dataInput: T; tableName: string }) {
    const { params, sql } = await this.createPreparedInsert({ dataInput, tableName });

    const result = await this.prepare_run({
      sql,
      params,
    });

    LoggingService.logAsString({ result_create: result });

    const data01 = await this.getByIdStrict({
      tableName,
      dataId: dataInput.id,
      featureEntity: dataInput.featureEntity,
    });
    return data01;
  }

  private async createPreparedInsert({ dataInput, tableName }: { dataInput: T; tableName: string }) {
    const { id, featureEntity, dangerouslyExpireAt, dangerouslyExpireAtTTL, ...item } = dataInput;

    MocodyErrorUtilsService.mocody_helper_validateRequiredString({ id, featureEntity });

    const compositeId = this.composeNativeId({
      dataId: id,
      featureEntity,
    });

    const coreFields = [
      //
      `${SqliteOrmCoreColumnStatic._compositeId}`,
      `${SqliteOrmCoreColumnStatic.id}`,
      `${SqliteOrmCoreColumnStatic.featureEntity}`,
      `${SqliteOrmCoreColumnStatic.dangerouslyExpireAt}`,
      `${SqliteOrmCoreColumnStatic.dangerouslyExpireAtTTL}`,
      `${SqliteOrmCoreColumnStatic.tbl_additional_items_content}`,
    ];

    const sql = [
      //
      `INSERT INTO ${tableName} (${coreFields.join(", ")})`,
      `VALUES (?, ?, ?, ?, ?, json(?))`,
    ].join(" \n");

    const params = [
      compositeId,
      id,
      featureEntity,
      dangerouslyExpireAt?.toString() || null,
      dangerouslyExpireAtTTL?.toString() || null,
      JSON.stringify(item),
    ];

    return { sql, params };
  }

  async transactionExecute(dataTransacts: ISqliteOrmTransaction<T>[]) {
    this.dbInstance.exec("BEGIN");
    try {
      for (const itemData of dataTransacts) {
        if (itemData.kind === "create") {
          const { params, sql } = await this.createPreparedInsert({
            dataInput: itemData.data,
            tableName: itemData.tableName,
          });
          await this.prepare_run({ params, sql });
        } else if (itemData.kind === "update") {
          const { params, sql } = await this.updatePrepared({
            dataId: itemData.dataId,
            updateData: itemData.data,
            featureEntity: itemData.featureEntity,
            tableName: itemData.tableName,
          });
          await this.prepare_run({ params, sql });
        } else if (itemData.kind === "delete") {
          const { params, sql } = await this.deleteById_Prepare({
            dataId: itemData.dataId,
            featureEntity: itemData.featureEntity,
            tableName: itemData.tableName,
          });
          await this.prepare_run({ params, sql });
        } else {
          throw new MocodyGenericError(`Invalid transaction kind: ${(itemData as any)?.kind}`);
        }
      }
      this.dbInstance.exec("COMMIT");
    } catch (err) {
      // Only roll back if the transaction is still active
      if (this.dbInstance.isTransaction) {
        this.dbInstance.exec("ROLLBACK");
      }
      throw err;
    }
  }

  private async deleteById_Prepare({
    dataId,
    featureEntity,
    tableName,
  }: {
    dataId: string;
    featureEntity: string;
    tableName: string;
  }) {
    MocodyErrorUtilsService.mocody_helper_validateRequiredString({ dataId, featureEntity });

    const compositeId = this.composeNativeId({
      dataId,
      featureEntity,
    });

    const sql = [
      //
      `DELETE FROM "${tableName}"`,
      `WHERE ${SqliteOrmCoreColumnStatic._compositeId} = ?`,
      `AND ${SqliteOrmCoreColumnStatic.featureEntity} = ?`,
    ].join(" ");

    return {
      sql,
      params: [compositeId, featureEntity],
    };
  }

  async deleteById({ dataId, featureEntity, tableName }: { dataId: string; featureEntity: string; tableName: string }) {
    MocodyErrorUtilsService.mocody_helper_validateRequiredString({ dataId, featureEntity });

    const data01 = await this.getByIdStrict({ dataId, featureEntity, tableName });

    const { params, sql } = await this.deleteById_Prepare({
      dataId: data01.id,
      featureEntity,
      tableName,
    });

    const result = await this.prepare_run({
      sql,
      params,
    });

    if (result.changes > 0) return data01;
    throw new MocodyGenericError("Could not delete");
  }
}

/*

  private streadDataOutput<Tl = T>(result: Record<string, SQLOutputValue>) {
    const result01 = this.streadDataOutputBase(result);

    const values01 = (() => {
      if (!result01?.tbl_additional_items_content) return {};
      if (typeof result01.tbl_additional_items_content === "object") return result01.tbl_additional_items_content;
      return {};
    })();

    // LoggingService.logAsString({ "@streadDataOutput": true, values01 });

    return this.toPlainObject<Tl>({
      ...result01,
      ...values01,
      id: result01.id,
      featureEntity: result01.featureEntity,
      dangerouslyExpireAt: result01.dangerouslyExpireAt || undefined,
      dangerouslyExpireAtTTL: result01.dangerouslyExpireAtTTL || undefined,
      [SqliteOrmCoreColumnStatic._compositeId]: undefined,
      [SqliteOrmCoreColumnStatic.tbl_additional_items_content]: undefined,
    });
  }

  private streadDataOutputBase(result: Record<string, SQLOutputValue>) {
    const item01 = result[SqliteOrmCoreColumnStatic.tbl_additional_items_content];

    LoggingService.log({
      "@streadDataOutputBase": true,
      item01__TYPE: typeof item01,
    });

    const values01 = (() => {
      if (!item01) return null;
      if (Buffer.isBuffer(item01)) return JSON.parse(item01.toString());
      if (typeof item01 === "object") return JSON.parse(JSON.stringify(item01));
      if (typeof item01 === "string") return JSON.parse(item01);
      return item01.toString();
    })();

    if (!values01) {
      return {
        ...result,
        _compositeId: result[SqliteOrmCoreColumnStatic._compositeId],
        id: result[SqliteOrmCoreColumnStatic.id],
        featureEntity: result[SqliteOrmCoreColumnStatic.featureEntity],
        dangerouslyExpireAt: result[SqliteOrmCoreColumnStatic.dangerouslyExpireAt],
        dangerouslyExpireAtTTL: result[SqliteOrmCoreColumnStatic.dangerouslyExpireAtTTL],
        [SqliteOrmCoreColumnStatic.tbl_additional_items_content]: undefined,
      };
    }

    return {
      _compositeId: result[SqliteOrmCoreColumnStatic._compositeId],
      id: result[SqliteOrmCoreColumnStatic.id],
      featureEntity: result[SqliteOrmCoreColumnStatic.featureEntity],
      dangerouslyExpireAt: result[SqliteOrmCoreColumnStatic.dangerouslyExpireAt],
      dangerouslyExpireAtTTL: result[SqliteOrmCoreColumnStatic.dangerouslyExpireAtTTL],
      [SqliteOrmCoreColumnStatic.tbl_additional_items_content]: values01,
    };
  }


*/
