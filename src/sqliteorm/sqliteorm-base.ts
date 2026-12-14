import { DatabaseSync, type SQLOutputValue } from "node:sqlite";
import type { IMocodyCoreEntityModel } from "../core/base-schema";
import { MocodyGenericError } from "../helpers/errors";
import { LoggingService } from "../helpers/logging-service";
import { UtilService } from "../helpers/util-service";
import type { IMocodyTransactionPrepare } from "../type";
import { compileMangoToSqlite, coreColumnsStatic } from "./sqliteorm-filter-query-operation";
import type { ISqliteOrmMangoQuery } from "./sqliteorm-types";

const columnsArrayStatic = Object.values(coreColumnsStatic);

type IOptions = {
  dbPath: string;
  tableName: "documents" | "documents_deleted";
};

type IDbParams = number | string | null;

export type ISqliteOrmTransaction<T> = IMocodyTransactionPrepare<T>;

export class SqliteOrm<T extends IMocodyCoreEntityModel> {
  readonly dbInstance: DatabaseSync;
  readonly tableName: IOptions["tableName"];
  private readonly queriableCoreFields: string[] = columnsArrayStatic.filter((f) => {
    return f !== coreColumnsStatic.tbl_additional_items_content;
  });

  private readonly coreFields = [...columnsArrayStatic];

  private readonly internaleIndexes = {
    [coreColumnsStatic.dangerouslyExpireAt]: {
      indexName: `${coreColumnsStatic.dangerouslyExpireAt}_index`,
      fields: [coreColumnsStatic.dangerouslyExpireAt],
    },
  };

  constructor(opt: IOptions) {
    this.dbInstance = new DatabaseSync(opt.dbPath, { timeout: 5000 });
    //
    const wals = [
      //
      `PRAGMA journal_mode = WAL;`,
      `PRAGMA synchronous = NORMAL;`,
      `PRAGMA foreign_keys = ON;`,
    ];
    this.dbInstance.exec(wals.join("\n"));
    //
    this.tableName = opt.tableName;
    this.createTable();
    this.createInternalIndexes().catch(() => {});
  }

  private createTable() {
    const sql = [
      //
      `${coreColumnsStatic.id} TEXT PRIMARY KEY`,
      `${coreColumnsStatic.featureEntity} TEXT NOT NULL`,
      `${coreColumnsStatic.dangerouslyExpireAt} TEXT`,
      `${coreColumnsStatic.dangerouslyExpireAtTTL} TEXT`,
      `${coreColumnsStatic.tbl_additional_items_content} TEXT NOT NULL CHECK (json_valid(${coreColumnsStatic.tbl_additional_items_content}))`,
    ].join(",\n");
    this.dbInstance.exec(`CREATE TABLE IF NOT EXISTS ${this.tableName} (${sql})`);
  }

  async deleteExpiredRecords() {
    try {
      const nowDate = new Date().toISOString();
      const sql01 = [
        `SELECT ${coreColumnsStatic.id}`,
        `FROM ${this.tableName}`,
        `WHERE ${coreColumnsStatic.dangerouslyExpireAt} > ?`,
        `AND ${coreColumnsStatic.dangerouslyExpireAt} <= ?`,
        `LIMIT 500`,
      ];

      const sqlSub = sql01.join(" ");

      const changesData = await this.prepare_run({
        sql: `DELETE FROM ${this.tableName} WHERE ${coreColumnsStatic.id} IN (${sqlSub})`,
        params: ["1900-01-01", nowDate],
      });

      LoggingService.log({
        "@deleteExpiredRecords": true,
        deletedCount: changesData.changes,
      });
      return {
        deletedCount: changesData.changes,
      };
    } catch (error) {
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

  private async createInternalIndexes() {
    for (const item of Object.values(this.internaleIndexes)) {
      try {
        await this.createIndex({
          indexName: item.indexName,
          fields: item.fields,
        });
      } catch (error) {
        LoggingService.error(error);
      }
    }
  }

  async createIndex({ indexName, fields }: { indexName: string; fields: string[] }) {
    const checkIndex = await this.getIndexByName({ indexName });
    if (checkIndex) return { indexName: checkIndex };

    const virtualQuery: string[] = [];
    const indexName01 = this.composeFullNameOfIndex({ indexName });

    for (const field of fields) {
      if (!this.isFieldPartOfCore(field)) {
        const hasCol = await this.hasColumn({ field });

        if (!hasCol) {
          const columnPath = `json_extract(${coreColumnsStatic.tbl_additional_items_content}, '$.${field}')`;

          const sqlVirtual = [
            //
            `ALTER TABLE ${this.tableName}`,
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
      `ON ${this.tableName} (${fields.join(", \n")})`,
    ].join("\n");

    LoggingService.logAsString({ "@createIndex": true, sql });

    await this.base_exec(sql);

    await UtilService.waitUntilMilliseconds(10);

    const indexNameReturn = await this.getIndexByName({ indexName });
    if (!indexNameReturn) return null;
    return { indexName: indexNameReturn };
  }

  private composeFullNameOfIndex({ indexName }: { indexName: string }) {
    const prefix01 = `idx_${this.tableName}`;
    if (indexName.startsWith(prefix01)) return indexName;
    return [prefix01, indexName].join("__");
  }

  async getIndexByName({ indexName }: { indexName: string }) {
    const results = await this.getIndexes();
    const name01 = this.composeFullNameOfIndex({ indexName });
    return results.find((f) => f.name.toLowerCase() === name01.toLowerCase())?.name;
  }

  async getColumns() {
    const columns = this.dbInstance.prepare(`PRAGMA table_xinfo('${this.tableName}')`).all();
    const results = columns.map((item) => {
      return {
        name: item["name"] as string,
        hidden: item["hidden"] as number,
      };
    });
    return Promise.resolve(results);
  }

  async hasColumn({ field }: { field: string }) {
    const columns = await this.getColumns();
    return columns.some((f) => f.name.toLowerCase() === field.toLowerCase());
  }

  async getIndexes() {
    const sql = [
      //
      `SELECT name, sql`,
      `FROM sqlite_schema`,
      `WHERE type = 'index'`,
      `AND tbl_name = ?`,
      `ORDER BY name`,
    ].join(" \n");

    LoggingService.logAsString({ "@getIndexes": true, sql });
    const result_details = this.dbInstance.prepare(sql).all(this.tableName);

    const results = result_details.map((item) => {
      return {
        name: item["name"] as string,
        sql: item["sql"] as string,
      };
    });

    return await Promise.resolve(results);
  }

  async deleteIndex({ indexName }: { indexName: string }) {
    const indexName01 = this.composeFullNameOfIndex({ indexName });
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
    LoggingService.logAsString({
      "@prepare_get": true,
      sql: this.flattenToSingleLine(sql),
      params,
    });
    const result = this.dbInstance.prepare(sql).get(...params);
    return await Promise.resolve(result);
  }

  private async prepare_all({ sql, params }: { sql: string; params: IDbParams[] }) {
    LoggingService.logAsString({
      "@prepare_all": true,
      sql: this.flattenToSingleLine(sql),
      params,
    });
    const result = this.dbInstance.prepare(sql).all(...params);
    return await Promise.resolve(result);
  }

  private async prepare_run({ sql, params }: { sql: string; params: IDbParams[] }) {
    LoggingService.logAsString({
      "@prepare_run": true,
      sql: this.flattenToSingleLine(sql),
      params,
    });
    const result = this.dbInstance.prepare(sql).run(...params);
    return await Promise.resolve(result);
  }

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

  private streadDataOutput<Tl = T>(result: Record<string, SQLOutputValue>) {
    const result01 = this.streadDataOutputBase(result);

    const values01 = (() => {
      if (!result01?.tbl_additional_items_content) return {};
      if (typeof result01.tbl_additional_items_content === "object") return result01.tbl_additional_items_content;
      return {};
    })();

    LoggingService.logAsString({ "@streadDataOutput": true, values01 });

    return this.toPlainObject<Tl>({
      ...result01,
      ...values01,
      id: result01.id,
      featureEntity: result01.featureEntity,
      dangerouslyExpireAt: result01.dangerouslyExpireAt || undefined,
      dangerouslyExpireAtTTL: result01.dangerouslyExpireAtTTL || undefined,
      [coreColumnsStatic.tbl_additional_items_content]: undefined,
    });
  }

  private streadDataOutputBase(result: Record<string, SQLOutputValue>) {
    LoggingService.logAsString({ result_RAW: result });

    const item01 = result[coreColumnsStatic.tbl_additional_items_content];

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
        id: result.id,
        featureEntity: result.featureEntity,
        dangerouslyExpireAt: result.dangerouslyExpireAt,
        dangerouslyExpireAtTTL: result.dangerouslyExpireAtTTL,
        [coreColumnsStatic.tbl_additional_items_content]: undefined,
      };
    }

    return {
      id: result.id,
      featureEntity: result.featureEntity,
      dangerouslyExpireAt: result.dangerouslyExpireAt,
      dangerouslyExpireAtTTL: result.dangerouslyExpireAtTTL,
      [coreColumnsStatic.tbl_additional_items_content]: values01,
    };
  }

  async getByIdStrict(params: Parameters<typeof this.getById>[number]) {
    const result01 = await this.getById(params);
    if (!result01) {
      throw new MocodyGenericError("Record not found");
    }
    return result01;
  }

  async findOneById({ dataId, fields }: { dataId: string; fields?: string[] }) {
    const fields01 = this.prepareProjection({
      fields,
      itemsPath: coreColumnsStatic.tbl_additional_items_content,
    });

    const sql = [
      //
      `SELECT ${fields01}`,
      `FROM "${this.tableName}"`,
      `WHERE id = ?`,
    ].join(" ");

    LoggingService.logAsString({ "@findOneById": true, sql, params: [dataId] });
    const result = await this.prepare_get({ sql, params: [dataId] });

    if (!result) return null;

    return this.streadDataOutputBase(result);
  }

  async getById({ dataId, fields }: { dataId: string; fields?: string[] }) {
    const result = await this.findOneById({ dataId, fields });
    if (!result) return null;
    return this.streadDataOutput(result);
  }

  async update({ dataId, updateData }: { dataId: string; updateData: T }) {
    const { params, sql } = await this.updatePrepared({ dataId, updateData });

    const result = await this.prepare_run({
      sql,
      params,
    });

    if (result.changes > 0) {
      return await this.getByIdStrict({ dataId });
    }

    throw new MocodyGenericError("Could not update");
  }

  private async updatePrepared({ dataId, updateData }: { dataId: string; updateData: T }) {
    const params: IDbParams[] = [];
    const updateData02 = this.toPlainObject(updateData);

    const sql = [`UPDATE "${this.tableName}"`];

    {
      const { id, ...updateData01 } = this.toPlainObject(updateData);
      delete updateData01.dangerouslyExpireAt;
      delete updateData01.dangerouslyExpireAtTTL;
      sql.push(`SET ${coreColumnsStatic.tbl_additional_items_content} = json(?)`);
      params.push(JSON.stringify(updateData01));
    }

    if (updateData02.dangerouslyExpireAtTTL) {
      sql.push(`, ${coreColumnsStatic.dangerouslyExpireAtTTL} = ?`);
      params.push(updateData02.dangerouslyExpireAtTTL.toString());
    }

    if (updateData02.dangerouslyExpireAt) {
      sql.push(`, ${coreColumnsStatic.dangerouslyExpireAt} = ?`);
      params.push(updateData02.dangerouslyExpireAt.toString());
    }

    {
      sql.push(`WHERE id = ?`);
      params.push(dataId);
    }

    LoggingService.logAsString({ "@update": true, sql, params });

    return { sql: sql.join(" "), params };
  }

  async getByIds({ dataIds, fields }: { dataIds: string[]; fields?: string[] }) {
    if (!dataIds?.length) return [];
    const params = Array.from(new Set(dataIds));
    const placeholders = params.map(() => "?").join(", ");

    const fields01 = this.prepareProjection({
      fields,
      itemsPath: coreColumnsStatic.tbl_additional_items_content,
    });

    const sql = [
      //
      `SELECT ${fields01}`,
      `FROM "${this.tableName}"`,
      `WHERE id IN (${placeholders})`,
    ].join(" ");

    LoggingService.logAsString({ "@getByIds": true, sql, params });

    const rows = await this.prepare_all({
      sql,
      params,
    });
    const results = rows.map((k) => this.streadDataOutput(k));
    return results;
  }

  async getByIds_Query<Tl = T>({ dataIds, fields }: { dataIds: string[]; fields?: string[] }) {
    return this.queryReady<Tl>({
      selector: { id: { $in: dataIds } } as any,
      fields,
    });
  }

  private prepareProjection({ fields, itemsPath }: { fields?: string[]; itemsPath: string }) {
    const projs: string[] = [];

    fields?.forEach((fieldName) => {
      if (this.queriableCoreFields.includes(fieldName)) {
        projs.push(fieldName);
      } else {
        projs.push(`json_extract("${itemsPath}", '$.${fieldName}') AS ${fieldName}`);
      }
    });

    if (projs?.length) {
      return projs.join(", ");
    }
    return this.coreFields.join(", ");
  }

  async queryReady<Tl = T>(mangoQuery: ISqliteOrmMangoQuery<Tl>) {
    const queryOpt = compileMangoToSqlite(mangoQuery);
    let indexNameInclude = "";

    if (mangoQuery?.useIndex) {
      const indexName01 = this.composeFullNameOfIndex({ indexName: mangoQuery.useIndex });
      indexNameInclude = `INDEXED BY ${indexName01}`;
    }

    const fields01 = this.prepareProjection({
      fields: mangoQuery.fields,
      itemsPath: coreColumnsStatic.tbl_additional_items_content,
    });

    const sql01 = [
      //
      `SELECT ${fields01}`,
      `FROM ${this.tableName} ${indexNameInclude}`,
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

    LoggingService.logAsString({ "@queryReady": true, sql: sql01.join(" "), params });

    const rows = await this.prepare_all({
      sql,
      params,
    });

    LoggingService.logAsString({ rows });
    const results = rows.map((k) => this.streadDataOutput<Tl>(k));
    LoggingService.logAsString({ results });
    return results;
  }

  async createDocument(dataInput: T) {
    const { params, sql } = await this.createPreparedInsert(dataInput);

    const result = await this.prepare_run({
      sql,
      params,
    });

    LoggingService.logAsString({ result_create: result });

    const data01 = await this.getByIdStrict({ dataId: dataInput.id });
    return data01;
  }

  private async createPreparedInsert(dataInput: T) {
    const {
      //
      id,
      featureEntity,
      dangerouslyExpireAt,
      dangerouslyExpireAtTTL,
      ...item
    } = dataInput;

    const coreFields = [
      //
      `${coreColumnsStatic.id}`,
      `${coreColumnsStatic.featureEntity}`,
      `${coreColumnsStatic.dangerouslyExpireAt}`,
      `${coreColumnsStatic.dangerouslyExpireAtTTL}`,
      `${coreColumnsStatic.tbl_additional_items_content}`,
    ];

    const sql = [
      //
      `INSERT INTO ${this.tableName} (${coreFields.join(", ")})`,
      `VALUES (?, ?, ?, ?, json(?))`,
    ].join(" \n");

    const params = [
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
          const { params, sql } = await this.createPreparedInsert(itemData.data);
          await this.prepare_run({ params, sql });
        } else if (itemData.kind === "update") {
          const { params, sql } = await this.updatePrepared({
            dataId: itemData.dataId,
            updateData: itemData.data,
          });
          await this.prepare_run({ params, sql });
        } else if (itemData.kind === "delete") {
          const { params, sql } = await this.deleteById_Prepare({
            dataId: itemData.dataId,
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

  private async deleteById_Prepare({ dataId }: { dataId: string }) {
    const sql = `DELETE FROM "${this.tableName}" WHERE id = ?`;
    return { sql, params: [dataId] };
  }

  async deleteById({ dataId }: { dataId: string }) {
    const data01 = await this.getByIdStrict({ dataId });
    const { params, sql } = await this.deleteById_Prepare({ dataId: data01.id });
    const result = await this.prepare_run({
      sql,
      params,
    });
    if (result.changes > 0) return data01;
    throw new MocodyGenericError("Could not delete");
  }
}
