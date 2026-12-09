import { DatabaseSync } from "node:sqlite";
import { LoggingService } from "../helpers/logging-service";

//   id: string;
// featureEntity: string;
// dangerouslyExpireAt?: string;
// /**
//  * @internal
//  *  Do not set the value */
// dangerouslyExpireAtTTL?: string | number | Date;

/*
const stmt = db.prepare(`
  SELECT id, body
  FROM documents
  WHERE json_extract(body, '$.createdAt') >= ?
    AND json_extract(body, '$.createdAt') < ?
    AND json_extract(body, '$.age') < ?
`);
const rows = stmt.all('2026-10-01', '2026-10-31', 28);
*/

type IOptions = {
  dbPath: string;
  // tableName?: "documents" | "documents_deleted";
};

type IDbParams = number | string | null;

export class SqliteOrm {
  readonly dbInstance: DatabaseSync;
  readonly tableName: "documents" | "documents_deleted";
  private readonly queriableCoreFields = ["id", "featureEntity", "dangerouslyExpireAt", "dangerouslyExpireAtTTL"];
  private readonly coreFields = [...this.queriableCoreFields, "item"];

  constructor(opt: IOptions) {
    this.dbInstance = new DatabaseSync(opt.dbPath);
    const sql = [
      //
      `id TEXT PRIMARY KEY`,
      `featureEntity TEXT NOT NULL`,
      `dangerouslyExpireAt TEXT`,
      `dangerouslyExpireAtTTL TEXT`,
      `item TEXT NOT NULL CHECK (json_valid(item))`,
    ].join(",\n");
    this.tableName = "documents";
    this.dbInstance.exec(`CREATE TABLE IF NOT EXISTS ${this.tableName} (${sql})`);
  }

  async base_exec(sql: string) {
    const result = this.dbInstance.exec(sql);
    return await Promise.resolve(result);
  }

  async prepare_get({ sql, params }: { sql: string; params: IDbParams[] }) {
    const result = this.dbInstance.prepare(sql).get(...params);
    return await Promise.resolve(result);
  }

  async prepare_all({ sql, params }: { sql: string; params: IDbParams[] }) {
    const result = this.dbInstance.prepare(sql).all(...params);
    return await Promise.resolve(result);
  }

  async prepare_run({ sql, params }: { sql: string; params: IDbParams[] }) {
    const result = this.dbInstance.prepare(sql).run(...params);
    return await Promise.resolve(result);
  }

  toPlainObject(obj: Record<string, any>) {
    return JSON.parse(JSON.stringify(obj));
  }

  async getById(id: string, fields?: string[]) {
    const fields01 = this.prepareProjection({ fields, itemsPath: "item" });
    const sql = [
      //
      `SELECT ${fields01}`,
      `FROM ${this.tableName}`,
      `WHERE id = ?`,
    ].join(" ");

    const result = await this.prepare_get({ sql, params: [id] });

    if (!result) return null;

    const item01 = result.item;

    const values = item01 ? (Buffer.isBuffer(item01) ? item01.toString() : item01)?.toString() : null;

    return this.toPlainObject({
      id: result.id,
      featureEntity: result.featureEntity,
      dangerouslyExpireAt: result.dangerouslyExpireAt,
      dangerouslyExpireAtTTL: result.dangerouslyExpireAtTTL,
      item: values ? JSON.parse(values) : null,
    });
  }

  prepareProjection({ fields, itemsPath }: { fields?: string[]; itemsPath: string }) {
    const projs: string[] = [];
    fields?.forEach((fieldName) => {
      if (this.queriableCoreFields.includes(fieldName)) {
        projs.push(fieldName);
      } else {
        projs.push(`json_extract(${itemsPath}, '$.${fieldName}') AS ${fieldName}`);
      }
    });
    if (projs?.length) {
      return projs.join(", ");
    }
    return this.coreFields.join(", ");
  }

  async query(id: string, fields: string[]) {
    const fields01 = this.prepareProjection({ fields, itemsPath: "item" });
    const sql = [
      //
      `SELECT ${fields01}`,
      `FROM ${this.tableName}`,
      `WHERE json_extract(item, '$.createdAt') >= ?`,
    ].join(" ");

    const result = await this.prepare_get({ sql, params: [id] });

    if (!result) return null;

    const item01 = result.item;

    const values = item01 ? (Buffer.isBuffer(item01) ? item01.toString() : item01)?.toString() : null;

    return this.toPlainObject({
      id: result.id,
      featureEntity: result.featureEntity,
      dangerouslyExpireAt: result.dangerouslyExpireAt,
      dangerouslyExpireAtTTL: result.dangerouslyExpireAtTTL,
      item: values ? JSON.parse(values) : null,
    });
  }

  async syncNow(data: any) {
    await Promise.resolve();
  }

  async createDocument({
    id,
    featureEntity,
    dangerouslyExpireAt,
    dangerouslyExpireAtTTL,
    item,
  }: {
    id: string;
    featureEntity: string;
    dangerouslyExpireAt?: string;
    dangerouslyExpireAtTTL?: string;
    item: Record<string, any>;
  }) {
    const sql = [
      `INSERT INTO ${this.tableName} (id, featureEntity, dangerouslyExpireAt, dangerouslyExpireAtTTL, item)`,
      `VALUES (?, ?, ?, ?, json(?))`,
    ].join("\n");

    const result = await this.prepare_run({
      sql,
      params: [id, featureEntity, dangerouslyExpireAt || null, dangerouslyExpireAtTTL || null, JSON.stringify(item)],
    });
    LoggingService.logAsString({ result_create: result });

    const data01 = await this.getById(id);
    await this.syncNow(data01);
    return data01;
  }

  async deleteById(id: string) {
    const sql = `DELETE FROM ${this.tableName} WHERE id = ?`;
    const result = await this.prepare_run({ sql, params: [id] });
    return result.changes > 0;
  }
}

const db = new SqliteOrm({ dbPath: `my-dbone.sqlite` });
const dataId = Date.now().toString();

await db.createDocument({
  id: dataId,
  featureEntity: "people",
  item: { email: `chris_${dataId}@example.com`, active: true },
});

const result01 = await db.getById(dataId);

console.log(result01);
