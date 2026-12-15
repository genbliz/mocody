import { MocodyGenericError } from "../helpers/errors";
import { LoggingService } from "../helpers/logging-service";
import type { ISqliteOrmFieldSort, ISqliteOrmMangoQuery, ISqliteOrmMangoScalar, ISqliteOrmSqlParam } from "./sqliteorm-types";

export const coreColumnsStatic = {
  _compositeId: "_compositeId",
  id: "id",
  featureEntity: "featureEntity",
  dangerouslyExpireAt: "dangerouslyExpireAt",
  dangerouslyExpireAtTTL: "dangerouslyExpireAtTTL",
  tbl_additional_items_content: "tbl_additional_items_content",
} as const;

export function compileMangoToSqlite(mangoQuery: ISqliteOrmMangoQuery) {
  const params: ISqliteOrmSqlParam[] = [];
  const additionalItemsFieldName = coreColumnsStatic.tbl_additional_items_content;
  const columns: Record<string, string> = { ...coreColumnsStatic };

  const quoteIdentifier = (value: string): string => `"${value.replace(/"/g, '""')}"`;

  const isRecord = (value: unknown): value is Record<string, unknown> => {
    return value !== null && typeof value === "object" && !Array.isArray(value);
  };

  function isSqlColumn(field: string): boolean {
    return field !== additionalItemsFieldName && Object.prototype.hasOwnProperty.call(columns, field);
  }

  function toScalar(value: unknown): ISqliteOrmMangoScalar {
    if (value === null || typeof value === "string" || typeof value === "number" || typeof value === "boolean") {
      return value;
    }

    throw new MocodyGenericError("Only scalar Mango values are supported");
  }

  function jsonPath(field: string): string {
    if (field === additionalItemsFieldName) return "$";

    const path = field.startsWith(`${additionalItemsFieldName}.`) ? field.slice(`${additionalItemsFieldName}.`.length) : field;

    const parts = path.split(".");
    if (!path || parts.some((part) => !/^[A-Za-z_][A-Za-z0-9_]*$/.test(part))) {
      throw new MocodyGenericError(`Unsupported Mango field path: ${field}`);
    }

    return `$.${path}`;
  }

  function expression(field: string): string {
    if (field === "_id") {
      throw new MocodyGenericError('Use "id"; "_id" is not supported');
    }
    const column = columns[field];
    if (column) return quoteIdentifier(column);
    return `json_extract("${additionalItemsFieldName}", '${jsonPath(field)}')`;
  }

  function jsonTypeExpression(field: string): string {
    return `json_type("${additionalItemsFieldName}", '${jsonPath(field)}')`;
  }

  function addParam(value: ISqliteOrmMangoScalar): string {
    // node:sqlite binds booleans as SQLite integers.
    params.push(typeof value === "boolean" ? Number(value) : value);
    return "?";
  }

  function compileMembership(field: string, rawValues: unknown, negate: boolean): string {
    if (!Array.isArray(rawValues)) {
      throw new MocodyGenericError(`${negate ? "$nin" : "$in"} expects an array`);
    }

    const values = rawValues.map(toScalar);

    if (values.length === 0) return negate ? "1" : "0";

    const fieldExpression = expression(field);
    const hasNull = values.includes(null);
    const nonNullValues = values.filter((value): value is Exclude<ISqliteOrmMangoScalar, null> => value !== null);

    const nonNullCondition = nonNullValues.length
      ? `${fieldExpression} ${negate ? "NOT IN" : "IN"} (${nonNullValues.map(addParam).join(", ")})`
      : negate
        ? "1"
        : "0";

    if (isSqlColumn(field)) {
      if (!negate) {
        const conditions: string[] = [];
        if (nonNullValues.length) conditions.push(nonNullCondition);
        if (hasNull) conditions.push(`${fieldExpression} IS NULL`);
        return `(${conditions.join(" OR ") || "0"})`;
      }

      return hasNull
        ? `(${fieldExpression} IS NOT NULL AND ${nonNullCondition})`
        : `(${fieldExpression} IS NULL OR ${nonNullCondition})`;
    }

    const typeExpression = jsonTypeExpression(field);

    if (!negate) {
      const conditions: string[] = [];
      if (nonNullValues.length) conditions.push(nonNullCondition);
      if (hasNull) conditions.push(`${typeExpression} = 'null'`);
      return `(${conditions.join(" OR ") || "0"})`;
    }

    if (hasNull) {
      return `(
      ${typeExpression} IS NULL
      OR (${typeExpression} <> 'null'
      AND ${nonNullCondition})
      )`;
    }

    return `(
      ${typeExpression} IS NULL
      OR ${typeExpression} = 'null'
      OR ${nonNullCondition}
    )`;
  }

  function compileContains(field: string, rawValue: unknown, negate: boolean): string {
    const value = toScalar(rawValue);
    if (value === null) {
      throw new MocodyGenericError(`${negate ? "$notContains" : "$contains"} cannot use null`);
    }

    const fieldExpression = expression(field);

    // For SQL metadata columns, contains means a substring search.
    if (isSqlColumn(field)) {
      return `instr(
        CAST(${fieldExpression} AS TEXT),
        ${addParam(value)}
      ) ${negate ? "= 0" : "> 0"}`;
    }

    const path = jsonPath(field);
    const typeExpression = jsonTypeExpression(field);

    const arrayCondition = `${negate ? "NOT " : ""}EXISTS (
      SELECT 1
      FROM json_each("${additionalItemsFieldName}", '${path}') AS j
      WHERE j.value = ${addParam(value)}
    )`;

    const stringCondition = `instr(${fieldExpression}, ${addParam(value)}) ${negate ? "= 0" : "> 0"}`;

    return `(CASE
      WHEN ${typeExpression} = 'array' THEN ${arrayCondition}
      WHEN ${typeExpression} = 'text' THEN ${stringCondition}
      ELSE 0
    END)`;
  }

  function scopedJsonPath(field: string): string {
    const parts = field.split(".");
    if (!field || parts.some((part) => !/^[A-Za-z_][A-Za-z0-9_]*$/.test(part))) {
      throw new MocodyGenericError(`Unsupported nested field path: ${field}`);
    }
    return `$.${field}`;
  }

  function compileScopedSelector(selector: Record<string, unknown>, rootJson: string): string {
    const clauses = Object.entries(selector).map(([field, condition]) => {
      if (field === "$and" || field === "$or") {
        if (!Array.isArray(condition) || condition.length === 0 || !condition.every(isRecord)) {
          throw new MocodyGenericError(`${field} expects a non-empty array of selectors`);
        }

        const joiner = field === "$and" ? " AND " : " OR ";
        return `(${condition.map((nested) => compileScopedSelector(nested, rootJson)).join(joiner)})`;
      }

      if (Array.isArray(condition)) {
        throw new MocodyGenericError(`Array matching is not supported for "${field}"`);
      }

      const path = scopedJsonPath(field);
      const scopedExpression = `json_extract(${rootJson}, '${path}')`;
      const scopedType = `json_type(${rootJson}, '${path}')`;

      if (isRecord(condition)) {
        const entries = Object.entries(condition);
        if (entries.length === 0) {
          throw new MocodyGenericError(`Empty nested condition for "${field}"`);
        }

        return entries
          .map(([operator, rawValue]) => {
            if (operator === "$exists") {
              if (typeof rawValue !== "boolean") {
                throw new MocodyGenericError("$exists expects a boolean");
              }
              return `${scopedType} IS ${rawValue ? "NOT " : ""}NULL`;
            }

            const value = toScalar(rawValue);

            switch (operator) {
              case "$eq":
                return value === null ? `${scopedType} = 'null'` : `${scopedExpression} = ${addParam(value)}`;

              case "$ne":
                return value === null
                  ? `(${scopedType} IS NULL OR ${scopedType} <> 'null')`
                  : `(${scopedType} IS NULL OR ${scopedType} = 'null' OR ${scopedExpression} <> ${addParam(value)})`;

              case "$gt":
                return `${scopedExpression} > ${addParam(value)}`;

              case "$gte":
                return `${scopedExpression} >= ${addParam(value)}`;

              case "$lt":
                return `${scopedExpression} < ${addParam(value)}`;

              case "$lte":
                return `${scopedExpression} <= ${addParam(value)}`;

              default:
                throw new MocodyGenericError(`Unsupported nested selector operator: ${operator}`);
            }
          })
          .join(" AND ");
      }

      const value = toScalar(condition);

      return value === null ? `${scopedType} = 'null'` : `${scopedExpression} = ${addParam(value)}`;
    });

    return clauses.length ? clauses.join(" AND ") : "1";
  }

  function compileField(field: string, condition: unknown): string {
    const fieldExpression = expression(field);

    if (isRecord(condition)) {
      const entries = Object.entries(condition);
      if (entries.length === 0) {
        throw new MocodyGenericError(`Empty condition for field "${field}"`);
      }

      return entries
        .map(([operator, rawValue]) => {
          switch (operator) {
            case "$eq": {
              const value = toScalar(rawValue);

              if (value === null) {
                return isSqlColumn(field) ? `${fieldExpression} IS NULL` : `${jsonTypeExpression(field)} = 'null'`;
              }

              return `${fieldExpression} = ${addParam(value)}`;
            }

            case "$ne": {
              const value = toScalar(rawValue);

              if (isSqlColumn(field)) {
                return value === null
                  ? `${fieldExpression} IS NOT NULL`
                  : `(${fieldExpression} IS NULL OR ${fieldExpression} <> ${addParam(value)})`;
              }

              const typeExpression = jsonTypeExpression(field);

              return value === null
                ? `(${typeExpression} IS NULL OR ${typeExpression} <> 'null')`
                : `(${typeExpression} IS NULL OR ${typeExpression} = 'null' OR ${fieldExpression} <> ${addParam(value)})`;
            }

            case "$gt":
            case "$gte":
            case "$lt":
            case "$lte": {
              const sqlOperator: Record<string, string> = {
                $gt: ">",
                $gte: ">=",
                $lt: "<",
                $lte: "<=",
              };

              return `${fieldExpression} ${sqlOperator[operator]} ${addParam(toScalar(rawValue))}`;
            }

            case "$in":
              return compileMembership(field, rawValue, false);

            case "$nin":
              return compileMembership(field, rawValue, true);

            case "$exists": {
              if (typeof rawValue !== "boolean") {
                throw new MocodyGenericError("$exists expects a boolean");
              }

              if (isSqlColumn(field)) {
                return `${fieldExpression} IS ${rawValue ? "NOT " : ""}NULL`;
              }

              return `${jsonTypeExpression(field)} IS ${rawValue ? "NOT " : ""}NULL`;
            }

            case "$beginsWith": {
              if (typeof rawValue !== "string") {
                throw new MocodyGenericError("$beginsWith expects a string");
              }

              const textCheck = isSqlColumn(field)
                ? `typeof(${fieldExpression}) = 'text'`
                : `${jsonTypeExpression(field)} = 'text'`;

              return `(
              ${textCheck}
              AND substr(
                ${fieldExpression},
                1,
                length(${addParam(rawValue)})
              ) = ${addParam(rawValue)}
            )`;
            }

            case "$between": {
              if (!Array.isArray(rawValue) || rawValue.length !== 2) {
                throw new MocodyGenericError("$between expects [lowerBound, upperBound]");
              }

              const [lower, upper] = rawValue.map(toScalar);

              return `(
              ${fieldExpression} >= ${addParam(lower)}
              AND ${fieldExpression} <= ${addParam(upper)}
            )`;
            }

            case "$contains":
              return compileContains(field, rawValue, false);

            case "$notContains":
              return compileContains(field, rawValue, true);

            case "$nestedMatch": {
              if (!isRecord(rawValue)) {
                throw new MocodyGenericError("$nestedMatch expects an object selector");
              }
              if (isSqlColumn(field)) {
                throw new MocodyGenericError("$nestedMatch requires a JSON object field");
              }

              return `(
              ${jsonTypeExpression(field)} = 'object'
              AND (${compileScopedSelector(rawValue, fieldExpression)})
            )`;
            }

            case "$elemMatch": {
              if (!isRecord(rawValue)) {
                throw new MocodyGenericError("$elemMatch expects an object selector");
              }
              if (isSqlColumn(field)) {
                throw new MocodyGenericError("$elemMatch requires a JSON array field");
              }

              const path = jsonPath(field);

              return `(
              ${jsonTypeExpression(field)} = 'array'
              AND EXISTS (
                SELECT 1
                FROM json_each("${additionalItemsFieldName}", '${path}') AS elem
                WHERE ${compileScopedSelector(rawValue, "elem.value")}
              )
            )`;
            }

            default:
              throw new MocodyGenericError(`Unsupported Mango operator: ${operator}`);
          }
        })
        .join(" AND ");
    }

    if (Array.isArray(condition)) {
      throw new MocodyGenericError(`Array matching is not supported for "${field}"`);
    }

    const value = toScalar(condition);

    if (value === null) {
      return isSqlColumn(field) ? `${fieldExpression} IS NULL` : `${jsonTypeExpression(field)} = 'null'`;
    }

    return `${fieldExpression} = ${addParam(value)}`;
  }

  function compileSelector(selector: Record<string, unknown>): string {
    const clauses = Object.entries(selector).map(([field, condition]) => {
      if (field === "$and" || field === "$or") {
        if (!Array.isArray(condition) || condition.length === 0 || !condition.every(isRecord)) {
          throw new MocodyGenericError(`${field} expects a non-empty array of selectors`);
        }

        const joiner = field === "$and" ? " AND " : " OR ";
        return `(${condition.map((nested) => compileSelector(nested)).join(joiner)})`;
      }

      return `(${compileField(field, condition)})`;
    });

    return clauses.length ? clauses.join(" AND ") : "1";
  }

  function compileSort(sort: ISqliteOrmFieldSort[] | undefined): string {
    const terms: string[] = [];
    const sortedFields = new Set<string>();

    for (const item of sort ?? []) {
      let field: string;
      let direction: "ASC" | "DESC";

      if (typeof item === "string") {
        field = item;
        direction = "ASC";
      } else {
        const entries = Object.entries(item);

        if (entries.length !== 1) {
          throw new MocodyGenericError("Each sort object must contain exactly one field");
        }

        const [sortField, sortDirection] = entries[0];

        if (sortDirection !== "asc" && sortDirection !== "desc") {
          throw new MocodyGenericError(`Invalid sort direction for "${sortField}"`);
        }

        field = sortField;
        direction = sortDirection.toUpperCase() as "ASC" | "DESC";
      }

      terms.push(`${expression(field)} ${direction}`);
      sortedFields.add(field);
    }

    // Add a stable tie-breaker for pagination.
    if (!sortedFields.has(coreColumnsStatic.id)) {
      terms.push(`${expression(coreColumnsStatic.id)} ASC`);
    }

    return `ORDER BY ${terms.join(", ")}`;
  }

  function validatePageValue(name: string, value: number | undefined): number | undefined {
    if (!value) return undefined;

    if (!Number.isSafeInteger(value) || value < 0) {
      throw new MocodyGenericError(`${name} must be a non-negative safe integer`);
    }

    return value;
  }

  // const fields = mangoQuery.fields ?? columnsArrayStatic;

  // if (fields.length === 0) {
  //   throw new MocodyGenericError("fields must contain at least one field");
  // }

  // const projection = fields.map((field) => {
  //   const outputName = field.startsWith(`${additionalItemsFieldName}.`)
  //     ? field.slice(`${additionalItemsFieldName}.`.length)
  //     : field;

  //   return `${expression(field)} AS ${quoteIdentifier(outputName)}`;
  // });

  const where = compileSelector(mangoQuery.selector ?? {});
  const orderBy = compileSort(mangoQuery.sort);

  const limit = validatePageValue("limit", mangoQuery.limit);
  const skip = validatePageValue("skip", mangoQuery.skip);

  let paginationSql = "";

  if (limit !== undefined) {
    paginationSql = "LIMIT ?";
    params.push(limit);

    if (skip !== undefined) {
      paginationSql += " OFFSET ?";
      params.push(skip);
    }
  } else if (skip !== undefined) {
    paginationSql = "LIMIT -1 OFFSET ?";
    params.push(skip);
  }

  const queryData = {
    fields: mangoQuery.fields,
    orderBy,
    paginationSql,
    where,
    params,
  };

  LoggingService.log({ queryData });
  return queryData;
}
