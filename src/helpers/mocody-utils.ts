import type { AttributeValue } from "@aws-sdk/client-dynamodb";
import { marshall, unmarshall } from "@aws-sdk/util-dynamodb";
import type { IMocodyFieldAliases, IMocodyFieldCondition } from "../type";
import { MocodyErrorUtilsService } from "./errors";
import { UtilService } from "./util-service";

const DYNAMO_TYPE_KEYS = new Set(["S", "N", "B", "BOOL", "NULL", "M", "L", "SS", "NS", "BS"]);

class MocodyUtilBase {
  marshallFromJson(jsonData: Record<string, any>): Record<string, AttributeValue> {
    const marshalled = marshall(jsonData, {
      convertClassInstanceToMap: true,
      convertEmptyValues: true,
      removeUndefinedValues: true,
    });
    return marshalled;
  }

  marshallFromJsonIfValid(jsonData: Record<string, any> | undefined | null) {
    if (!(jsonData && typeof jsonData === "object" && Object.keys(jsonData).length)) return undefined;
    return this.marshallFromJson(jsonData);
  }

  unmarshallToJson(dynamoData: Record<string, any>) {
    return unmarshall(dynamoData);
  }

  ensureMarshalled(data: Record<string, any> | undefined | null): Record<string, AttributeValue> | undefined {
    if (!data || typeof data !== "object" || Array.isArray(data)) {
      return undefined;
    }

    if (Object.keys(data).length === 0) {
      return undefined;
    }

    if (this.isMarshalled(data)) {
      return data;
    }

    return this.marshallFromJson(data);
  }

  isMarshalled(data: Record<string, any> | undefined | null): data is Record<string, AttributeValue> {
    if (typeof data !== "object" || data === null || Array.isArray(data)) {
      return false;
    }

    const values = Object.values(data);
    if (values.length === 0) return false;

    return values.every((val) => this.isAttributeValue(val));
  }

  private isAttributeValue(value: unknown): value is AttributeValue {
    if (typeof value !== "object" || value === null || Array.isArray(value)) {
      return false;
    }

    const keys = Object.keys(value);
    if (keys.length !== 1) return false;

    const [typeKey] = keys;
    if (!DYNAMO_TYPE_KEYS.has(typeKey)) return false;

    const inner = (value as Record<string, unknown>)[typeKey];

    switch (typeKey) {
      case "S":
      case "N":
        return typeof inner === "string";
      case "BOOL":
      case "NULL":
        return typeof inner === "boolean";
      case "B":
        return inner instanceof Uint8Array;
      case "SS":
      case "NS":
        return Array.isArray(inner) && inner.every((item) => typeof item === "string");
      case "BS":
        return Array.isArray(inner) && inner.every((item) => item instanceof Uint8Array);
      case "L":
        return Array.isArray(inner) && inner.every((item) => MocodyUtil.isAttributeValue(item));
      case "M":
        return typeof inner === "object" && inner !== null && !Array.isArray(inner) && MocodyUtil.isMarshalled(inner);
      default:
        return false;
    }
  }

  getProjectionFields<T = any>({
    excludeFields,
    fields,
    entityFields,
  }: {
    excludeFields?: (keyof T)[] | undefined | null;
    fields?: (keyof T)[] | undefined | null;
    entityFields: (keyof T)[] | string[];
  }) {
    type TProj = keyof T;

    if (!fields?.length && !excludeFields?.length) {
      return undefined;
    }

    const fields01 = fields?.length ? Array.from(new Set([...fields])) : ([] as TProj[]);
    const excludeFields01 = excludeFields?.length ? Array.from(new Set([...excludeFields])) : ([] as TProj[]);

    if (!excludeFields01.length) {
      if (fields01.length) {
        return fields01;
      }
      return undefined;
    }

    let baseFields: TProj[] = [];

    if (fields01.length) {
      baseFields = [...fields01];
    } else {
      baseFields = [...(entityFields as any[])];
    }
    const fieldSet01 = new Set<TProj>();

    baseFields.forEach((field) => {
      if (!excludeFields01.includes(field)) {
        fieldSet01.add(field);
      }
    });

    if (fieldSet01.size > 0) {
      return [...fieldSet01];
    }
    return undefined;
  }

  alignFormatFieldAlias<T>({
    data,
    fieldAliases,
    featureEntity,
  }: {
    data: Partial<T>;
    fieldAliases: IMocodyFieldAliases<T> | undefined | null;
    featureEntity: string;
  }) {
    if (fieldAliases?.length && data && typeof data === "object" && Object.keys(data).length && featureEntity) {
      const data01 = UtilService.convertObjectPlainObject(data);
      fieldAliases.forEach(({ source, dest }) => {
        if (data01[source] !== data01[dest]) {
          data01[dest] = data01[source];
        }
      });
      return data01 as any;
    }
    return data as any;
  }

  validateFieldAlias<T>({
    data,
    fieldAliases,
    featureEntity,
  }: {
    data: Partial<T>;
    fieldAliases: IMocodyFieldAliases<T> | undefined | null;
    featureEntity: string;
  }) {
    if (fieldAliases?.length && typeof data === "object" && Object.keys(data).length && featureEntity) {
      const data01 = UtilService.convertObjectPlainObject(data);
      fieldAliases.forEach(({ source, dest }) => {
        if (data01[source] !== data01[dest]) {
          throw MocodyErrorUtilsService.mocody_helper_createFriendlyError(
            `Aliases mismatched for: '${featureEntity}'; fields: ${String(source)}, ${String(dest)}`,
          );
        }
      });
    }
  }

  mocody_withConditionPassed<T>({
    item,
    withCondition,
  }: {
    item: any;
    withCondition?: IMocodyFieldCondition<T> | undefined | null;
  }) {
    if (item && typeof item === "object" && Object.keys(item).length && withCondition?.length && Array.isArray(withCondition)) {
      const isPassed = withCondition.every(({ field, equals }) => {
        if (item[field] === undefined) return false;
        if (item[field] === null) return false;
        if (item[field] === "") return false;
        return item[field] === equals;
      });
      return isPassed;
    }
    return true;
  }

  mocody_checkValidateMustBeAnObjectDataType(data: unknown) {
    if (!(data && typeof data === "object")) {
      throw MocodyErrorUtilsService.mocody_helper_createFriendlyError(`Data MUST be valid object`);
    }
  }
}

export const MocodyUtil = new MocodyUtilBase();
