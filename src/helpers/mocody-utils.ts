import { marshall, unmarshall } from "@aws-sdk/util-dynamodb";
import type { IMocodyFieldAliases, IMocodyFieldCondition } from "../type";
import { MocodyErrorUtilsService } from "./errors";
import { UtilService } from "./util-service";

class MocodyUtilBase {
  marshallFromJson(jsonData: Record<string, any>) {
    const marshalled = marshall(jsonData, {
      convertClassInstanceToMap: true,
      convertEmptyValues: true,
      removeUndefinedValues: true,
    });
    return marshalled;
  }

  unmarshallToJson(dynamoData: Record<string, any>) {
    return unmarshall(dynamoData);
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
