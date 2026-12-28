import type {
  BatchGetItemCommandInput,
  BatchWriteItemCommandInput,
  DeleteItemCommandInput,
  DynamoDBClientConfig,
  ExecuteStatementCommandInput,
  GetItemCommandInput,
  PutItemCommandInput,
  TransactWriteItemsCommandInput,
} from "@aws-sdk/client-dynamodb";
import {
  BatchGetItemCommand,
  BatchWriteItemCommand,
  DeleteItemCommand,
  DynamoDBClient,
  GetItemCommand,
  PutItemCommand,
  TransactWriteItemsCommand,
} from "@aws-sdk/client-dynamodb";

import { DynamoDBDocumentClient, ExecuteStatementCommand } from "@aws-sdk/lib-dynamodb";

import throat from "throat";
import type { IMocodyCoreEntityModel } from "../core/base-schema";
import { MocodyErrorUtilsService } from "../helpers/errors";
import { LoggingService } from "../helpers/logging-service";
import { MocodyUtil } from "../helpers/mocody-utils";
import type { IMocodyFieldCondition, IMocodyQueryDefinition } from "../type";
import { DynamoCoreColumnStatic } from "./dynamo-constants";
import { DynamoFilterQueryOperation } from "./dynamo-filter-query-operation";
import { DynamoSyncOperationEnum } from "./dynamo-types";
const concurrency = throat(1);

type ICallBackParams<T> = { data: T; operation: string };

type IOptions<T = any> = {
  isEnabled: boolean;
  dynamoClientConfig: DynamoDBClientConfig;
  dbTablesConfig: {
    tableName: string;
    canRunActionCallbackHook: boolean;
  }[];
  actionCallbackHooks?: {
    isEnabled: boolean;
    // recordCreated?: (data: any) => Promise<void>;
    // recordUpdated?: (data: any) => Promise<void>;
    // recordDeleted?: (data: any) => Promise<void>;
    // recordFind?: (data: any[]) => Promise<void>;
    // recordFindOne?: (data: any) => Promise<void>;
    recordCreated?: (params: ICallBackParams<T>) => Promise<void>;
    recordUpdated?: (params: ICallBackParams<T>) => Promise<void>;
    recordDeleted?: (params: ICallBackParams<T>) => Promise<void>;
    recordFind?: ({ data }: { data: T[] }) => Promise<void>;
    recordFindOne?: ({ data }: { data: T }) => Promise<void>;
  };
  indexes?: { indexName: string; fields: string[] }[];
};

export class MocodyInitializerDynamo<T extends IMocodyCoreEntityModel> {
  private client: DynamoDBClient | null | undefined;
  private readonly baseConfig: IOptions<T>;

  constructor(baseConfig: IOptions<T>) {
    this.baseConfig = baseConfig;
  }

  async getInstance() {
    return await concurrency(() => this.getInstanceBase());
  }

  private async getInstanceBase() {
    if (!this.baseConfig?.isEnabled) {
      this.client = null;
      throw MocodyErrorUtilsService.mocody_helper_createFriendlyError(`Dynamo Client not enabled`);
    }
    if (!this.client) {
      this.client = new DynamoDBClient(this.baseConfig.dynamoClientConfig);
    }
    return await Promise.resolve(this.client);
  }

  async dynamo_executeStatement(param: ExecuteStatementCommandInput) {
    const client = await this.getInstance();
    const docClient = DynamoDBDocumentClient.from(client);
    const command = new ExecuteStatementCommand(param);
    const response = await docClient.send(command);
    return response;
  }

  private async dynamo_putItem(params: PutItemCommandInput) {
    const client = await this.getInstance();
    return await client.send(new PutItemCommand(params));
  }

  async dynamo_getItem_raw(params: GetItemCommandInput) {
    const client = await this.getInstance();
    return await client.send(new GetItemCommand(params));
  }

  async dynamo_transactWriteItems(params: TransactWriteItemsCommandInput) {
    const client = await this.getInstance();
    return await client.send(new TransactWriteItemsCommand(params));
  }

  async dynamo_batchWriteItem(params: BatchWriteItemCommandInput) {
    const client = await this.getInstance();
    return await client.send(new BatchWriteItemCommand(params));
  }

  async dynamo_batchGetItem(params: BatchGetItemCommandInput) {
    const client = await this.getInstance();
    return await client.send(new BatchGetItemCommand(params));
  }

  private async dynamo_deleteItem(params: DeleteItemCommandInput) {
    const client = await this.getInstance();
    return await client.send(new DeleteItemCommand(params));
  }

  private async dynamo_CreateBase<Tk extends T>({ inputData, tableFullName }: { inputData: Tk; tableFullName: string }) {
    try {
      const query01: IMocodyQueryDefinition<IMocodyCoreEntityModel> = {
        [DynamoCoreColumnStatic.id]: { $exists: false },
      };

      const {
        //
        expressionAttributeNames,
        expressionAttributeValues,
        filterExpression,
      } = DynamoFilterQueryOperation.processQueryFilter({
        queryDefs: query01,
        projectionFields: undefined,
      });

      LoggingService.log({
        "@dynamo_CreateBase": true,
        inputData,
      });

      LoggingService.log({
        "@dynamo_CreateBase": true,
        tableFullName,
        expressionAttributeNames,
        expressionAttributeValues,
        filterExpression,
      });

      const params: PutItemCommandInput = {
        TableName: tableFullName,
        Item: MocodyUtil.marshallFromJsonIfValid(inputData),
        ConditionExpression: filterExpression,
        ExpressionAttributeNames: expressionAttributeNames,
        ExpressionAttributeValues: MocodyUtil.ensureMarshalled(expressionAttributeValues),
      };

      LoggingService.log({
        "@dynamo_CreateBase": true,
        ExpressionAttributeValues__AFTER: params.ExpressionAttributeValues,
      });

      const createResult = await this.dynamo_putItem(params);

      LoggingService.logAsString({ dynamo_createResult: createResult });

      return inputData;
    } catch (error: any) {
      if (error?.name === "ConditionalCheckFailedException") {
        throw MocodyErrorUtilsService.mocody_helper_createFriendlyError(`Field, id already exists`);
      }
      throw error;
    }
  }

  async dynamo_Create(params: Parameters<typeof this.dynamo_CreateBase>[number]) {
    const data01 = await this.dynamo_CreateBase<T>(params);

    const canRunCallback = this.canRunCallbackHook(params.tableFullName);
    if (canRunCallback && this.baseConfig.actionCallbackHooks?.isEnabled) {
      if (typeof this.baseConfig.actionCallbackHooks?.recordCreated === "function") {
        try {
          await this.baseConfig.actionCallbackHooks.recordCreated({
            data: data01,
            operation: DynamoSyncOperationEnum.CREATE,
          });
        } catch (error) {
          LoggingService.error(error);
        }
      }
    }
    return data01;
  }

  async dynamo_pushReplicate_Create(params: Parameters<typeof this.dynamo_CreateBase>[number]) {
    const data01 = await this.dynamo_CreateBase<T>(params);
    return data01;
  }

  private async dynamo_UpdateBase<Tk extends T>({
    inputData,
    tableFullName,
    withEqualityCondition,
  }: {
    inputData: Tk;
    tableFullName: string;
    withEqualityCondition?: IMocodyFieldCondition<Tk> | undefined | null;
  }) {
    try {
      const query01: IMocodyQueryDefinition<IMocodyCoreEntityModel> = {
        [DynamoCoreColumnStatic.id]: { $exists: true },
      };

      const queryMore: any = { ...query01 };

      if (withEqualityCondition?.length) {
        for (const query of withEqualityCondition) {
          queryMore[query.field] = { $eq: query.equals };
        }
      }

      const {
        //
        expressionAttributeNames,
        expressionAttributeValues,
        filterExpression,
      } = DynamoFilterQueryOperation.processQueryFilter({
        queryDefs: queryMore,
        projectionFields: undefined,
      });

      LoggingService.log({
        "@dynamo_UpdateBase": true,
        inputData,
      });

      LoggingService.log({
        "@dynamo_UpdateBase": true,
        expressionAttributeNames,
        expressionAttributeValues,
        filterExpression,
      });

      const expVals = MocodyUtil.ensureMarshalled(expressionAttributeValues);

      const params: PutItemCommandInput = {
        TableName: tableFullName,
        Item: MocodyUtil.marshallFromJsonIfValid(inputData),
        ConditionExpression: filterExpression,
        ExpressionAttributeNames: expressionAttributeNames,
        ExpressionAttributeValues: expVals,
      };

      LoggingService.log({
        "@dynamo_UpdateBase": true,
        ExpressionAttributeValues__AFTER: params.ExpressionAttributeValues,
      });

      const updateResult = await this.dynamo_putItem(params);

      LoggingService.logAsString({ dynamo_updateResult: updateResult });

      return inputData;
    } catch (error: any) {
      if (error?.name === "ConditionalCheckFailedException") {
        throw MocodyErrorUtilsService.mocody_helper_createFriendlyError("A record with referenced identifier does not exists");
      }
      throw error;
    }
  }

  async dynamo_Update(params: Parameters<typeof this.dynamo_UpdateBase>[number]) {
    const data = await this.dynamo_UpdateBase<T>(params);

    const canRunCallback = this.canRunCallbackHook(params.tableFullName);
    if (canRunCallback && this.baseConfig.actionCallbackHooks?.isEnabled) {
      if (typeof this.baseConfig.actionCallbackHooks?.recordUpdated === "function") {
        try {
          await this.baseConfig.actionCallbackHooks.recordUpdated({
            data,
            operation: DynamoSyncOperationEnum.UPDATE,
          });
        } catch (error) {
          LoggingService.error(error);
        }
      }
    }
    return data;
  }

  async dynamo_pushReplicate_Update(params: Parameters<typeof this.dynamo_UpdateBase>[number]) {
    const data01 = await this.dynamo_UpdateBase<T>(params);
    return data01;
  }

  private canRunCallbackHook(tableName: string) {
    if (!this.baseConfig?.dbTablesConfig?.length) return false;
    return this.baseConfig.dbTablesConfig.some((f) => {
      return f.tableName === tableName && f.canRunActionCallbackHook === true;
    });
  }

  async dynamo_findOne<Tk extends T>({
    dataId,
    tableFullName,
    featureEntityValue,
    withEqualityCondition,
  }: {
    dataId: string;
    tableFullName: string;
    featureEntityValue: string;
    withEqualityCondition?: IMocodyFieldCondition<Tk> | undefined | null;
  }): Promise<Tk | null> {
    const params: GetItemCommandInput = {
      TableName: tableFullName,
      Key: {
        [DynamoCoreColumnStatic.id]: { S: dataId },
        [DynamoCoreColumnStatic.featureEntity]: { S: featureEntityValue },
      },
    };

    const result = await this.dynamo_getItem_raw(params);

    if (!result?.Item) return null;

    const item: any = MocodyUtil.unmarshallToJson(result.Item);

    if (withEqualityCondition?.length) {
      const isPassed = MocodyUtil.mocody_withConditionPassed({
        withCondition: withEqualityCondition,
        item: item,
      });
      if (!isPassed) return null;
    }

    const canRunCallback = this.canRunCallbackHook(tableFullName);
    if (canRunCallback && this.baseConfig.actionCallbackHooks?.isEnabled) {
      if (typeof this.baseConfig.actionCallbackHooks?.recordFindOne === "function") {
        try {
          await this.baseConfig.actionCallbackHooks.recordFindOne(item);
        } catch (error) {
          LoggingService.error(error);
        }
      }
    }
    return item;
  }

  private async dynamo_deleteByIdBase<T>({
    dataId,
    withCondition,
    tableFullName,
    featureEntityValue,
  }: {
    dataId: string;
    tableFullName: string;
    featureEntityValue: string;
    withCondition?: IMocodyFieldCondition<any>;
  }): Promise<T> {
    const dataExist = await this.dynamo_findOne({
      dataId,
      withEqualityCondition: withCondition,
      featureEntityValue,
      tableFullName,
    });

    if (!(dataExist && dataExist[DynamoCoreColumnStatic.id])) {
      throw MocodyErrorUtilsService.mocody_helper_createFriendlyError("Record does NOT exists");
    }

    const params: DeleteItemCommandInput = {
      TableName: tableFullName,
      Key: {
        [DynamoCoreColumnStatic.id]: { S: dataId },
        [DynamoCoreColumnStatic.featureEntity]: { S: featureEntityValue },
      },
    };

    try {
      await this.dynamo_deleteItem(params);
    } catch (err: any) {
      if (err && err.code === "ResourceNotFoundException") {
        throw MocodyErrorUtilsService.mocody_helper_createFriendlyError("Table not found");
      } else if (err && err.code === "ResourceInUseException") {
        throw MocodyErrorUtilsService.mocody_helper_createFriendlyError("Table in use");
      } else {
        LoggingService.error(err);
        throw err;
      }
    }
    return dataExist;
  }

  async dynamo_deleteById(params: Parameters<typeof this.dynamo_deleteByIdBase>[number]) {
    const data = await this.dynamo_deleteByIdBase<T>(params);

    const canRunCallback = this.canRunCallbackHook(params.tableFullName);
    if (canRunCallback && this.baseConfig.actionCallbackHooks?.isEnabled) {
      if (typeof this.baseConfig.actionCallbackHooks?.recordDeleted === "function") {
        try {
          await this.baseConfig.actionCallbackHooks.recordDeleted({
            data,
            operation: DynamoSyncOperationEnum.DELETE,
          });
        } catch (error) {
          LoggingService.error(error);
        }
      }
    }
    return data;
  }

  async dynamo_pushReplicate_Delete(params: Parameters<typeof this.dynamo_deleteByIdBase>[number]) {
    const data01 = await this.dynamo_deleteByIdBase<T>(params);
    return data01;
  }
}
