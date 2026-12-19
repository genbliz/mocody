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
const concurrency = throat(1);

type IOptions<T = any> = {
  dynamoClientConfig: DynamoDBClientConfig;
  syncCallbackConfig?: {
    recordCreated?: (data: T) => Promise<void>;
    recordUpdated?: (data: T) => Promise<void>;
    recordDeleted?: (data: T) => Promise<void>;
    recordFind?: (data: T[]) => Promise<void>;
    recordFindOne?: (data: T) => Promise<void>;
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

  async dynamo_putItem(params: PutItemCommandInput) {
    const client = await this.getInstance();
    return await client.send(new PutItemCommand(params));
  }

  async dynamo_getItem(params: GetItemCommandInput) {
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

  async dynamo_deleteItem(params: DeleteItemCommandInput) {
    const client = await this.getInstance();
    return await client.send(new DeleteItemCommand(params));
  }

  private async dynamo_CreateBase<Tk extends T>({ inputData, tableFullName }: { inputData: Tk; tableFullName: string }) {
    const query01: IMocodyQueryDefinition<IMocodyCoreEntityModel> = {
      [DynamoCoreColumnStatic.id]: { $exists: false },
    };

    const {
      //
      expressionAttributeNames,
      expressionAttributeValues,
      filterExpression,
    } = DynamoFilterQueryOperation.processQueryFilter({ queryDefs: query01, projectionFields: undefined });

    const params: PutItemCommandInput = {
      TableName: tableFullName,
      Item: MocodyUtil.marshallFromJson(inputData),
      ConditionExpression: filterExpression,
      ExpressionAttributeNames: expressionAttributeNames,
      ExpressionAttributeValues: expressionAttributeValues,
    };

    await this.dynamo_putItem(params);
    return inputData;
  }

  async dynamo_Create<Tk extends T>({ inputData, tableFullName }: { inputData: Tk; tableFullName: string }) {
    const data01 = await this.dynamo_CreateBase({ inputData, tableFullName });

    if (typeof this.baseConfig.syncCallbackConfig?.recordCreated === "function") {
      try {
        await this.baseConfig.syncCallbackConfig.recordCreated(inputData);
      } catch (error) {
        LoggingService.error(error);
      }
    }
    return data01;
  }

  async dynamo_pushReplicate_Create<Tk extends T>({ inputData, tableFullName }: { inputData: Tk; tableFullName: string }) {
    const data01 = await this.dynamo_CreateBase({ inputData, tableFullName });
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

    const params: PutItemCommandInput = {
      TableName: tableFullName,
      Item: MocodyUtil.marshallFromJson(inputData),
      ConditionExpression: filterExpression,
      ExpressionAttributeNames: expressionAttributeNames,
      ExpressionAttributeValues: expressionAttributeValues,
    };

    await this.dynamo_putItem(params);
    return inputData;
  }

  async dynamo_Update<Tk extends T>({
    inputData,
    tableFullName,
    withEqualityCondition,
  }: {
    inputData: Tk;
    tableFullName: string;
    withEqualityCondition?: IMocodyFieldCondition<Tk> | undefined | null;
  }) {
    const data01 = await this.dynamo_UpdateBase({
      inputData,
      tableFullName,
      withEqualityCondition,
    });

    if (typeof this.baseConfig.syncCallbackConfig?.recordUpdated === "function") {
      try {
        await this.baseConfig.syncCallbackConfig.recordUpdated(inputData);
      } catch (error) {
        LoggingService.error(error);
      }
    }
    return data01;
  }

  async dynamo_pushReplicate_Update<Tk extends T>({
    inputData,
    tableFullName,
    withEqualityCondition,
  }: {
    inputData: Tk;
    tableFullName: string;
    withEqualityCondition?: IMocodyFieldCondition<Tk> | undefined | null;
  }) {
    const data01 = await this.dynamo_UpdateBase({
      inputData,
      tableFullName,
      withEqualityCondition,
    });
    return data01;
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

    const result = await this.dynamo_getItem(params);

    if (!result?.Item) return null;

    const item: any = MocodyUtil.unmarshallToJson(result.Item);

    if (withEqualityCondition?.length) {
      const isPassed = MocodyUtil.mocody_withConditionPassed({
        withCondition: withEqualityCondition,
        item: item,
      });
      if (!isPassed) return null;
    }

    if (typeof this.baseConfig.syncCallbackConfig?.recordFindOne === "function") {
      try {
        await this.baseConfig.syncCallbackConfig.recordFindOne(item);
      } catch (error) {
        LoggingService.error(error);
      }
    }
    return item;
  }

  async dynamo_deleteById<T>({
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
}
