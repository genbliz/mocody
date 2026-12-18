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
import { MocodyUtil } from "../helpers/mocody-utils";
import type { IMocodyQueryDefinition } from "../type";
import { DynamoCoreColumnStatic } from "./dynamo-constants";
import { DynamoFilterQueryOperation } from "./dynamo-filter-query-operation";
const concurrency = throat(1);

export class MocodyInitializerDynamo<T extends IMocodyCoreEntityModel> {
  private client: DynamoDBClient | null | undefined;
  private readonly _config: DynamoDBClientConfig;

  constructor(inits: DynamoDBClientConfig) {
    this._config = inits;
  }

  async getInstance() {
    return await concurrency(() => this.getInstanceBase());
  }

  private async getInstanceBase() {
    if (!this.client) {
      this.client = new DynamoDBClient(this._config);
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

  async dynamo_pushReplicate_Create<Tk extends T>({ inputData, tableFullName }: { inputData: Tk; tableFullName: string }) {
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
  }

  async dynamo_pushReplicate_Update<Tk extends T>({ inputData, tableFullName }: { inputData: Tk; tableFullName: string }) {
    const query01: IMocodyQueryDefinition<IMocodyCoreEntityModel> = {
      [DynamoCoreColumnStatic.id]: { $exists: true },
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

    const params: PutItemCommandInput = {
      TableName: tableFullName,
      Item: MocodyUtil.marshallFromJson(inputData),
      ConditionExpression: filterExpression,
      ExpressionAttributeNames: expressionAttributeNames,
      ExpressionAttributeValues: expressionAttributeValues,
    };
    await this.dynamo_putItem(params);
  }

  async dynamo_findOne<Tk extends T>({
    dataId,
    tableFullName,
    featureEntityValue,
  }: {
    dataId: string;
    tableFullName: string;
    featureEntityValue: string;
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
    return item;
  }
}
