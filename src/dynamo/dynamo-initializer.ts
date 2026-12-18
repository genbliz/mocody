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

  async dynamo_pushReplicate_Create<Tk extends T>(inputData: Tk, tableFullName: string) {
    const marshalled = MocodyUtil.marshallFromJson(inputData);
    const params: PutItemCommandInput = {
      TableName: tableFullName,
      Item: marshalled,
      // ConditionExpression: filterExpression,
      // ExpressionAttributeNames: expressionAttributeNames,
      // ExpressionAttributeValues: expressionAttributeValues,
    };
    await this.dynamo_putItem(params);
  }
}
