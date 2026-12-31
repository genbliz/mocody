export const SqliteOrmCoreColumnStatic = {
  _compositeId: "_compositeId",
  id: "id",
  featureEntity: "featureEntity",
  dangerouslyExpireAt: "dangerouslyExpireAt",
  dangerouslyExpireAtTTL: "dangerouslyExpireAtTTL",
  tbl_additional_items_content: "tbl_additional_items_content",
} as const;

export const SqliteOrmAdditionalSyncColumnStatic = {
  tbl__sync_status: "tbl__sync_status",
  tbl__sync_original_id: "tbl__sync_original_id",
  tbl__sync_operation: "tbl__sync_operation",
  tbl__sync_created_at: "tbl__sync_created_at",
  tbl__sync_item_data: "tbl__sync_item_data",
  tbl__sync_done_at: "tbl__sync_done_at",
  tbl__sync_fail_count: "tbl__sync_fail_count",
  tbl__sync_source_table_name: "tbl__sync_source_table_name",
} as const;

export const SqliteOrmInternalIndex = {
  [SqliteOrmCoreColumnStatic.dangerouslyExpireAt]: {
    indexName: `${SqliteOrmCoreColumnStatic.dangerouslyExpireAt}_index`,
    fields: [SqliteOrmCoreColumnStatic.dangerouslyExpireAt],
  },
  [SqliteOrmAdditionalSyncColumnStatic.tbl__sync_operation]: {
    indexName: `${SqliteOrmAdditionalSyncColumnStatic.tbl__sync_operation}_index`,
    fields: [SqliteOrmAdditionalSyncColumnStatic.tbl__sync_operation],
  },
  [SqliteOrmAdditionalSyncColumnStatic.tbl__sync_status]: {
    indexName: `${SqliteOrmAdditionalSyncColumnStatic.tbl__sync_status}_index`,
    fields: [SqliteOrmAdditionalSyncColumnStatic.tbl__sync_status],
  },
  [SqliteOrmAdditionalSyncColumnStatic.tbl__sync_created_at]: {
    indexName: `${SqliteOrmAdditionalSyncColumnStatic.tbl__sync_created_at}_index`,
    fields: [SqliteOrmAdditionalSyncColumnStatic.tbl__sync_created_at],
  },
  [SqliteOrmAdditionalSyncColumnStatic.tbl__sync_fail_count]: {
    indexName: `${SqliteOrmAdditionalSyncColumnStatic.tbl__sync_fail_count}_index`,
    fields: [SqliteOrmAdditionalSyncColumnStatic.tbl__sync_fail_count],
  },
};
