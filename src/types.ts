export type AttributeValue =
  | { S: string }
  | { N: string }
  | { B: Uint8Array }
  | { SS: string[] }
  | { NS: string[] }
  | { BS: Uint8Array[] }
  | { M: Record<string, AttributeValue> }
  | { L: AttributeValue[] }
  | { NULL: true }
  | { BOOL: boolean };

export type Item = Record<string, AttributeValue>;
export type Key = Record<string, AttributeValue>;

export type AttributeType = 'S' | 'N' | 'B';

export interface KeyDefinition {
  name: string;
  type: AttributeType;
}

export type ProjectionType = 'ALL' | 'KEYS_ONLY' | 'INCLUDE';

export interface GSISchema {
  indexName: string;
  hashKey: KeyDefinition;
  sortKey?: KeyDefinition;
  projection: { type: ProjectionType; nonKeyAttributes?: string[] };
}

export interface LSISchema {
  indexName: string;
  sortKey: KeyDefinition;
  projection: { type: ProjectionType; nonKeyAttributes?: string[] };
}

export type BillingMode = 'PROVISIONED' | 'PAY_PER_REQUEST';

export interface ProvisionedThroughput {
  ReadCapacityUnits: number;
  WriteCapacityUnits: number;
}

/**
 * AWS DynamoDB table-class values. Standard-IA is a cheaper tier for
 * infrequently-accessed data. We accept the field, echo it back from
 * DescribeTable, and otherwise treat it as opaque — this local store has
 * no billing plane to actually differentiate the tiers.
 */
export type TableClass = 'STANDARD' | 'STANDARD_INFREQUENT_ACCESS';

/**
 * AWS DynamoDB server-side-encryption settings. We accept and echo the
 * shape; the store is in-memory (hot tier) + LSM-cold (filesystem) so the
 * KMS key is not actually used. The acceptance keeps SDK consumers from
 * choking on input validation.
 */
export interface SSESpecification {
  enabled?: boolean;
  sseType?: 'AES256' | 'KMS';
  kmsMasterKeyId?: string;
}

export interface SSEDescription {
  status: 'ENABLING' | 'ENABLED' | 'DISABLING' | 'DISABLED';
  sseType?: 'AES256' | 'KMS';
  kmsMasterKeyArn?: string;
  inaccessibleEncryptionDateTime?: number;
}

export interface TableSchema {
  tableName: string;
  tableId?: string;
  hashKey: KeyDefinition;
  sortKey?: KeyDefinition;
  gsis?: GSISchema[];
  lsis?: LSISchema[];
  streamEnabled?: boolean;
  streamViewType?: 'NEW_IMAGE' | 'OLD_IMAGE' | 'KEYS_ONLY' | 'NEW_AND_OLD_IMAGES';
  ttlAttribute?: string;
  billingMode?: BillingMode;
  provisionedThroughput?: ProvisionedThroughput;
  createdAt?: number;
  /**
   * When true, DeleteTable is rejected with ResourceInUseException — the
   * AWS-canonical signal that an operator-enforced safeguard is preventing
   * the table from being dropped. Default false.
   */
  deletionProtectionEnabled?: boolean;
  /**
   * Storage tier hint. Surfaced in DescribeTable for SDK round-trip; this
   * store treats both tiers identically.
   */
  tableClass?: TableClass;
  /**
   * Epoch-seconds timestamp of the last time `tableClass` was changed via
   * UpdateTable. Emitted as `TableClassSummary.LastUpdateDateTime` in
   * DescribeTable to match the AWS wire shape.
   */
  tableClassLastUpdatedAt?: number;
  /**
   * Server-side encryption shape. Accepted on CreateTable, echoed by
   * DescribeTable. No actual encryption happens — this is a stub for SDK
   * compat.
   */
  sseDescription?: SSEDescription;
}

export type ReturnValues =
  | 'NONE'
  | 'ALL_OLD'
  | 'ALL_NEW'
  | 'UPDATED_OLD'
  | 'UPDATED_NEW';

export interface ExpressionContext {
  expressionAttributeNames?: Record<string, string>;
  expressionAttributeValues?: Record<string, AttributeValue>;
}
