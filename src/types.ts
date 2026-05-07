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
