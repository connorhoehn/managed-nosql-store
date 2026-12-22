export class DynamoDBError extends Error {
  constructor(public readonly code: string, message: string) {
    super(message);
    this.name = code;
  }
}

export class ConditionalCheckFailedException extends DynamoDBError {
  /** Pre-condition item image; present when ReturnValuesOnConditionCheckFailure=ALL_OLD */
  readonly item?: Record<string, unknown>;
  constructor(item?: Record<string, unknown>) {
    super('ConditionalCheckFailedException', 'The conditional request failed');
    this.item = item;
  }
}

export class ResourceNotFoundException extends DynamoDBError {
  constructor(name: string) { super('ResourceNotFoundException', `Requested resource not found: ${name}`); }
}

export class ResourceInUseException extends DynamoDBError {
  constructor(name: string) { super('ResourceInUseException', `Table already exists: ${name}`); }
}

export class ValidationException extends DynamoDBError {
  constructor(message: string) { super('ValidationException', message); }
}

export class TransactionConflictException extends DynamoDBError {
  constructor() { super('TransactionConflictException', 'Transaction is ongoing for the item'); }
}

export class TransactionCanceledException extends DynamoDBError {
  constructor(public readonly cancellationReasons: Array<{ Code: string; Message: string; Item?: Record<string, unknown> }>) {
    super('TransactionCanceledException', 'Transaction cancelled, please refer cancellationReasons for specific reasons');
  }
}

export class IdempotentParameterMismatchException extends DynamoDBError {
  constructor() {
    super('IdempotentParameterMismatchException', 'The request uses the same client token as a previous, but non-identical request.');
  }
}

export class ProvisionedThroughputExceededException extends DynamoDBError {
  constructor(message?: string) {
    super(
      'ProvisionedThroughputExceededException',
      message ?? 'The level of configured provisioned throughput for the table was exceeded. Consider increasing your provisioning level with the UpdateTable API.',
    );
  }
}

export class ItemCollectionSizeLimitExceededException extends DynamoDBError {
  constructor(message?: string) {
    super(
      'ItemCollectionSizeLimitExceededException',
      message ?? 'Collection size limit exceeded. An item collection has exceeded the 10 GB size limit.',
    );
  }
}

export class TableAlreadyExistsException extends DynamoDBError {
  constructor(name: string) { super('TableAlreadyExistsException', `Table already exists: ${name}`); }
}

export class TableNotFoundException extends DynamoDBError {
  constructor(name: string) { super('TableNotFoundException', `Table not found: ${name}`); }
}

export class PointInTimeRecoveryUnavailableException extends DynamoDBError {
  constructor(name: string) {
    super('PointInTimeRecoveryUnavailableException', `Point in time recovery is not enabled for table: ${name}`);
  }
}

/**
 * Cold-tier storage failure — the on-disk LSM that holds evicted items
 * is unavailable (full disk, permission denied, corrupted SSTable that
 * we couldn't recover, etc.). Surfaces as HTTP 503 so AWS SDK retry
 * middleware treats it as transient.
 *
 * Distinct from `InternalServerError` because it's specifically
 * recoverable infrastructure failure — operators triaging this should
 * check disk health, not the application.
 */
export class ColdStorageUnavailableException extends DynamoDBError {
  constructor(tableName: string, detail: string) {
    super(
      'ColdStorageUnavailableException',
      `Cold-tier storage is unavailable for table '${tableName}': ${detail}`,
    );
  }
}
