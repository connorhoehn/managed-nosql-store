export class DynamoDBError extends Error {
  constructor(public readonly code: string, message: string) {
    super(message);
    this.name = code;
  }
}

export class ConditionalCheckFailedException extends DynamoDBError {
  constructor() { super('ConditionalCheckFailedException', 'The conditional request failed'); }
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
  constructor(public readonly cancellationReasons: Array<{ code: string; message: string }>) {
    super('TransactionCanceledException', 'Transaction cancelled, please refer cancellationReasons for specific reasons');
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
