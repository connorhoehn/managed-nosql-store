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
