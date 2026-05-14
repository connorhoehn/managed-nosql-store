/**
 * Wire-shape handlers for DynamoDB Backups + PITR admin APIs.
 *
 * Eight operations covered:
 *   - CreateBackup / DeleteBackup / DescribeBackup / ListBackups
 *   - RestoreTableFromBackup
 *   - DescribeContinuousBackups / UpdateContinuousBackups
 *   - RestoreTableToPointInTime
 */
import { ValidationException } from '../errors';
import type { BackupRecord, BackupsRegistry, ContinuousBackupsState } from '../backup/BackupsRegistry';

function recordToWire(r: BackupRecord): object {
  return {
    BackupArn: r.backupArn,
    BackupName: r.backupName,
    BackupSizeBytes: r.backupSizeBytes,
    BackupStatus: r.status,
    BackupType: r.backupType,
    BackupCreationDateTime: r.creationDateTime / 1000,
  };
}

function backupDescription(r: BackupRecord): object {
  return {
    BackupDescription: {
      BackupDetails: recordToWire(r),
      SourceTableDetails: {
        TableName: r.tableName,
        ItemCount: r.itemCount,
        TableSizeBytes: r.backupSizeBytes,
      },
    },
  };
}

function continuousToWire(s: ContinuousBackupsState): object {
  const pitr: Record<string, unknown> = {
    PointInTimeRecoveryStatus: s.pointInTimeRecoveryStatus,
  };
  if (s.earliestRestorableDateTime !== undefined) {
    pitr['EarliestRestorableDateTime'] = s.earliestRestorableDateTime / 1000;
  }
  if (s.latestRestorableDateTime !== undefined) {
    pitr['LatestRestorableDateTime'] = s.latestRestorableDateTime / 1000;
  }
  return {
    ContinuousBackupsDescription: {
      ContinuousBackupsStatus: s.continuousBackupsStatus,
      PointInTimeRecoveryDescription: pitr,
    },
  };
}

export function createBackup(reg: BackupsRegistry, body: Record<string, unknown>): object {
  const b = body as { TableName?: unknown; BackupName?: unknown };
  if (typeof b.TableName !== 'string') throw new ValidationException('TableName is required');
  if (typeof b.BackupName !== 'string') throw new ValidationException('BackupName is required');
  const r = reg.createBackup({ tableName: b.TableName, backupName: b.BackupName });
  return { BackupDetails: recordToWire(r) };
}

export function deleteBackup(reg: BackupsRegistry, body: Record<string, unknown>): object {
  const b = body as { BackupArn?: unknown };
  if (typeof b.BackupArn !== 'string') throw new ValidationException('BackupArn is required');
  return backupDescription(reg.deleteBackup(b.BackupArn));
}

export function describeBackup(reg: BackupsRegistry, body: Record<string, unknown>): object {
  const b = body as { BackupArn?: unknown };
  if (typeof b.BackupArn !== 'string') throw new ValidationException('BackupArn is required');
  return backupDescription(reg.describeBackup(b.BackupArn));
}

export function listBackups(reg: BackupsRegistry, body: Record<string, unknown>): object {
  const b = body as {
    TableName?: unknown;
    Limit?: unknown;
    ExclusiveStartBackupArn?: unknown;
    BackupType?: unknown;
  };
  const filter = {
    tableName: typeof b.TableName === 'string' ? b.TableName : undefined,
    limit: typeof b.Limit === 'number' ? b.Limit : undefined,
    exclusiveStartBackupArn: typeof b.ExclusiveStartBackupArn === 'string' ? b.ExclusiveStartBackupArn : undefined,
    backupType: typeof b.BackupType === 'string' ? b.BackupType : undefined,
  };
  const result = reg.listBackups(filter);
  const resp: Record<string, unknown> = {
    BackupSummaries: result.records.map(r => ({
      ...recordToWire(r),
      TableName: r.tableName,
      TableArn: `arn:aws:dynamodb:local:000000000000:table/${r.tableName}`,
    })),
  };
  if (result.lastEvaluatedBackupArn) resp['LastEvaluatedBackupArn'] = result.lastEvaluatedBackupArn;
  return resp;
}

export function restoreTableFromBackup(reg: BackupsRegistry, body: Record<string, unknown>): object {
  const b = body as { TargetTableName?: unknown; BackupArn?: unknown };
  if (typeof b.TargetTableName !== 'string') throw new ValidationException('TargetTableName is required');
  if (typeof b.BackupArn !== 'string') throw new ValidationException('BackupArn is required');
  reg.restoreFromBackup({ targetTableName: b.TargetTableName, backupArn: b.BackupArn });
  return {
    TableDescription: {
      TableName: b.TargetTableName,
      TableStatus: 'ACTIVE',
      RestoreSummary: {
        SourceBackupArn: b.BackupArn,
        RestoreDateTime: Date.now() / 1000,
        RestoreInProgress: false,
      },
    },
  };
}

export function describeContinuousBackups(reg: BackupsRegistry, body: Record<string, unknown>): object {
  const b = body as { TableName?: unknown };
  if (typeof b.TableName !== 'string') throw new ValidationException('TableName is required');
  return continuousToWire(reg.describeContinuousBackups(b.TableName));
}

export function updateContinuousBackups(reg: BackupsRegistry, body: Record<string, unknown>): object {
  const b = body as {
    TableName?: unknown;
    PointInTimeRecoverySpecification?: { PointInTimeRecoveryEnabled?: boolean };
  };
  if (typeof b.TableName !== 'string') throw new ValidationException('TableName is required');
  if (!b.PointInTimeRecoverySpecification || typeof b.PointInTimeRecoverySpecification !== 'object') {
    throw new ValidationException('PointInTimeRecoverySpecification is required');
  }
  const enabled = b.PointInTimeRecoverySpecification.PointInTimeRecoveryEnabled === true;
  return continuousToWire(reg.updateContinuousBackups(b.TableName, enabled));
}

export function restoreTableToPointInTime(reg: BackupsRegistry, body: Record<string, unknown>): object {
  const b = body as {
    SourceTableName?: unknown;
    TargetTableName?: unknown;
    RestoreDateTime?: unknown;
    UseLatestRestorableTime?: unknown;
  };
  if (typeof b.SourceTableName !== 'string') throw new ValidationException('SourceTableName is required');
  if (typeof b.TargetTableName !== 'string') throw new ValidationException('TargetTableName is required');
  reg.restoreToPointInTime({
    sourceTableName: b.SourceTableName,
    targetTableName: b.TargetTableName,
    // AWS RestoreDateTime is epoch-seconds; convert to ms internally.
    restoreDateTime: typeof b.RestoreDateTime === 'number' ? b.RestoreDateTime * 1000 : undefined,
    useLatestRestorableTime: b.UseLatestRestorableTime === true,
  });
  return {
    TableDescription: {
      TableName: b.TargetTableName,
      TableStatus: 'ACTIVE',
      RestoreSummary: {
        SourceTableArn: `arn:aws:dynamodb:local:000000000000:table/${b.SourceTableName}`,
        RestoreDateTime: Date.now() / 1000,
        RestoreInProgress: false,
      },
    },
  };
}
