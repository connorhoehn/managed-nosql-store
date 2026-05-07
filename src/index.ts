export * from './types';
export * from './errors';
export { ItemStore } from './store/ItemStore';
export {
  CapacityManager,
  TokenBucket,
  PartitionLoadTracker,
  calculateItemSizeBytes,
  calculateReadRCU,
  calculateWriteWCU,
} from './capacity';
export type {
  BillingMode as CapacityBillingMode,
  TableCapacityConfig,
  ConsumedCapacityResult,
  CapacityConsumption,
} from './capacity';
export { createTable } from './operations/create-table';
export { putItem } from './operations/put-item';
export { getItem } from './operations/get-item';
export { updateItem } from './operations/update-item';
export { deleteItem } from './operations/delete-item';
export { query } from './operations/query';
export { scan } from './operations/scan';
export { batchGetItem, batchWriteItem } from './operations/batch';
export { transactWriteItems, transactWriteItemsAsync, transactGetItems } from './operations/transact';
export {
  IdempotencyCache,
  getDefaultIdempotencyCache,
  resetDefaultIdempotencyCache,
  DEFAULT_IDEMPOTENCY_WINDOW_MS,
  DEFAULT_IDEMPOTENCY_MAX_ENTRIES,
} from './operations/idempotency';
export type { IdempotencyCacheOptions } from './operations/idempotency';
export { evaluateCondition } from './expressions/condition';
export { applyUpdateExpression } from './expressions/update';
export { parseKeyCondition } from './expressions/key-condition';
export { TTLSweeper, type TTLSweeperConfig } from './ttl/TTLSweeper';
export {
  AntiEntropySweeper,
  type AntiEntropySweeperOptions,
  type AntiEntropyDivergence,
  ItemStoreKVAdapter,
} from './cluster/antientropy';
export { DistributedRaftNode, createRaftNodeFromEnv } from './cluster/raft';
export type { DistributedRaftNodeConfig, RaftNodeRole } from './cluster/raft';
export { DynamoStateMachine } from './cluster/raft';
export type { DynamoCommand, DynamoCommandResult } from './cluster/raft';
export { RaftClusterServer } from './cluster/raft';
export type { RaftClusterServerConfig } from './cluster/raft';
export {
  buildTcpTransportConfig,
  buildInMemoryTransportConfig,
  parseSeedNodes,
  validateSeedAddress,
  buildK8sTransportConfig,
} from './cluster/raft';
export type { NetworkTransportOptions } from './cluster/raft';
export { RaftReplicationLayer, DynamoRaftStateMachine } from './cluster/RaftIntegration';
export type { RaftReplicationLayerConfig, RaftDynamoCommand, RaftDynamoResult } from './cluster/RaftIntegration';
export {
  QuorumReplicationLayer,
  InProcessReplicaTransport,
  LWWResponseAggregator,
  createInProcessQuorumCluster,
} from './cluster/QuorumIntegration';
export type {
  QuorumReplicationLayerConfig,
  QuorumOp,
  QuorumOpResponse,
  ReplicaTransport,
} from './cluster/QuorumIntegration';
export {
  resolveReplicationConfig,
  replicationConfigFromEnv,
  DEFAULT_REPLICATION_CONFIG,
} from './cluster/ReplicationConfig';
export type {
  ReplicationMode,
  ReplicationConfig,
  QuorumReplicationOptions,
} from './cluster/ReplicationConfig';
export { HttpServer } from './server/HttpServer';
export type { HttpServerOptions } from './server/HttpServer';
export {
  RequestThrottle,
  loadThrottleConfigFromEnv,
  buildThrottleErrorBody,
  THROTTLE_ERROR_TYPE,
} from './server/RequestThrottle';
export type {
  RequestThrottleConfig,
  RequestThrottleStats,
} from './server/RequestThrottle';

// ─── Metadata service (Stream F) ────────────────────────────────────────────
export type {
  MetadataService,
  TableMetadata,
  PartitionInfo,
  StorageNode,
  PartitionMap,
  StorageNodeHeartbeat,
  MetadataConfig,
  MetadataMode,
  InProcessMetadataServiceConfig,
  RemoteMetadataServiceConfig,
  MetadataServerConfig,
} from './metadata';
export {
  InProcessMetadataService,
  RemoteMetadataService,
  MetadataServer,
  createMetadataService,
  loadMetadataConfigFromEnv,
  MetadataServiceUnavailableError,
  MetadataClientError,
  MetadataServerError,
  MetadataTimeoutError,
  MetadataNetworkError,
} from './metadata';
