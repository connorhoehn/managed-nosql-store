/**
 * Metadata service — decouples routing & table metadata from the storage tier.
 *
 * Public API:
 *   - MetadataService interface
 *   - InProcessMetadataService (default, backward-compatible)
 *   - RemoteMetadataService (production, decoupled)
 *   - MetadataServer (standalone replicated server)
 *   - createMetadataService factory
 *   - Configuration types + env loader
 */

export type {
  MetadataService,
  TableMetadata,
  PartitionInfo,
  StorageNode,
  PartitionMap,
  StorageNodeHeartbeat,
} from './MetadataService';

export {
  InProcessMetadataService,
} from './InProcessMetadataService';
export type { InProcessMetadataServiceConfig } from './InProcessMetadataService';

export {
  RemoteMetadataService,
  MetadataServiceUnavailableError,
  MetadataClientError,
  MetadataServerError,
  MetadataTimeoutError,
  MetadataNetworkError,
} from './RemoteMetadataService';
export type { RemoteMetadataServiceConfig } from './RemoteMetadataService';

export { MetadataServer } from './MetadataServer';
export type { MetadataServerConfig } from './MetadataServer';

export { createMetadataService } from './createMetadataService';

export type { MetadataConfig, MetadataMode } from './MetadataConfig';
export { loadMetadataConfigFromEnv } from './MetadataConfig';
