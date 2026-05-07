/**
 * Factory function for creating the appropriate MetadataService implementation
 * based on configuration.
 */

import type { MetadataService } from './MetadataService';
import type { MetadataConfig } from './MetadataConfig';
import { InProcessMetadataService } from './InProcessMetadataService';
import { RemoteMetadataService } from './RemoteMetadataService';

/**
 * Create a MetadataService instance based on the provided configuration.
 *
 * - mode='in-process' → InProcessMetadataService (zero network hops)
 * - mode='remote'     → RemoteMetadataService (HTTP client to MetadataServer)
 */
export function createMetadataService(config: MetadataConfig): MetadataService {
  switch (config.mode) {
    case 'in-process':
      return new InProcessMetadataService({
        nodeId: config.nodeId,
        address: config.nodeAddress,
        virtualNodes: config.virtualNodes,
      });

    case 'remote':
      if (!config.url) {
        throw new Error(
          'metadata.url is required when metadata.mode is "remote"',
        );
      }
      return new RemoteMetadataService({
        url: config.url,
        timeoutMs: config.timeoutMs,
        maxRetries: config.maxRetries,
        circuitBreakerThreshold: config.circuitBreakerThreshold,
        circuitBreakerResetMs: config.circuitBreakerResetMs,
        heartbeatIntervalMs: config.heartbeatIntervalMs,
        nodeId: config.nodeId,
        nodeAddress: config.nodeAddress,
      });

    default:
      throw new Error(`Unknown metadata mode: ${config.mode}`);
  }
}
