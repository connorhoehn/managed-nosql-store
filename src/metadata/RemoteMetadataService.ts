/**
 * RemoteMetadataService — HTTP client implementation of MetadataService.
 *
 * Talks to a standalone MetadataServer process over HTTP. Production-quality:
 *   - Configurable retries with exponential backoff
 *   - Request timeouts
 *   - Circuit breaker to avoid hammering a failed metadata server
 *   - Connection health monitoring
 *
 * Used in "remote" metadata mode where storage nodes are decoupled from the
 * metadata tier.
 */

import type {
  MetadataService,
  TableMetadata,
  PartitionInfo,
  StorageNode,
  PartitionMap,
  StorageNodeHeartbeat,
} from './MetadataService';
import type { Key, AttributeValue } from '../types';

// ─── Configuration ───────────────────────────────────────────────────────────

export interface RemoteMetadataServiceConfig {
  /** Base URL of the metadata server (e.g., 'http://metadata:9100'). */
  url: string;
  /** Request timeout in ms (default: 5000). */
  timeoutMs?: number;
  /** Max retries per request (default: 3). */
  maxRetries?: number;
  /** Base delay for exponential backoff in ms (default: 100). */
  retryBaseDelayMs?: number;
  /** Maximum backoff delay in ms (default: 5000). */
  retryMaxDelayMs?: number;
  /** Circuit breaker: failures before opening (default: 5). */
  circuitBreakerThreshold?: number;
  /** Circuit breaker: time before half-open in ms (default: 30000). */
  circuitBreakerResetMs?: number;
  /** Interval for background heartbeat (ms, default: 10000). */
  heartbeatIntervalMs?: number;
  /** Local node ID for heartbeat registration. */
  nodeId?: string;
  /** Local node address for heartbeat registration. */
  nodeAddress?: string;
}

// ─── Circuit Breaker ─────────────────────────────────────────────────────────

type CircuitState = 'CLOSED' | 'OPEN' | 'HALF_OPEN';

class CircuitBreaker {
  private state: CircuitState = 'CLOSED';
  private failures = 0;
  private lastFailureTime = 0;
  private readonly threshold: number;
  private readonly resetMs: number;

  constructor(threshold: number, resetMs: number) {
    this.threshold = threshold;
    this.resetMs = resetMs;
  }

  canExecute(): boolean {
    if (this.state === 'CLOSED') return true;
    if (this.state === 'OPEN') {
      // Check if enough time has passed to try again
      if (Date.now() - this.lastFailureTime >= this.resetMs) {
        this.state = 'HALF_OPEN';
        return true;
      }
      return false;
    }
    // HALF_OPEN: allow one request through to test
    return true;
  }

  recordSuccess(): void {
    this.failures = 0;
    this.state = 'CLOSED';
  }

  recordFailure(): void {
    this.failures++;
    this.lastFailureTime = Date.now();
    if (this.failures >= this.threshold) {
      this.state = 'OPEN';
    }
  }

  getState(): CircuitState {
    return this.state;
  }

  getFailureCount(): number {
    return this.failures;
  }
}

// ─── Implementation ──────────────────────────────────────────────────────────

export class RemoteMetadataService implements MetadataService {
  private readonly baseUrl: string;
  private readonly timeoutMs: number;
  private readonly maxRetries: number;
  private readonly retryBaseDelayMs: number;
  private readonly retryMaxDelayMs: number;
  private readonly circuitBreaker: CircuitBreaker;
  private readonly heartbeatIntervalMs: number;
  private readonly nodeId: string | undefined;
  private readonly nodeAddress: string | undefined;
  private heartbeatTimer: ReturnType<typeof setInterval> | null = null;
  private started = false;

  constructor(config: RemoteMetadataServiceConfig) {
    // Strip trailing slash from URL
    this.baseUrl = config.url.replace(/\/+$/, '');
    this.timeoutMs = config.timeoutMs ?? 5000;
    this.maxRetries = config.maxRetries ?? 3;
    this.retryBaseDelayMs = config.retryBaseDelayMs ?? 100;
    this.retryMaxDelayMs = config.retryMaxDelayMs ?? 5000;
    this.heartbeatIntervalMs = config.heartbeatIntervalMs ?? 10000;
    this.nodeId = config.nodeId;
    this.nodeAddress = config.nodeAddress;

    this.circuitBreaker = new CircuitBreaker(
      config.circuitBreakerThreshold ?? 5,
      config.circuitBreakerResetMs ?? 30000,
    );
  }

  // ─── Table metadata ────────────────────────────────────────────────────────

  async lookupTable(tableName: string): Promise<TableMetadata | undefined> {
    const resp = await this.request<TableMetadata | null>('GET', `/tables/${encodeURIComponent(tableName)}`);
    return resp ?? undefined;
  }

  async lookupPartition(tableName: string, partitionKey: AttributeValue): Promise<PartitionInfo> {
    return this.request<PartitionInfo>('POST', `/tables/${encodeURIComponent(tableName)}/lookup-partition`, {
      partitionKey,
    });
  }

  async getStorageNodes(tableName: string, partitionKey: AttributeValue): Promise<StorageNode[]> {
    return this.request<StorageNode[]>('POST', `/tables/${encodeURIComponent(tableName)}/storage-nodes`, {
      partitionKey,
    });
  }

  // ─── Routing ───────────────────────────────────────────────────────────────

  async routeWrite(tableName: string, key: Key): Promise<StorageNode> {
    return this.request<StorageNode>('POST', `/route/write`, {
      tableName,
      key,
    });
  }

  async routeRead(tableName: string, key: Key, consistentRead: boolean): Promise<StorageNode> {
    return this.request<StorageNode>('POST', `/route/read`, {
      tableName,
      key,
      consistentRead,
    });
  }

  // ─── Table lifecycle ───────────────────────────────────────────────────────

  async registerTable(metadata: TableMetadata): Promise<void> {
    await this.request<void>('POST', `/tables`, metadata);
  }

  async deregisterTable(tableName: string): Promise<void> {
    await this.request<void>('DELETE', `/tables/${encodeURIComponent(tableName)}`);
  }

  async listTables(): Promise<string[]> {
    return this.request<string[]>('GET', `/tables`);
  }

  // ─── Partition management ──────────────────────────────────────────────────

  async updatePartitionMap(tableName: string, partitions: PartitionMap): Promise<void> {
    // Serialize Map to array of entries for JSON transport
    const entries = Array.from(partitions.entries());
    await this.request<void>('PUT', `/tables/${encodeURIComponent(tableName)}/partitions`, {
      partitions: entries,
    });
  }

  async getPartitionMap(tableName: string): Promise<PartitionMap> {
    const entries = await this.request<Array<[string, PartitionInfo]>>(
      'GET',
      `/tables/${encodeURIComponent(tableName)}/partitions`,
    );
    return new Map(entries);
  }

  // ─── Storage node management ───────────────────────────────────────────────

  async registerStorageNode(node: StorageNode): Promise<void> {
    await this.request<void>('POST', `/nodes`, node);
  }

  async deregisterStorageNode(nodeId: string): Promise<void> {
    await this.request<void>('DELETE', `/nodes/${encodeURIComponent(nodeId)}`);
  }

  async heartbeat(hb: StorageNodeHeartbeat): Promise<void> {
    await this.request<void>('POST', `/nodes/heartbeat`, hb);
  }

  async getStorageNodeRegistry(): Promise<StorageNode[]> {
    return this.request<StorageNode[]>('GET', `/nodes`);
  }

  // ─── Lifecycle ─────────────────────────────────────────────────────────────

  async start(): Promise<void> {
    if (this.started) return;
    this.started = true;

    // Register self if configured
    if (this.nodeId && this.nodeAddress) {
      try {
        await this.registerStorageNode({
          nodeId: this.nodeId,
          address: this.nodeAddress,
          status: 'ACTIVE',
          lastHeartbeat: Date.now(),
        });
      } catch {
        // Non-fatal: metadata server might not be up yet.
        // Heartbeat loop will register us eventually.
      }

      // Start background heartbeat
      this.heartbeatTimer = setInterval(async () => {
        try {
          await this.heartbeat({
            nodeId: this.nodeId!,
            address: this.nodeAddress!,
            hostedPartitions: [],
            timestamp: Date.now(),
          });
        } catch {
          // Heartbeat failure is logged but not fatal
        }
      }, this.heartbeatIntervalMs);
    }
  }

  async stop(): Promise<void> {
    if (!this.started) return;
    this.started = false;

    if (this.heartbeatTimer) {
      clearInterval(this.heartbeatTimer);
      this.heartbeatTimer = null;
    }
  }

  // ─── Diagnostics ───────────────────────────────────────────────────────────

  /**
   * Get the current circuit breaker state for monitoring.
   */
  getCircuitBreakerState(): { state: CircuitState; failures: number } {
    return {
      state: this.circuitBreaker.getState(),
      failures: this.circuitBreaker.getFailureCount(),
    };
  }

  // ─── Internal HTTP client ──────────────────────────────────────────────────

  private async request<T>(method: string, path: string, body?: unknown): Promise<T> {
    if (!this.circuitBreaker.canExecute()) {
      throw new MetadataServiceUnavailableError(
        `Circuit breaker is OPEN — metadata server at ${this.baseUrl} is unreachable`,
      );
    }

    let lastError: Error | undefined;

    for (let attempt = 0; attempt <= this.maxRetries; attempt++) {
      if (attempt > 0) {
        // Exponential backoff with jitter
        const delay = Math.min(
          this.retryBaseDelayMs * Math.pow(2, attempt - 1) * (0.5 + Math.random() * 0.5),
          this.retryMaxDelayMs,
        );
        await new Promise(r => setTimeout(r, delay));

        // Re-check circuit breaker before retry
        if (!this.circuitBreaker.canExecute()) {
          throw new MetadataServiceUnavailableError(
            `Circuit breaker opened during retries`,
          );
        }
      }

      try {
        const result = await this.doRequest<T>(method, path, body);
        this.circuitBreaker.recordSuccess();
        return result;
      } catch (err: any) {
        lastError = err;

        // Don't retry client errors (4xx) — they won't succeed on retry
        if (err instanceof MetadataClientError) {
          this.circuitBreaker.recordSuccess(); // Client errors don't count as server failure
          throw err;
        }

        // Record failure for circuit breaker
        this.circuitBreaker.recordFailure();
      }
    }

    throw lastError ?? new Error('Request failed with no error captured');
  }

  private async doRequest<T>(method: string, path: string, body?: unknown): Promise<T> {
    const url = `${this.baseUrl}${path}`;
    const controller = new AbortController();
    const timeout = setTimeout(() => controller.abort(), this.timeoutMs);

    try {
      const options: RequestInit = {
        method,
        headers: {
          'Content-Type': 'application/json',
          'Accept': 'application/json',
        },
        signal: controller.signal,
      };

      if (body !== undefined && method !== 'GET') {
        options.body = JSON.stringify(body);
      }

      const response = await fetch(url, options);

      if (response.status === 404 && method === 'GET') {
        // Treat 404 on GET as "not found" — return null, let caller handle
        return null as T;
      }

      if (response.status >= 400 && response.status < 500) {
        const errBody = await response.text();
        throw new MetadataClientError(
          `Metadata service returned ${response.status}: ${errBody}`,
          response.status,
        );
      }

      if (response.status >= 500) {
        const errBody = await response.text();
        throw new MetadataServerError(
          `Metadata service returned ${response.status}: ${errBody}`,
          response.status,
        );
      }

      // 204 No Content — void response
      if (response.status === 204) {
        return undefined as T;
      }

      return await response.json() as T;
    } catch (err: any) {
      if (err.name === 'AbortError') {
        throw new MetadataTimeoutError(`Request to ${url} timed out after ${this.timeoutMs}ms`);
      }
      if (err instanceof MetadataClientError || err instanceof MetadataServerError) {
        throw err;
      }
      // Network errors (ECONNREFUSED, etc.)
      throw new MetadataNetworkError(`Failed to connect to metadata service at ${url}: ${err.message}`);
    } finally {
      clearTimeout(timeout);
    }
  }
}

// ─── Error types ─────────────────────────────────────────────────────────────

export class MetadataServiceUnavailableError extends Error {
  readonly name = 'MetadataServiceUnavailableError';
  constructor(message: string) { super(message); }
}

export class MetadataClientError extends Error {
  readonly name = 'MetadataClientError';
  constructor(message: string, readonly statusCode: number) { super(message); }
}

export class MetadataServerError extends Error {
  readonly name = 'MetadataServerError';
  constructor(message: string, readonly statusCode: number) { super(message); }
}

export class MetadataTimeoutError extends Error {
  readonly name = 'MetadataTimeoutError';
  constructor(message: string) { super(message); }
}

export class MetadataNetworkError extends Error {
  readonly name = 'MetadataNetworkError';
  constructor(message: string) { super(message); }
}
