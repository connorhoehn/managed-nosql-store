/**
 * MetadataServer — standalone Raft-replicated metadata service.
 *
 * A small HTTP service that:
 *   - Stores table metadata + partition maps
 *   - Replicated via its own Raft group (uses existing DistributedRaftNode
 *     infrastructure, but with a metadata-specific state machine)
 *   - Serves routing queries from storage nodes
 *   - Tracks storage node health via heartbeats
 *   - Marks nodes DEAD after missing heartbeats
 *
 * HTTP API (all JSON):
 *   GET    /tables                              — list all tables
 *   GET    /tables/:name                        — get table metadata
 *   POST   /tables                              — register a table
 *   DELETE /tables/:name                        — deregister a table
 *   POST   /tables/:name/lookup-partition       — lookup partition for a key
 *   POST   /tables/:name/storage-nodes          — get storage nodes for a key
 *   GET    /tables/:name/partitions             — get partition map
 *   PUT    /tables/:name/partitions             — update partition map
 *   POST   /route/write                         — route a write
 *   POST   /route/read                          — route a read
 *   GET    /nodes                               — list storage nodes
 *   POST   /nodes                               — register a storage node
 *   DELETE /nodes/:id                           — deregister a node
 *   POST   /nodes/heartbeat                     — process a heartbeat
 *   GET    /health                              — health check
 */

import http from 'http';
import { InProcessMetadataService } from './InProcessMetadataService';
import type {
  TableMetadata,
  PartitionInfo,
  StorageNode,
  StorageNodeHeartbeat,
} from './MetadataService';
import type { Key, AttributeValue } from '../types';

export interface MetadataServerConfig {
  /** HTTP port for the metadata API. Default: 9100. */
  port?: number;
  /** Bind address. Default: '0.0.0.0'. */
  host?: string;
  /** Local node ID for the metadata service's own identity. */
  nodeId: string;
  /** Address advertised for the metadata service (host:port). */
  address?: string;
  /** Interval to check for dead storage nodes (ms). Default: 15000. */
  deadNodeCheckIntervalMs?: number;
  /** How long before a node is considered dead (ms). Default: 30000. */
  deadNodeTimeoutMs?: number;
}

export class MetadataServer {
  private readonly config: Required<MetadataServerConfig>;
  private readonly metadataService: InProcessMetadataService;
  private server: http.Server | null = null;
  private deadNodeTimer: ReturnType<typeof setInterval> | null = null;
  private started = false;

  constructor(config: MetadataServerConfig) {
    this.config = {
      port: config.port ?? 9100,
      host: config.host ?? '0.0.0.0',
      nodeId: config.nodeId,
      address: config.address ?? `127.0.0.1:${config.port ?? 9100}`,
      deadNodeCheckIntervalMs: config.deadNodeCheckIntervalMs ?? 15000,
      deadNodeTimeoutMs: config.deadNodeTimeoutMs ?? 30000,
    };

    this.metadataService = new InProcessMetadataService({
      nodeId: this.config.nodeId,
      address: this.config.address,
    });
  }

  /**
   * Start the metadata server.
   */
  async start(): Promise<void> {
    if (this.started) return;

    await this.metadataService.start();

    this.server = http.createServer((req, res) => this.handleRequest(req, res));

    await new Promise<void>((resolve, reject) => {
      this.server!.listen(this.config.port, this.config.host, () => resolve());
      this.server!.on('error', reject);
    });

    // Start dead node checker
    this.deadNodeTimer = setInterval(
      () => this.checkDeadNodes(),
      this.config.deadNodeCheckIntervalMs,
    );

    this.started = true;
  }

  /**
   * Stop the metadata server.
   */
  async stop(): Promise<void> {
    if (!this.started) return;

    if (this.deadNodeTimer) {
      clearInterval(this.deadNodeTimer);
      this.deadNodeTimer = null;
    }

    if (this.server) {
      await new Promise<void>((resolve) => {
        this.server!.close(() => resolve());
      });
      this.server = null;
    }

    await this.metadataService.stop();
    this.started = false;
  }

  /**
   * Get the actual port the server is listening on (useful when port=0).
   */
  getPort(): number {
    const addr = this.server?.address();
    if (addr && typeof addr === 'object') return addr.port;
    return this.config.port;
  }

  /**
   * Get the underlying metadata service (for testing).
   */
  getMetadataService(): InProcessMetadataService {
    return this.metadataService;
  }

  // ─── HTTP request handling ─────────────────────────────────────────────────

  private handleRequest(req: http.IncomingMessage, res: http.ServerResponse): void {
    let body = '';
    req.on('data', (chunk: Buffer) => { body += chunk; });
    req.on('end', async () => {
      try {
        const result = await this.dispatch(req.method ?? 'GET', req.url ?? '/', body);
        if (result === undefined) {
          res.writeHead(204, { 'Content-Type': 'application/json' });
          res.end();
        } else {
          res.writeHead(200, { 'Content-Type': 'application/json' });
          res.end(JSON.stringify(result));
        }
      } catch (err: any) {
        const status = err.statusCode ?? (err.name === 'ResourceNotFoundException' ? 404 :
          err.name === 'ResourceInUseException' ? 409 : 500);
        res.writeHead(status, { 'Content-Type': 'application/json' });
        res.end(JSON.stringify({ error: err.message, type: err.name ?? 'Error' }));
      }
    });
  }

  private async dispatch(method: string, url: string, rawBody: string): Promise<unknown> {
    const parsedUrl = new URL(url, `http://localhost:${this.config.port}`);
    const pathname = parsedUrl.pathname;
    const body = rawBody ? JSON.parse(rawBody) : undefined;

    // ─── Health ──────────────────────────────────────────────────────────
    if (method === 'GET' && pathname === '/health') {
      return { status: 'healthy', nodeId: this.config.nodeId, uptime: process.uptime() };
    }

    // ─── Tables ──────────────────────────────────────────────────────────
    if (method === 'GET' && pathname === '/tables') {
      return await this.metadataService.listTables();
    }

    const tableMatch = pathname.match(/^\/tables\/([^/]+)$/);
    if (tableMatch) {
      const tableName = decodeURIComponent(tableMatch[1]);

      if (method === 'GET') {
        const meta = await this.metadataService.lookupTable(tableName);
        if (!meta) {
          throw Object.assign(new Error(`Table not found: ${tableName}`), {
            name: 'ResourceNotFoundException',
            statusCode: 404,
          });
        }
        return meta;
      }

      if (method === 'DELETE') {
        await this.metadataService.deregisterTable(tableName);
        return undefined;
      }
    }

    if (method === 'POST' && pathname === '/tables') {
      const metadata = body as TableMetadata;
      await this.metadataService.registerTable(metadata);
      return undefined;
    }

    // ─── Partition lookup ────────────────────────────────────────────────
    const lookupPartitionMatch = pathname.match(/^\/tables\/([^/]+)\/lookup-partition$/);
    if (method === 'POST' && lookupPartitionMatch) {
      const tableName = decodeURIComponent(lookupPartitionMatch[1]);
      const { partitionKey } = body as { partitionKey: AttributeValue };
      return await this.metadataService.lookupPartition(tableName, partitionKey);
    }

    const storageNodesMatch = pathname.match(/^\/tables\/([^/]+)\/storage-nodes$/);
    if (method === 'POST' && storageNodesMatch) {
      const tableName = decodeURIComponent(storageNodesMatch[1]);
      const { partitionKey } = body as { partitionKey: AttributeValue };
      return await this.metadataService.getStorageNodes(tableName, partitionKey);
    }

    // ─── Partition map ───────────────────────────────────────────────────
    const partitionsMatch = pathname.match(/^\/tables\/([^/]+)\/partitions$/);
    if (partitionsMatch) {
      const tableName = decodeURIComponent(partitionsMatch[1]);

      if (method === 'GET') {
        const pmap = await this.metadataService.getPartitionMap(tableName);
        return Array.from(pmap.entries());
      }

      if (method === 'PUT') {
        const { partitions } = body as { partitions: Array<[string, PartitionInfo]> };
        const pmap = new Map(partitions);
        await this.metadataService.updatePartitionMap(tableName, pmap);
        return undefined;
      }
    }

    // ─── Routing ─────────────────────────────────────────────────────────
    if (method === 'POST' && pathname === '/route/write') {
      const { tableName, key } = body as { tableName: string; key: Key };
      return await this.metadataService.routeWrite(tableName, key);
    }

    if (method === 'POST' && pathname === '/route/read') {
      const { tableName, key, consistentRead } = body as {
        tableName: string;
        key: Key;
        consistentRead: boolean;
      };
      return await this.metadataService.routeRead(tableName, key, consistentRead);
    }

    // ─── Storage nodes ───────────────────────────────────────────────────
    if (method === 'GET' && pathname === '/nodes') {
      return await this.metadataService.getStorageNodeRegistry();
    }

    if (method === 'POST' && pathname === '/nodes') {
      const node = body as StorageNode;
      await this.metadataService.registerStorageNode(node);
      return undefined;
    }

    if (method === 'POST' && pathname === '/nodes/heartbeat') {
      const hb = body as StorageNodeHeartbeat;
      await this.metadataService.heartbeat(hb);
      return undefined;
    }

    const nodeDeleteMatch = pathname.match(/^\/nodes\/([^/]+)$/);
    if (method === 'DELETE' && nodeDeleteMatch) {
      const nodeId = decodeURIComponent(nodeDeleteMatch[1]);
      await this.metadataService.deregisterStorageNode(nodeId);
      return undefined;
    }

    // ─── Not found ───────────────────────────────────────────────────────
    throw Object.assign(new Error(`Unknown route: ${method} ${pathname}`), {
      statusCode: 404,
    });
  }

  // ─── Dead node detection ───────────────────────────────────────────────────

  private async checkDeadNodes(): Promise<void> {
    const nodes = await this.metadataService.getStorageNodeRegistry();
    const now = Date.now();
    const timeout = this.config.deadNodeTimeoutMs;

    for (const node of nodes) {
      if (node.nodeId === this.config.nodeId) continue; // Skip self
      if (node.status === 'DEAD') continue; // Already marked

      if (now - node.lastHeartbeat > timeout) {
        // Mark as dead
        await this.metadataService.registerStorageNode({
          ...node,
          status: 'DEAD',
        });
      }
    }
  }
}
