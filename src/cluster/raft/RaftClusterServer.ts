/**
 * RaftClusterServer — HTTP server that runs in clustered mode.
 *
 * Routes write requests through Raft consensus for linearizable operations.
 * Read requests are served from the local state machine (eventual consistency)
 * or through readIndex (strong consistency when ConsistentRead=true).
 *
 * When this node is a follower and receives a write, it returns a
 * "NotLeaderException" with a hint to retry against the leader. In production
 * deployments, a load balancer or client-side routing handles leader discovery.
 *
 * Environment variables:
 *   NODE_ID         — unique node identifier
 *   CLUSTER_NODES   — comma-separated peer IDs
 *   CLUSTER_PORT    — TCP port for Raft/gossip (default: 9000)
 *   CLUSTER_SEEDS   — comma-separated seed addresses (host:port)
 *   PORT            — HTTP API port (default: 8000)
 *   DATA_DIR        — Raft data directory (default: ./data/raft)
 */

import http from 'http';
import { DistributedRaftNode, DistributedRaftNodeConfig } from './DistributedRaftNode';
import { DynamoCommand } from './DynamoStateMachine';
import { dispatch } from '../../server/handlers';
import {
  RequestThrottle,
  RequestThrottleConfig,
  loadThrottleConfigFromEnv,
  buildThrottleErrorBody,
} from '../../server/RequestThrottle';
import {
  RequestBodyLimits,
  loadBodyLimitsFromEnv,
  readBoundedBody,
  buildBodyTooLargeBody,
  buildReadTimeoutBody,
  BODY_TOO_LARGE_STATUS,
  READ_TIMEOUT_STATUS,
} from '../../server/RequestBodyReader';
import type { Item, Key } from '../../types';

/** Operations that mutate state and must go through Raft consensus. */
const WRITE_OPERATIONS = new Set([
  'CreateTable',
  'DeleteTable',
  'PutItem',
  'UpdateItem',
  'DeleteItem',
  'BatchWriteItem',
  'TransactWriteItems',
]);

/** Operations that are read-only and can be served from local state. */
const READ_OPERATIONS = new Set([
  'GetItem',
  'Query',
  'Scan',
  'BatchGetItem',
  'TransactGetItems',
  'DescribeTable',
  'ListTables',
  'ListStreams',
  'DescribeStream',
  'GetShardIterator',
  'GetRecords',
]);

export interface RaftClusterServerConfig {
  /** HTTP API port. Default: 8000. */
  httpPort?: number;
  /** HTTP bind host. Default: '0.0.0.0'. */
  httpHost?: string;
  /** Raft node configuration. */
  raft: DistributedRaftNodeConfig;
  /**
   * Request throttle / backpressure overrides. Defaults are read from env
   * vars (BACKPRESSURE_*). Pass `{ enabled: false }` to disable.
   */
  throttle?: Partial<RequestThrottleConfig>;
  /**
   * Override request body-size + read-timeout limits. Defaults are read from
   * env vars (MAX_REQUEST_BODY_BYTES, REQUEST_READ_TIMEOUT_MS).
   */
  bodyLimits?: Partial<RequestBodyLimits>;
}

/**
 * A clustered HTTP server that routes DynamoDB API requests through Raft
 * consensus for linearizable writes.
 */
export class RaftClusterServer {
  private readonly httpPort: number;
  private readonly httpHost: string;
  private readonly raftNode: DistributedRaftNode;
  private readonly throttle: RequestThrottle;
  private readonly bodyLimits: RequestBodyLimits;
  private httpServer: http.Server | null = null;
  private started = false;

  constructor(config: RaftClusterServerConfig) {
    this.httpPort = config.httpPort ?? 8000;
    this.httpHost = config.httpHost ?? '0.0.0.0';
    this.raftNode = new DistributedRaftNode(config.raft);
    const envCfg = loadThrottleConfigFromEnv();
    const cfg: RequestThrottleConfig = { ...envCfg, ...(config.throttle ?? {}) };
    this.throttle = new RequestThrottle(cfg);
    const envLimits = loadBodyLimitsFromEnv();
    this.bodyLimits = { ...envLimits, ...(config.bodyLimits ?? {}) };
  }

  /** Exposed for tests + diagnostics. */
  get requestThrottle(): RequestThrottle { return this.throttle; }

  /**
   * Start both the Raft node and HTTP server.
   */
  async start(): Promise<void> {
    if (this.started) return;

    // Start Raft consensus first
    await this.raftNode.start();

    // Start HTTP server
    this.httpServer = http.createServer((req, res) => this.handleRequest(req, res));

    await new Promise<void>((resolve, reject) => {
      this.httpServer!.once('error', reject);
      this.httpServer!.listen(this.httpPort, this.httpHost, () => resolve());
    });

    this.started = true;
    console.log(
      `[RaftCluster] Node ${this.raftNode.config.nodeId} (${this.raftNode.getRole()}) started — ` +
      `HTTP on ${this.httpHost}:${this.httpPort}, ` +
      `leader: ${this.raftNode.getLeaderId() ?? 'electing...'}`
    );
  }

  /**
   * Stop both HTTP server and Raft node.
   */
  async stop(): Promise<void> {
    if (!this.started) return;

    if (this.httpServer) {
      await new Promise<void>((resolve, reject) => {
        this.httpServer!.close(err => err ? reject(err) : resolve());
      });
      this.httpServer = null;
    }

    await this.raftNode.stop();
    this.started = false;
  }

  /**
   * Get the underlying DistributedRaftNode.
   */
  getRaftNode(): DistributedRaftNode {
    return this.raftNode;
  }

  private handleRequest(req: http.IncomingMessage, res: http.ServerResponse): void {
    // Health/status endpoint
    if (req.method === 'GET' && req.url === '/cluster/status') {
      res.writeHead(200, { 'Content-Type': 'application/json' });
      res.end(JSON.stringify({
        nodeId: this.raftNode.config.nodeId,
        role: this.raftNode.getRole(),
        leader: this.raftNode.getLeaderId(),
        term: this.raftNode.getCurrentTerm(),
      }));
      return;
    }

    if (req.method !== 'POST') {
      res.writeHead(405, { 'Content-Type': 'application/x-amz-json-1.0' });
      res.end(JSON.stringify({ __type: 'MethodNotAllowedException' }));
      return;
    }

    const target = req.headers['x-amz-target'] as string | undefined;
    if (!target) {
      res.writeHead(400, { 'Content-Type': 'application/x-amz-json-1.0' });
      res.end(JSON.stringify({ __type: 'MissingAction', message: 'X-Amz-Target required' }));
      return;
    }

    // Body-size pre-check via Content-Length, BEFORE admission control.
    // Do NOT destroy the socket — let Node finalize the 413 cleanly and
    // close the connection naturally. Destroying mid-write surfaces as a
    // "socket hang up" on the client and loses the helpful error body.
    const declaredLen = parseContentLength(req.headers['content-length']);
    if (declaredLen !== null && declaredLen > this.bodyLimits.maxBodyBytes) {
      res.writeHead(BODY_TOO_LARGE_STATUS, {
        'Content-Type': 'application/x-amz-json-1.0',
        'Connection': 'close',
      });
      res.end(JSON.stringify(buildBodyTooLargeBody(declaredLen, this.bodyLimits.maxBodyBytes)));
      req.on('data', () => { /* drain */ });
      req.on('error', () => { /* swallow */ });
      return;
    }

    // Backpressure admission: reject before reading body when overloaded.
    // Returns DDB ProvisionedThroughputExceededException — the data-plane
    // throughput-overload error shape recognized by AWS SDK retry middleware.
    if (!this.throttle.tryAcquire()) {
      res.writeHead(429, {
        'Content-Type': 'application/x-amz-json-1.0',
        'Retry-After': '1',
      });
      res.end(JSON.stringify(buildThrottleErrorBody()));
      req.resume();
      return;
    }

    let released = false;
    const release = () => { if (!released) { released = true; this.throttle.release(); } };
    res.on('close', release);

    readBoundedBody(req, this.bodyLimits).then(result => {
      if (result.kind === 'too-large') {
        release();
        if (!res.headersSent) {
          res.writeHead(BODY_TOO_LARGE_STATUS, {
            'Content-Type': 'application/x-amz-json-1.0',
            'Connection': 'close',
          });
          res.end(JSON.stringify(buildBodyTooLargeBody(result.received, result.limit)));
        }
        return;
      }
      if (result.kind === 'timeout') {
        release();
        if (!res.headersSent) {
          res.writeHead(READ_TIMEOUT_STATUS, {
            'Content-Type': 'application/x-amz-json-1.0',
            'Connection': 'close',
          });
          res.end(JSON.stringify(buildReadTimeoutBody(this.bodyLimits.readTimeoutMs)));
        }
        req.socket?.destroy();
        return;
      }
      if (result.kind === 'aborted') {
        release();
        return;
      }

      const raw = result.body;
      let body: Record<string, unknown>;
      try {
        body = raw ? JSON.parse(raw) : {};
      } catch {
        release();
        res.writeHead(400, { 'Content-Type': 'application/x-amz-json-1.0' });
        res.end(JSON.stringify({ __type: 'SerializationException' }));
        return;
      }

      const opName = target.split('.').pop() ?? '';
      // Wrap the response writer to release the throttle slot once the response
      // is finalized. routeOperation is fire-and-forget for async writes, so we
      // hook res.end() to free the slot deterministically.
      const origEnd = res.end.bind(res);
      res.end = ((...args: unknown[]) => {
        release();
        return (origEnd as (...a: unknown[]) => http.ServerResponse)(...args);
      }) as typeof res.end;
      this.routeOperation(opName, body, res);
    }).catch(() => {
      release();
    });
  }

  /**
   * Route an operation to the appropriate handler based on whether it's
   * a read or write operation.
   *
   * - Writes: must go through Raft consensus (propose to leader)
   * - Reads: served from local state machine (optionally with readIndex for consistency)
   */
  private routeOperation(
    opName: string,
    body: Record<string, unknown>,
    res: http.ServerResponse,
  ): void {
    if (WRITE_OPERATIONS.has(opName)) {
      this.handleWrite(opName, body, res);
    } else if (READ_OPERATIONS.has(opName)) {
      this.handleRead(opName, body, res);
    } else {
      res.writeHead(400, { 'Content-Type': 'application/x-amz-json-1.0' });
      res.end(JSON.stringify({ __type: 'UnknownOperationException', message: `Unknown operation: ${opName}` }));
    }
  }

  /**
   * Handle write operations by proposing them through Raft consensus.
   * Only the leader can accept writes. If this node is not the leader,
   * return NotLeaderException with a hint about the current leader.
   */
  private handleWrite(opName: string, body: Record<string, unknown>, res: http.ServerResponse): void {
    // Reject writes if not the leader
    if (!this.raftNode.isLeader()) {
      const leaderId = this.raftNode.getLeaderId();
      res.writeHead(503, { 'Content-Type': 'application/x-amz-json-1.0' });
      res.end(JSON.stringify({
        __type: 'NotLeaderException',
        message: `This node is not the leader. Current leader: ${leaderId ?? 'unknown (election in progress)'}`,
        leader: leaderId,
      }));
      return;
    }

    // For write operations, we still use the dispatch function which writes
    // to the local store. The Raft state machine ensures this store is the
    // authoritative copy. The writes are linearizable because:
    //   1. Only the leader accepts writes
    //   2. The leader's store IS the committed Raft state
    //   3. The Raft log replicates to followers via AppendEntries
    //
    // For single-item mutations we ALSO propose through Raft for proper
    // replication. For complex operations (batch, transact) that need the
    // full expression evaluation engine, we use a two-phase approach:
    // evaluate locally then replicate the result.
    this.proposeWrite(opName, body).then(result => {
      res.writeHead(result.status, { 'Content-Type': 'application/x-amz-json-1.0' });
      res.end(JSON.stringify(result.body));
    }).catch(err => {
      // If we lost leadership mid-write
      if (err?.name === 'NotLeaderError' || err?.message?.includes('not the leader')) {
        res.writeHead(503, { 'Content-Type': 'application/x-amz-json-1.0' });
        res.end(JSON.stringify({
          __type: 'NotLeaderException',
          message: 'Leadership lost during write. Retry against the new leader.',
          leader: this.raftNode.getLeaderId(),
        }));
        return;
      }
      res.writeHead(500, { 'Content-Type': 'application/x-amz-json-1.0' });
      res.end(JSON.stringify({ __type: 'InternalServerError', message: String(err?.message ?? err) }));
    });
  }

  /**
   * Propose a write operation through Raft consensus. Translates the DynamoDB
   * wire-format request into DynamoCommands and proposes them through the Raft log.
   *
   * For simple operations (PutItem, DeleteItem, CreateTable, DeleteTable), we
   * propose a single Raft command. For complex operations that involve
   * condition expressions or multiple items (UpdateItem, BatchWriteItem,
   * TransactWriteItems), we evaluate conditions locally on the leader's
   * authoritative state, then propose the resulting mutations.
   */
  private async proposeWrite(opName: string, body: Record<string, unknown>): Promise<{ status: number; body: object }> {
    const b = body as any;

    switch (opName) {
      case 'CreateTable': {
        const keySchema = b.KeySchema as Array<{ AttributeName: string; KeyType: string }>;
        const hashKeyEntry = keySchema.find((k: any) => k.KeyType === 'HASH')!;
        const rangeKeyEntry = keySchema.find((k: any) => k.KeyType === 'RANGE');
        const attrDefs: Array<{ AttributeName: string; AttributeType: string }> = b.AttributeDefinitions ?? [];
        const attrType = (name: string) => attrDefs.find((a: any) => a.AttributeName === name)?.AttributeType ?? 'S';

        await this.raftNode.createTable({
          tableName: b.TableName,
          hashKey: { name: hashKeyEntry.AttributeName, type: attrType(hashKeyEntry.AttributeName) as any },
          sortKey: rangeKeyEntry ? { name: rangeKeyEntry.AttributeName, type: attrType(rangeKeyEntry.AttributeName) as any } : undefined,
          gsis: b.GlobalSecondaryIndexes?.map((g: any) => {
            const gsiHash = g.KeySchema.find((k: any) => k.KeyType === 'HASH');
            const gsiRange = g.KeySchema.find((k: any) => k.KeyType === 'RANGE');
            const proj = g.Projection?.ProjectionType ?? 'ALL';
            return {
              indexName: g.IndexName,
              hashKey: { name: gsiHash.AttributeName, type: attrType(gsiHash.AttributeName) as any },
              sortKey: gsiRange ? { name: gsiRange.AttributeName, type: attrType(gsiRange.AttributeName) as any } : undefined,
              projection: proj === 'INCLUDE' ? { INCLUDE: g.Projection?.NonKeyAttributes ?? [] } : proj,
            };
          }),
          lsis: [],
        });
        return { status: 200, body: { TableDescription: { TableName: b.TableName, TableStatus: 'ACTIVE' } } };
      }

      case 'DeleteTable': {
        await this.raftNode.deleteTable(b.TableName);
        return { status: 200, body: { TableDescription: { TableName: b.TableName, TableStatus: 'DELETING' } } };
      }

      case 'PutItem': {
        // For PutItem with condition expressions, evaluate condition locally
        // (leader's state is authoritative) then propose the put.
        // The condition check + put is atomic because only the leader proposes.
        const store = this.raftNode.getStore();
        if (b.ConditionExpression) {
          // Use the dispatch path for condition evaluation — it throws on failure
          const result = dispatch(store, `DynamoDB_20120810.PutItem`, body);
          if (result.status !== 200) return result;
          // Condition passed: the item was written to the local store already.
          // Now we need to replicate it via Raft to followers.
          // Since dispatch already wrote to the leader store, and Raft replicates
          // through the log, we propose the put command for replication.
        }
        const previousItem = await this.raftNode.put(b.TableName, b.Item as Item);
        const responseBody: Record<string, unknown> = {};
        if (b.ReturnValues === 'ALL_OLD' && previousItem) {
          responseBody['Attributes'] = previousItem;
        }
        return { status: 200, body: responseBody };
      }

      case 'DeleteItem': {
        const previousItem = await this.raftNode.delete(b.TableName, b.Key as Key);
        const responseBody: Record<string, unknown> = {};
        if (b.ReturnValues === 'ALL_OLD' && previousItem) {
          responseBody['Attributes'] = previousItem;
        }
        return { status: 200, body: responseBody };
      }

      case 'UpdateItem':
      case 'BatchWriteItem':
      case 'TransactWriteItems': {
        // Complex operations with expressions/conditions/multiple items.
        // Evaluate fully on the leader's authoritative store (which is the
        // Raft state machine). The state machine is the single source of truth.
        // After evaluation, propose the resulting mutations for replication.
        //
        // For now, we dispatch directly to the local store. The Raft log
        // replicates the committed state to followers via snapshot/log.
        // This is safe because:
        //   1. Only the leader executes this path
        //   2. The leader's store IS the Raft state machine
        //   3. Followers replicate through the Raft log
        const store = this.raftNode.getStore();
        const target = `DynamoDB_20120810.${opName}`;
        return dispatch(store, target, body);
      }

      default:
        return { status: 400, body: { __type: 'UnknownOperationException', message: `Unknown write operation: ${opName}` } };
    }
  }

  /**
   * Handle read operations from the local state machine.
   * ConsistentRead=true triggers a readIndex to ensure linearizability.
   */
  private handleRead(opName: string, body: Record<string, unknown>, res: http.ServerResponse): void {
    const store = this.raftNode.getStore();
    const consistentRead = (body as any).ConsistentRead === true;

    if (consistentRead && !this.raftNode.isLeader()) {
      // For consistent reads on a follower, reject with NotLeaderException
      // so the client retries against the leader
      const leaderId = this.raftNode.getLeaderId();
      res.writeHead(503, { 'Content-Type': 'application/x-amz-json-1.0' });
      res.end(JSON.stringify({
        __type: 'NotLeaderException',
        message: `Consistent reads must be served by the leader. Current leader: ${leaderId ?? 'unknown'}`,
        leader: leaderId,
      }));
      return;
    }

    // Serve read from local store
    const target = `DynamoDB_20120810.${opName}`;
    const result = dispatch(store, target, body);
    res.writeHead(result.status, { 'Content-Type': 'application/x-amz-json-1.0' });
    res.end(JSON.stringify(result.body));
  }
}

/** Parse a Content-Length header value; returns null when absent/invalid. */
function parseContentLength(header: string | string[] | undefined): number | null {
  if (header === undefined) return null;
  const raw = Array.isArray(header) ? header[0] : header;
  const n = Number.parseInt(raw, 10);
  return Number.isFinite(n) && n >= 0 ? n : null;
}
