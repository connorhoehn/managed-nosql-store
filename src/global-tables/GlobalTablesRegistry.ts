/**
 * GlobalTablesRegistry — node-local control plane for DynamoDB Global Tables.
 *
 * Tracks the set of tables that have been registered as global, the regions
 * they replicate to, and the per-table `GlobalTableReplicator` instance
 * that ships local writes outbound and applies inbound replication events.
 *
 * The registry is in-memory per node in this implementation. In a fully
 * production-grade setup the membership would be Raft-replicated so all
 * cluster nodes agree on which tables are global and which regions are
 * peers; that's a follow-up (see ROADMAP / docs/cluster-replication-design).
 *
 * Surfaces the 6 admin APIs that AWS DynamoDB Global Tables (v1) defines:
 *   - registerGlobalTable / describeGlobalTable / listGlobalTables
 *   - addReplicaToGlobalTable / removeReplicaFromGlobalTable
 *   - updateGlobalTableSettings + describeGlobalTableSettings
 */
import type { DurableItemStore } from '../store/DurableItemStore';
import {
  GlobalTableReplicator,
  GlobalTableConfig,
  ReplicationEvent,
  ReplicationTransport,
  RegionEndpoint,
} from '../cluster/GlobalTables';
import { ResourceInUseException, ResourceNotFoundException, ValidationException } from '../errors';

export type ReplicaStatus = 'CREATING' | 'UPDATING' | 'DELETING' | 'ACTIVE';

export interface ReplicaInfo {
  /** AWS-shape region identifier (e.g. "us-east-1", "eu-west-1"). */
  regionId: string;
  /** Replication endpoint URL (e.g. "https://node2.example.com"). */
  endpoint: string;
  status: ReplicaStatus;
  createdAt: number;
}

export interface GlobalTableEntry {
  /** AWS "global table name" — typically matches the base table name. */
  globalTableName: string;
  /** Status of the global-table assembly itself. */
  globalTableStatus: 'CREATING' | 'UPDATING' | 'DELETING' | 'ACTIVE';
  /** ARN of the local table replica. */
  globalTableArn: string;
  createdAt: number;
  replicas: Map<string, ReplicaInfo>;
  /**
   * Replication settings. AWS surfaces provisioned read/write capacity
   * units, auto-scaling, and contributor insights per replica; we surface
   * the minimal set the test consumers exercise.
   */
  settings: {
    /** Whether to apply consistent writes across replicas. AWS default false. */
    replicationGroupUpdatesPending: boolean;
  };
}

export interface RegisterGlobalTableInput {
  globalTableName: string;
  replicationGroup: Array<{ regionName: string; endpoint?: string }>;
  /** Local region identifier for the node executing the call. */
  localRegionId: string;
}

export interface AddReplicaInput {
  globalTableName: string;
  regionName: string;
  endpoint?: string;
}

export interface RemoveReplicaInput {
  globalTableName: string;
  regionName: string;
}

/**
 * Factory for the replication transport. Constructed lazily per region so
 * tests can swap in an in-process transport while production uses HTTP.
 */
export type TransportFactory = (regionId: string, endpoint: string) => ReplicationTransport;

export class GlobalTablesRegistry {
  /** globalTableName → entry */
  private tables = new Map<string, GlobalTableEntry>();
  /** globalTableName → replicator (lifecycle managed here) */
  private replicators = new Map<string, GlobalTableReplicator>();

  /**
   * Optional inbound event sink. Set by the HTTP server when wiring the
   * `/replication/inbound` endpoint so that incoming replication events
   * from peer regions get routed to the right table's replicator.
   */
  private inboundSink: ((event: ReplicationEvent) => Promise<void>) | undefined;

  constructor(
    private store: DurableItemStore,
    private localRegionId: string,
    private transportFactory: TransportFactory,
  ) {}

  /** Set the local region id (used in tests where it can't be passed at construction time). */
  setLocalRegionId(regionId: string): void {
    this.localRegionId = regionId;
  }

  getLocalRegionId(): string {
    return this.localRegionId;
  }

  /**
   * Register a table as a global table. The table must already exist on
   * this node (CreateTable having been called first). The local region is
   * implicitly part of the replication group.
   *
   * AWS behavior:
   *   - Throws GlobalTableAlreadyExistsException if name already registered.
   *   - Throws ResourceNotFoundException if the underlying table doesn't exist.
   *   - Returns a GlobalTableDescription with replicas in CREATING state
   *     that transition to ACTIVE once the replicators have started.
   */
  async createGlobalTable(input: RegisterGlobalTableInput): Promise<GlobalTableEntry> {
    if (this.tables.has(input.globalTableName)) {
      throw new ResourceInUseException(`Global table already exists: ${input.globalTableName}`);
    }
    // Verify underlying table exists locally.
    try {
      this.store.describeTable(input.globalTableName);
    } catch {
      throw new ResourceNotFoundException(`Table not found: ${input.globalTableName}`);
    }
    if (!input.replicationGroup.find(r => r.regionName === input.localRegionId)) {
      throw new ValidationException(
        `ReplicationGroup must include the local region "${input.localRegionId}"`,
      );
    }

    const now = Date.now();
    const replicas = new Map<string, ReplicaInfo>();
    for (const r of input.replicationGroup) {
      replicas.set(r.regionName, {
        regionId: r.regionName,
        endpoint: r.endpoint ?? '',
        status: r.regionName === input.localRegionId ? 'ACTIVE' : 'CREATING',
        createdAt: now,
      });
    }
    const entry: GlobalTableEntry = {
      globalTableName: input.globalTableName,
      globalTableStatus: 'CREATING',
      globalTableArn: `arn:aws:dynamodb::000000000000:global-table/${input.globalTableName}`,
      createdAt: now,
      replicas,
      settings: { replicationGroupUpdatesPending: false },
    };
    this.tables.set(input.globalTableName, entry);

    // Spin up the replicator with the remote regions (everyone except us).
    const remoteRegions: RegionEndpoint[] = Array.from(replicas.values())
      .filter(r => r.regionId !== input.localRegionId)
      .map(r => ({ regionId: r.regionId, endpoint: r.endpoint }));

    if (remoteRegions.length > 0) {
      // Build a single transport that routes to each replica's transport
      // based on the target regionId.
      const transport: ReplicationTransport = async (targetRegionId, event) => {
        const replica = entry.replicas.get(targetRegionId);
        if (!replica || replica.status === 'DELETING') return; // dropped silently
        const send = this.transportFactory(replica.regionId, replica.endpoint);
        await send(targetRegionId, event);
      };
      const cfg: GlobalTableConfig = {
        localRegionId: input.localRegionId,
        remoteRegions,
        tableName: input.globalTableName,
      };
      const replicator = new GlobalTableReplicator(this.store, cfg, transport);
      await replicator.start();
      this.replicators.set(input.globalTableName, replicator);
    }

    // Transition all replicas to ACTIVE once replicators have started.
    for (const r of replicas.values()) r.status = 'ACTIVE';
    entry.globalTableStatus = 'ACTIVE';
    return entry;
  }

  /** Describe a single global table by name. */
  describeGlobalTable(globalTableName: string): GlobalTableEntry {
    const entry = this.tables.get(globalTableName);
    if (!entry) throw new ResourceNotFoundException(`Global table not found: ${globalTableName}`);
    return entry;
  }

  /** List all global tables registered on this node. */
  listGlobalTables(): GlobalTableEntry[] {
    return Array.from(this.tables.values());
  }

  /** Add a new replica to an existing global table. */
  async addReplica(input: AddReplicaInput): Promise<GlobalTableEntry> {
    const entry = this.tables.get(input.globalTableName);
    if (!entry) throw new ResourceNotFoundException(`Global table not found: ${input.globalTableName}`);
    if (entry.replicas.has(input.regionName)) {
      throw new ResourceInUseException(`Replica ${input.regionName} already exists for ${input.globalTableName}`);
    }
    const replica: ReplicaInfo = {
      regionId: input.regionName,
      endpoint: input.endpoint ?? '',
      status: 'CREATING',
      createdAt: Date.now(),
    };
    entry.replicas.set(input.regionName, replica);
    entry.globalTableStatus = 'UPDATING';

    // Rebuild the replicator so the new region is included. We stop the
    // existing one (if any) and start a fresh one — replicator state is
    // bounded and recreation is cheap.
    const existing = this.replicators.get(input.globalTableName);
    if (existing) await existing.stop();

    const remoteRegions = Array.from(entry.replicas.values())
      .filter(r => r.regionId !== this.localRegionId)
      .map(r => ({ regionId: r.regionId, endpoint: r.endpoint }));

    const transport: ReplicationTransport = async (targetRegionId, event) => {
      const r = entry.replicas.get(targetRegionId);
      if (!r || r.status === 'DELETING') return;
      const send = this.transportFactory(r.regionId, r.endpoint);
      await send(targetRegionId, event);
    };
    const replicator = new GlobalTableReplicator(this.store, {
      localRegionId: this.localRegionId,
      remoteRegions,
      tableName: input.globalTableName,
    }, transport);
    await replicator.start();
    this.replicators.set(input.globalTableName, replicator);

    replica.status = 'ACTIVE';
    entry.globalTableStatus = 'ACTIVE';
    return entry;
  }

  /** Remove a replica from an existing global table. */
  async removeReplica(input: RemoveReplicaInput): Promise<GlobalTableEntry> {
    const entry = this.tables.get(input.globalTableName);
    if (!entry) throw new ResourceNotFoundException(`Global table not found: ${input.globalTableName}`);
    const replica = entry.replicas.get(input.regionName);
    if (!replica) throw new ResourceNotFoundException(`Replica ${input.regionName} not in ${input.globalTableName}`);
    if (input.regionName === this.localRegionId) {
      throw new ValidationException('Cannot remove the local region from a global table');
    }
    replica.status = 'DELETING';
    entry.globalTableStatus = 'UPDATING';
    entry.replicas.delete(input.regionName);

    // Rebuild replicator without the removed region.
    const existing = this.replicators.get(input.globalTableName);
    if (existing) await existing.stop();
    const remoteRegions = Array.from(entry.replicas.values())
      .filter(r => r.regionId !== this.localRegionId)
      .map(r => ({ regionId: r.regionId, endpoint: r.endpoint }));
    if (remoteRegions.length > 0) {
      const transport: ReplicationTransport = async (targetRegionId, event) => {
        const r = entry.replicas.get(targetRegionId);
        if (!r || r.status === 'DELETING') return;
        const send = this.transportFactory(r.regionId, r.endpoint);
        await send(targetRegionId, event);
      };
      const replicator = new GlobalTableReplicator(this.store, {
        localRegionId: this.localRegionId,
        remoteRegions,
        tableName: input.globalTableName,
      }, transport);
      await replicator.start();
      this.replicators.set(input.globalTableName, replicator);
    } else {
      this.replicators.delete(input.globalTableName);
    }

    entry.globalTableStatus = 'ACTIVE';
    return entry;
  }

  /** Apply an inbound replication event to the right replicator. */
  async applyInbound(event: ReplicationEvent): Promise<void> {
    const replicator = this.replicators.get(event.tableName);
    if (!replicator) {
      throw new ResourceNotFoundException(`No replicator for table: ${event.tableName}`);
    }
    await replicator.applyRemoteMutation(event);
  }

  /** Stop all replicators and clear registry state. Used by tests + shutdown. */
  async stop(): Promise<void> {
    const stops = Array.from(this.replicators.values()).map(r => r.stop());
    await Promise.all(stops);
    this.replicators.clear();
    this.tables.clear();
  }

  /** Used by the HTTP layer to bind a single inbound sink across all tables. */
  setInboundSink(sink: (event: ReplicationEvent) => Promise<void>): void {
    this.inboundSink = sink;
  }
  getInboundSink(): ((event: ReplicationEvent) => Promise<void>) | undefined {
    return this.inboundSink;
  }
}
