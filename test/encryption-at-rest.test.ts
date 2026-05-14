/**
 * Encryption-at-rest tests.
 *
 * Verifies that SnapshotManager + BackupsRegistry correctly encrypt/decrypt
 * snapshot files on disk when an EncryptionProvider is supplied.
 *
 * All cryptographic operations go through distributed-core's
 * AesGcmEncryptionProvider — no node:crypto imports in this file.
 *
 * Test matrix:
 *   1. With encryption: CreateBackup writes an opaque (non-JSON) file on disk;
 *      RestoreFromBackup still restores the correct data.
 *   2. Tampered ciphertext: a single byte flip on the snapshot file causes
 *      RestoreTableFromBackup to fail with a clean error.
 *   3. Key rotation: encrypted snapshots from key-v1 fail to decrypt with key-v2.
 *   4. Encryption disabled: existing plain gzip snapshots remain readable
 *      (no regression for legacy files).
 *   5. Cross-node replication path: encrypted bytes ship via readSnapshotBytes /
 *      writeSnapshotBytes unchanged; a second node with the same key decrypts
 *      successfully via restoreSnapshot.
 */

import { describe, it, expect, beforeEach, afterEach } from 'vitest';
import * as fsSync from 'fs';
import * as path from 'path';
import * as os from 'os';
import * as zlib from 'zlib';
import { createEncryptionProvider } from 'distributed-core';
import { SnapshotManager } from '../src/backup/SnapshotManager';
import { BackupsRegistry } from '../src/backup/BackupsRegistry';
import { ItemStore } from '../src/store/ItemStore';
import { createTable } from '../src/operations/create-table';
import { putItem } from '../src/operations/put-item';

// ─── Helpers ─────────────────────────────────────────────────────────────────

function makeTmpDir(prefix: string): string {
  return fsSync.mkdtempSync(path.join(os.tmpdir(), prefix));
}

function makeStore(): ItemStore {
  return new ItemStore();
}

function seedStore(store: ItemStore, tableName: string, n = 3): void {
  createTable(store, { tableName, hashKey: { name: 'id', type: 'S' } });
  for (let i = 0; i < n; i++) {
    putItem(store, {
      tableName,
      item: { id: { S: `key-${i}` }, val: { S: `value-${i}` } },
    });
  }
}

// ─── 1. Round-trip with encryption enabled ────────────────────────────────────

describe('encryption-at-rest: round-trip', () => {
  let tmpDir: string;

  beforeEach(() => {
    tmpDir = makeTmpDir('enc-rt-');
  });

  afterEach(() => {
    fsSync.rmSync(tmpDir, { recursive: true, force: true });
  });

  it('encrypted snapshot file is NOT valid JSON (opaque bytes on disk)', () => {
    const provider = createEncryptionProvider({ key: 'test-passphrase-abc', keyId: 'test-v1' })!;
    const store = makeStore();
    seedStore(store, 'widgets', 5);

    const snapMgr = new SnapshotManager({ backupDir: tmpDir }, provider);
    const meta = snapMgr.createSnapshot(store);

    // Locate the snapshot file on disk (.json.gz expected since compression is default)
    const snapshotPath = path.join(tmpDir, `${meta.snapshotId}.json.gz`);
    expect(fsSync.existsSync(snapshotPath)).toBe(true);

    const onDiskBytes = fsSync.readFileSync(snapshotPath);

    // Must NOT be valid gzip (the encryption envelope wraps the gzip output)
    expect(() => zlib.gunzipSync(onDiskBytes)).toThrow();

    // Must NOT be valid JSON
    expect(() => JSON.parse(onDiskBytes.toString('utf8'))).toThrow();
  });

  it('RestoreSnapshot returns original data after encrypt-write + decrypt-read', () => {
    const provider = createEncryptionProvider({ key: 'stable-key-for-rt', keyId: 'rt-key' })!;
    const store = makeStore();
    seedStore(store, 'orders', 4);

    const snapMgr = new SnapshotManager({ backupDir: tmpDir }, provider);
    const meta = snapMgr.createSnapshot(store);

    const data = snapMgr.restoreSnapshot(meta.snapshotId);
    expect(data.tables).toHaveLength(1);
    expect(data.tables[0].tableName).toBe('orders');
    expect(data.tables[0].items).toHaveLength(4);
  });

  it('BackupsRegistry CreateBackup + RestoreTableFromBackup round-trips with encryption', () => {
    const provider = createEncryptionProvider({ key: 'backup-registry-key', keyId: 'bkp-v1' })!;
    const store = makeStore();
    seedStore(store, 'users', 3);

    const snapMgr = new SnapshotManager({ backupDir: tmpDir }, provider);
    const registry = new BackupsRegistry(store, snapMgr);

    // CreateBackup
    const record = registry.createBackup({ tableName: 'users', backupName: 'test-backup' });
    expect(record.status).toBe('AVAILABLE');

    // Verify snapshot data is readable via restoreSnapshot (encryption round-trip)
    const data = snapMgr.restoreSnapshot(record.snapshotId);
    expect(data.tables[0].tableName).toBe('users');
    expect(data.tables[0].items).toHaveLength(3);

    // RestoreTableFromBackup: creates a new table in the same store
    registry.restoreFromBackup({
      backupArn: record.backupArn,
      targetTableName: 'users-restored',
    });
    const restoredItems = store.scan('users-restored');
    expect(restoredItems).toHaveLength(3);
  });
});

// ─── 2. Tampered ciphertext ────────────────────────────────────────────────────

describe('encryption-at-rest: tamper detection', () => {
  let tmpDir: string;

  beforeEach(() => {
    tmpDir = makeTmpDir('enc-tamper-');
  });

  afterEach(() => {
    fsSync.rmSync(tmpDir, { recursive: true, force: true });
  });

  it('restoreSnapshot throws when ciphertext is tampered', () => {
    const provider = createEncryptionProvider({ key: 'tamper-test-key', keyId: 'tamper-v1' })!;
    const store = makeStore();
    seedStore(store, 'items', 2);

    const snapMgr = new SnapshotManager({ backupDir: tmpDir }, provider);
    const meta = snapMgr.createSnapshot(store);

    // Locate the snapshot file and tamper with one byte
    const snapshotPath = path.join(tmpDir, `${meta.snapshotId}.json.gz`);
    const raw = fsSync.readFileSync(snapshotPath);
    const tampered = Buffer.from(raw);
    tampered[tampered.length - 1] ^= 0x01; // flip last byte
    fsSync.writeFileSync(snapshotPath, tampered);

    // restoreSnapshot must throw (GCM auth tag fails)
    expect(() => snapMgr.restoreSnapshot(meta.snapshotId)).toThrow();
  });

  it('restoreSnapshot throws with clean error message when auth tag fails', () => {
    const provider = createEncryptionProvider({ key: 'err-message-key', keyId: 'err-v1' })!;
    const store = makeStore();
    seedStore(store, 'products', 1);

    const snapMgr = new SnapshotManager({ backupDir: tmpDir }, provider);
    const meta = snapMgr.createSnapshot(store);

    const snapshotPath = path.join(tmpDir, `${meta.snapshotId}.json.gz`);
    const raw = fsSync.readFileSync(snapshotPath);
    const tampered = Buffer.from(raw);
    // Flip a byte in the middle of the ciphertext (well past the header)
    const mid = Math.floor(tampered.length / 2);
    tampered[mid] ^= 0xff;
    fsSync.writeFileSync(snapshotPath, tampered);

    try {
      snapMgr.restoreSnapshot(meta.snapshotId);
      expect.fail('Should have thrown');
    } catch (err: unknown) {
      // Should be a proper Error, not a crash
      expect(err).toBeInstanceOf(Error);
    }
  });
});

// ─── 3. Key rotation: old key fails ───────────────────────────────────────────

describe('encryption-at-rest: key rotation', () => {
  let tmpDir: string;

  beforeEach(() => {
    tmpDir = makeTmpDir('enc-rotation-');
  });

  afterEach(() => {
    fsSync.rmSync(tmpDir, { recursive: true, force: true });
  });

  it('encrypted snapshot from key-v1 fails to decrypt with key-v2', () => {
    const providerV1 = createEncryptionProvider({ key: 'key-version-one', keyId: 'mns-v1' })!;
    const providerV2 = createEncryptionProvider({ key: 'key-version-two', keyId: 'mns-v2' })!;

    const store = makeStore();
    seedStore(store, 'sessions', 2);

    // Write snapshot with v1
    const snapMgrV1 = new SnapshotManager({ backupDir: tmpDir }, providerV1);
    const meta = snapMgrV1.createSnapshot(store);

    // Try to read with v2 — must fail because keyId in envelope is 'mns-v1'
    const snapMgrV2 = new SnapshotManager({ backupDir: tmpDir }, providerV2);
    expect(() => snapMgrV2.restoreSnapshot(meta.snapshotId)).toThrow();
  });

  it('new snapshots use the new key after rotation', () => {
    const providerV2 = createEncryptionProvider({ key: 'rotated-key', keyId: 'mns-v2' })!;

    const store = makeStore();
    seedStore(store, 'events', 3);

    // Write + read new snapshot with v2 key
    const snapMgr = new SnapshotManager({ backupDir: tmpDir }, providerV2);
    const meta = snapMgr.createSnapshot(store);
    const data = snapMgr.restoreSnapshot(meta.snapshotId);

    expect(data.tables[0].items).toHaveLength(3);
  });

  it('same passphrase → same key (HKDF stable) → can read across process restarts', () => {
    const passphrase = 'stable-passphrase-same-every-restart';
    const keyId = 'mns-v1';

    const store = makeStore();
    seedStore(store, 'cache', 2);

    // "Process 1": write
    const p1 = createEncryptionProvider({ key: passphrase, keyId })!;
    const snapMgr1 = new SnapshotManager({ backupDir: tmpDir }, p1);
    const meta = snapMgr1.createSnapshot(store);

    // "Process 2": re-derive same provider (same passphrase + keyId)
    const p2 = createEncryptionProvider({ key: passphrase, keyId })!;
    const snapMgr2 = new SnapshotManager({ backupDir: tmpDir }, p2);
    const data = snapMgr2.restoreSnapshot(meta.snapshotId);
    expect(data.tables[0].items).toHaveLength(2);
  });
});

// ─── 4. Legacy unencrypted files remain readable ──────────────────────────────

describe('encryption-at-rest: legacy file compatibility', () => {
  let tmpDir: string;

  beforeEach(() => {
    tmpDir = makeTmpDir('enc-legacy-');
  });

  afterEach(() => {
    fsSync.rmSync(tmpDir, { recursive: true, force: true });
  });

  it('legacy .json.gz (plain gzip) file is readable when encryption is disabled', () => {
    const store = makeStore();
    seedStore(store, 'legacy', 3);

    // Write without encryption (legacy mode)
    const snapMgrNoEnc = new SnapshotManager({ backupDir: tmpDir });
    const meta = snapMgrNoEnc.createSnapshot(store);

    // Verify it's real gzip (not encrypted)
    const snapshotPath = path.join(tmpDir, `${meta.snapshotId}.json.gz`);
    const onDisk = fsSync.readFileSync(snapshotPath);
    expect(() => zlib.gunzipSync(onDisk)).not.toThrow(); // it's real gzip

    // Read back without encryption — must succeed
    const data = snapMgrNoEnc.restoreSnapshot(meta.snapshotId);
    expect(data.tables[0].items).toHaveLength(3);
  });

  it('legacy .json (plain JSON) file is readable when encryption is disabled', () => {
    const store = makeStore();
    seedStore(store, 'legacy-json', 2);

    // Simulate a legacy uncompressed snapshot
    const originalEnv = process.env['SNAPSHOT_COMPRESSION_DISABLED'];
    process.env['SNAPSHOT_COMPRESSION_DISABLED'] = '1';
    try {
      const snapMgrNoEnc = new SnapshotManager({ backupDir: tmpDir });
      const meta = snapMgrNoEnc.createSnapshot(store);

      // Verify it's valid JSON on disk
      const snapshotPath = path.join(tmpDir, `${meta.snapshotId}.json`);
      const onDisk = fsSync.readFileSync(snapshotPath, 'utf8');
      expect(() => JSON.parse(onDisk)).not.toThrow();

      // Read back — must succeed
      const data = snapMgrNoEnc.restoreSnapshot(meta.snapshotId);
      expect(data.tables[0].items).toHaveLength(2);
    } finally {
      if (originalEnv === undefined) {
        delete process.env['SNAPSHOT_COMPRESSION_DISABLED'];
      } else {
        process.env['SNAPSHOT_COMPRESSION_DISABLED'] = originalEnv;
      }
    }
  });

  it('reading an unencrypted file with an encryption provider fails gracefully', () => {
    const store = makeStore();
    seedStore(store, 'legacy2', 2);

    // Write without encryption
    const snapMgrNoEnc = new SnapshotManager({ backupDir: tmpDir });
    const meta = snapMgrNoEnc.createSnapshot(store);

    // Try to read with an encryption provider — should throw because the
    // gzip bytes don't parse as an encryption envelope
    const provider = createEncryptionProvider({ key: 'new-key', keyId: 'mns-v1' })!;
    const snapMgrEnc = new SnapshotManager({ backupDir: tmpDir }, provider);
    expect(() => snapMgrEnc.restoreSnapshot(meta.snapshotId)).toThrow();
  });
});

// ─── 5. Cross-node replication path ──────────────────────────────────────────

describe('encryption-at-rest: cross-node replication', () => {
  let nodeADir: string;
  let nodeBDir: string;

  beforeEach(() => {
    nodeADir = makeTmpDir('enc-nodeA-');
    nodeBDir = makeTmpDir('enc-nodeB-');
  });

  afterEach(() => {
    fsSync.rmSync(nodeADir, { recursive: true, force: true });
    fsSync.rmSync(nodeBDir, { recursive: true, force: true });
  });

  it('encrypted bytes from readSnapshotBytes decrypt correctly on the receiving node', () => {
    // Both nodes share the same passphrase (same key, same keyId)
    const sharedPassphrase = 'cluster-shared-secret';
    const keyId = 'mns-v1';

    const providerA = createEncryptionProvider({ key: sharedPassphrase, keyId })!;
    const providerB = createEncryptionProvider({ key: sharedPassphrase, keyId })!;

    // Node A writes a snapshot
    const storeA = makeStore();
    seedStore(storeA, 'accounts', 4);

    const snapMgrA = new SnapshotManager({ backupDir: nodeADir }, providerA);
    const meta = snapMgrA.createSnapshot(storeA);

    // Node A streams encrypted bytes (via readSnapshotBytes — no decryption, raw bytes)
    const wireBytes = snapMgrA.readSnapshotBytes(meta.snapshotId);

    // The wire bytes are NOT valid gzip (they're the encrypted envelope)
    expect(() => zlib.gunzipSync(wireBytes)).toThrow();

    // Node B receives and writes the bytes as-is
    const snapMgrB = new SnapshotManager({ backupDir: nodeBDir }, providerB);
    snapMgrB.writeSnapshotBytes(meta.snapshotId, wireBytes);

    // Also write the metadata (normally sent by the leader separately)
    const metaPath = path.join(nodeADir, `${meta.snapshotId}.meta.json`);
    const metaBytes = fsSync.readFileSync(metaPath);
    fsSync.writeFileSync(path.join(nodeBDir, `${meta.snapshotId}.meta.json`), metaBytes);

    // Node B decrypts and restores — must succeed with the shared key
    const restored = snapMgrB.restoreSnapshot(meta.snapshotId);
    expect(restored.tables[0].tableName).toBe('accounts');
    expect(restored.tables[0].items).toHaveLength(4);
  });

  it('encrypted bytes from node A fail to decrypt on node B with a different key', () => {
    const providerA = createEncryptionProvider({ key: 'key-for-node-a', keyId: 'mns-v1' })!;
    const providerB = createEncryptionProvider({ key: 'different-key-node-b', keyId: 'mns-v1' })!;

    const storeA = makeStore();
    seedStore(storeA, 'tokens', 2);

    const snapMgrA = new SnapshotManager({ backupDir: nodeADir }, providerA);
    const meta = snapMgrA.createSnapshot(storeA);

    // Ship bytes to node B
    const wireBytes = snapMgrA.readSnapshotBytes(meta.snapshotId);
    const snapMgrB = new SnapshotManager({ backupDir: nodeBDir }, providerB);
    snapMgrB.writeSnapshotBytes(meta.snapshotId, wireBytes);

    // Node B has a different key → decryption fails
    expect(() => snapMgrB.restoreSnapshot(meta.snapshotId)).toThrow();
  });
});
