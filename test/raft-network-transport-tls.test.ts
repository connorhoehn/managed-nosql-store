/**
 * Tests for cluster TLS env-var wiring through `buildTcpTransportConfig`
 * and `loadTlsOptionsFromEnv`. Closes audit C-2 on the consumer side now
 * that distributed-core's `ClusterTransportConfig` accepts a `tls?:` field
 * (commit 06bb9f4 / hub#350 / #353).
 *
 * The full TLS handshake against a live distributed-core TCPAdapter is
 * exercised in distributed-core's own test suite. Here we cover the
 * consumer surface: env-var parsing, partial-config validation, file I/O,
 * and forwarding into the `ClusterTransportConfig`.
 */

import { describe, it, expect, beforeAll, afterAll } from 'vitest';
import * as fs from 'fs';
import * as os from 'os';
import * as path from 'path';
import {
  buildTcpTransportConfig,
  insecureClusterFromEnv,
  loadTlsOptionsFromEnv,
} from '../src/cluster/raft/RaftNetworkTransport';
import { RaftClusterServer } from '../src/cluster/raft/RaftClusterServer';

// Self-signed PEMs (valid PEM structure; not a real cert chain — the env
// loader only reads file contents and forwards them to distributed-core,
// which forwards to node:tls. We never actually open a socket here.)
const FAKE_CERT = `-----BEGIN CERTIFICATE-----
MIIB/zCCAaWgAwIBAgIUFAKETESTCERTIFICATE0000000000000000wDQYJKoZI
-----END CERTIFICATE-----
`;
const FAKE_KEY = `-----BEGIN PRIVATE KEY-----
MIIEvgIBADANBgkqhkiG9w0BAQEFAASCBKgwggSkAgEAAoIBAQDFAKETESTKEY00
-----END PRIVATE KEY-----
`;
const FAKE_CA = `-----BEGIN CERTIFICATE-----
MIIB/zCCAaWgAwIBAgIUFAKETESTCAROOTBUNDLE000000000000000wDQYJKoZI
-----END CERTIFICATE-----
`;

let tmpDir: string;
let certPath: string;
let keyPath: string;
let caPath: string;

beforeAll(() => {
  tmpDir = fs.mkdtempSync(path.join(os.tmpdir(), 'cluster-tls-'));
  certPath = path.join(tmpDir, 'cert.pem');
  keyPath = path.join(tmpDir, 'key.pem');
  caPath = path.join(tmpDir, 'ca.pem');
  fs.writeFileSync(certPath, FAKE_CERT);
  fs.writeFileSync(keyPath, FAKE_KEY);
  fs.writeFileSync(caPath, FAKE_CA);
});

afterAll(() => {
  fs.rmSync(tmpDir, { recursive: true, force: true });
});

describe('cluster TLS env wiring', () => {
  it('returns undefined when no CLUSTER_TLS_* env vars are set', () => {
    const tls = loadTlsOptionsFromEnv({});
    expect(tls).toBeUndefined();
  });

  it('reads cert + key from env-pointed files', () => {
    const tls = loadTlsOptionsFromEnv({
      CLUSTER_TLS_CERT: certPath,
      CLUSTER_TLS_KEY: keyPath,
    });
    expect(tls).toBeDefined();
    expect(tls!.cert.toString()).toBe(FAKE_CERT);
    expect(tls!.key.toString()).toBe(FAKE_KEY);
    expect(tls!.ca).toBeUndefined();
    expect(tls!.rejectUnauthorized).toBeUndefined();
  });

  it('includes CA bundle when CLUSTER_TLS_CA is set (mTLS path)', () => {
    const tls = loadTlsOptionsFromEnv({
      CLUSTER_TLS_CERT: certPath,
      CLUSTER_TLS_KEY: keyPath,
      CLUSTER_TLS_CA: caPath,
    });
    expect(tls!.ca).toBeDefined();
    expect((tls!.ca as Buffer).toString()).toBe(FAKE_CA);
  });

  it('maps CLUSTER_TLS_REQUIRE_CLIENT_AUTH=false to rejectUnauthorized=false', () => {
    const tls = loadTlsOptionsFromEnv({
      CLUSTER_TLS_CERT: certPath,
      CLUSTER_TLS_KEY: keyPath,
      CLUSTER_TLS_REQUIRE_CLIENT_AUTH: 'false',
    });
    expect(tls!.rejectUnauthorized).toBe(false);
  });

  it('maps CLUSTER_TLS_REQUIRE_CLIENT_AUTH=true to rejectUnauthorized=true (default semantics)', () => {
    const tls = loadTlsOptionsFromEnv({
      CLUSTER_TLS_CERT: certPath,
      CLUSTER_TLS_KEY: keyPath,
      CLUSTER_TLS_REQUIRE_CLIENT_AUTH: 'true',
    });
    expect(tls!.rejectUnauthorized).toBe(true);
  });

  it('throws when CERT is set without KEY (partial config = deploy bug)', () => {
    expect(() =>
      loadTlsOptionsFromEnv({ CLUSTER_TLS_CERT: certPath }),
    ).toThrow(/both be set/);
  });

  it('throws when KEY is set without CERT', () => {
    expect(() =>
      loadTlsOptionsFromEnv({ CLUSTER_TLS_KEY: keyPath }),
    ).toThrow(/both be set/);
  });
});

describe('buildTcpTransportConfig TLS forwarding', () => {
  it('refuses plaintext between nodes unless insecure is set', () => {
    expect(() => buildTcpTransportConfig({
      port: 9000,
      announceAddress: '10.0.0.1',
      seedNodes: ['10.0.0.2:9000'],
    })).toThrow(/must use TLS.*MNS_INSECURE_CLUSTER=true/);

    const cfg = buildTcpTransportConfig({
      port: 9000,
      announceAddress: '10.0.0.1',
      seedNodes: ['10.0.0.2:9000'],
      insecure: true,
    });
    expect(cfg.type).toBe('tcp');
    expect(cfg.tls).toBeUndefined();
    expect(cfg.address).toBe('0.0.0.0');
  });

  it('requires a CA and peer verification for TLS between nodes', () => {
    const base = { port: 9000, announceAddress: '10.0.0.1', seedNodes: ['10.0.0.2:9000'] };
    expect(() => buildTcpTransportConfig({ ...base, tls: { cert: FAKE_CERT, key: FAKE_KEY } }))
      .toThrow(/CLUSTER_TLS_CA/);
    expect(() => buildTcpTransportConfig({
      ...base,
      tls: { cert: FAKE_CERT, key: FAKE_KEY, ca: FAKE_CA, rejectUnauthorized: false },
    })).toThrow(/only allowed together with MNS_INSECURE_CLUSTER=true/);
    // The insecure flag permits the relaxed forms.
    expect(buildTcpTransportConfig({
      ...base,
      insecure: true,
      tls: { cert: FAKE_CERT, key: FAKE_KEY, rejectUnauthorized: false },
    }).tls).toBeDefined();
  });

  it('a single voter with no seeds needs no TLS and binds loopback', () => {
    const cfg = buildTcpTransportConfig({ port: 9000, announceAddress: '127.0.0.1', seedNodes: [] });
    expect(cfg.tls).toBeUndefined();
    expect(cfg.address).toBe('127.0.0.1');
  });

  it('reads MNS_INSECURE_CLUSTER as an explicit opt-in', () => {
    expect(insecureClusterFromEnv({})).toBe(false);
    expect(insecureClusterFromEnv({ MNS_INSECURE_CLUSTER: 'false' })).toBe(false);
    expect(insecureClusterFromEnv({ MNS_INSECURE_CLUSTER: 'true' })).toBe(true);
    expect(insecureClusterFromEnv({ MNS_INSECURE_CLUSTER: '1' })).toBe(true);
  });

  it('a cluster node with peers and no TLS refuses to start before binding', async () => {
    const saved = process.env['MNS_INSECURE_CLUSTER'];
    delete process.env['MNS_INSECURE_CLUSTER'];
    try {
      const server = new RaftClusterServer({
        httpPort: 0,
        httpHost: '127.0.0.1',
        adminToken: 'tok',
        raft: {
          nodeId: 'tls-0',
          peers: ['tls-1', 'tls-2'],
          seedNodes: ['127.0.0.1:1', '127.0.0.1:2'],
          clusterPort: 0,
          dataDir: path.join(tmpDir, 'never-used'),
        },
      });
      await expect(server.start()).rejects.toThrow(/Raft traffic between nodes must use TLS/);
      expect(server.httpServer).toBeFalsy();
    } finally {
      if (saved !== undefined) process.env['MNS_INSECURE_CLUSTER'] = saved;
    }
  });

  it('forwards opts.tls into the ClusterTransportConfig.tls field', () => {
    const cfg = buildTcpTransportConfig({
      port: 9000,
      announceAddress: '10.0.0.1',
      seedNodes: ['10.0.0.2:9000'],
      tls: {
        cert: FAKE_CERT,
        key: FAKE_KEY,
        ca: FAKE_CA,
        rejectUnauthorized: true,
      },
    });
    expect(cfg.tls).toBeDefined();
    expect(cfg.tls!.cert).toBe(FAKE_CERT);
    expect(cfg.tls!.key).toBe(FAKE_KEY);
    expect(cfg.tls!.ca).toBe(FAKE_CA);
    expect(cfg.tls!.rejectUnauthorized).toBe(true);
  });

  it('end-to-end env -> buildTcpTransportConfig forwarding', () => {
    const tls = loadTlsOptionsFromEnv({
      CLUSTER_TLS_CERT: certPath,
      CLUSTER_TLS_KEY: keyPath,
      CLUSTER_TLS_CA: caPath,
      CLUSTER_TLS_REQUIRE_CLIENT_AUTH: 'true',
    });
    const cfg = buildTcpTransportConfig({
      port: 9000,
      announceAddress: '10.0.0.1',
      seedNodes: ['10.0.0.2:9000'],
      tls,
    });
    expect(cfg.tls).toBeDefined();
    expect(cfg.tls!.cert.toString()).toBe(FAKE_CERT);
    expect(cfg.tls!.key.toString()).toBe(FAKE_KEY);
    expect((cfg.tls!.ca as Buffer).toString()).toBe(FAKE_CA);
    expect(cfg.tls!.rejectUnauthorized).toBe(true);
  });
});
