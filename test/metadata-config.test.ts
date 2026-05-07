import { describe, it, expect, beforeEach, afterEach } from 'vitest';
import { createMetadataService } from '../src/metadata/createMetadataService';
import { loadMetadataConfigFromEnv } from '../src/metadata/MetadataConfig';
import { InProcessMetadataService } from '../src/metadata/InProcessMetadataService';
import { RemoteMetadataService } from '../src/metadata/RemoteMetadataService';
import type { MetadataConfig } from '../src/metadata/MetadataConfig';

describe('createMetadataService', () => {
  it('creates InProcessMetadataService for in-process mode', () => {
    const config: MetadataConfig = {
      mode: 'in-process',
      nodeId: 'node-0',
      nodeAddress: '127.0.0.1:8000',
    };
    const service = createMetadataService(config);
    expect(service).toBeInstanceOf(InProcessMetadataService);
  });

  it('creates RemoteMetadataService for remote mode', () => {
    const config: MetadataConfig = {
      mode: 'remote',
      nodeId: 'node-0',
      nodeAddress: '127.0.0.1:8000',
      url: 'http://metadata:9100',
    };
    const service = createMetadataService(config);
    expect(service).toBeInstanceOf(RemoteMetadataService);
  });

  it('throws when remote mode has no URL', () => {
    const config: MetadataConfig = {
      mode: 'remote',
      nodeId: 'node-0',
      nodeAddress: '127.0.0.1:8000',
    };
    expect(() => createMetadataService(config)).toThrow('metadata.url is required');
  });

  it('throws for unknown mode', () => {
    const config = {
      mode: 'unknown' as any,
      nodeId: 'node-0',
      nodeAddress: '127.0.0.1:8000',
    };
    expect(() => createMetadataService(config)).toThrow('Unknown metadata mode');
  });

  it('passes virtual nodes config to in-process service', async () => {
    const config: MetadataConfig = {
      mode: 'in-process',
      nodeId: 'node-0',
      nodeAddress: '127.0.0.1:8000',
      virtualNodes: 200,
    };
    const service = createMetadataService(config) as InProcessMetadataService;
    await service.start();
    // Service should function correctly with custom virtual nodes
    expect(service.getLocalNode().nodeId).toBe('node-0');
    await service.stop();
  });
});

describe('loadMetadataConfigFromEnv', () => {
  const originalEnv = { ...process.env };

  afterEach(() => {
    // Restore env
    for (const key of Object.keys(process.env)) {
      if (key.startsWith('METADATA_') || key === 'NODE_ID' || key === 'NODE_ADDRESS') {
        delete process.env[key];
      }
    }
    Object.assign(process.env, originalEnv);
  });

  it('defaults to in-process mode', () => {
    delete process.env['METADATA_MODE'];
    const config = loadMetadataConfigFromEnv();
    expect(config.mode).toBe('in-process');
  });

  it('reads remote mode from env', () => {
    process.env['METADATA_MODE'] = 'remote';
    process.env['METADATA_URL'] = 'http://meta:9100';
    const config = loadMetadataConfigFromEnv();
    expect(config.mode).toBe('remote');
    expect(config.url).toBe('http://meta:9100');
  });

  it('throws when remote mode has no METADATA_URL', () => {
    process.env['METADATA_MODE'] = 'remote';
    delete process.env['METADATA_URL'];
    expect(() => loadMetadataConfigFromEnv()).toThrow('METADATA_URL');
  });

  it('reads timeout and retry settings', () => {
    process.env['METADATA_TIMEOUT_MS'] = '3000';
    process.env['METADATA_MAX_RETRIES'] = '5';
    process.env['METADATA_CB_THRESHOLD'] = '10';
    process.env['METADATA_CB_RESET_MS'] = '60000';
    process.env['METADATA_HEARTBEAT_MS'] = '5000';
    const config = loadMetadataConfigFromEnv();
    expect(config.timeoutMs).toBe(3000);
    expect(config.maxRetries).toBe(5);
    expect(config.circuitBreakerThreshold).toBe(10);
    expect(config.circuitBreakerResetMs).toBe(60000);
    expect(config.heartbeatIntervalMs).toBe(5000);
  });

  it('reads NODE_ID and NODE_ADDRESS', () => {
    process.env['NODE_ID'] = 'my-node';
    process.env['NODE_ADDRESS'] = '10.0.0.1:8000';
    const config = loadMetadataConfigFromEnv();
    expect(config.nodeId).toBe('my-node');
    expect(config.nodeAddress).toBe('10.0.0.1:8000');
  });

  it('generates default nodeId from pid when NODE_ID unset', () => {
    delete process.env['NODE_ID'];
    const config = loadMetadataConfigFromEnv();
    expect(config.nodeId).toBe(`node-${process.pid}`);
  });
});
