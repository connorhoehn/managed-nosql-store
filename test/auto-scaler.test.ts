import { describe, it, expect, beforeEach } from 'vitest';
import {
  CapacityManager,
  AutoScaler,
  AutoScalerConfig,
  OnDemandScaler,
  OnDemandScalerConfig,
  ON_DEMAND_INITIAL_WCU,
  ON_DEMAND_INITIAL_RCU,
} from '../src/capacity';

describe('AutoScaler', () => {
  let clock: number;
  let manager: CapacityManager;

  beforeEach(() => {
    clock = 0;
    manager = new CapacityManager({ nowFn: () => clock });
  });

  function createAutoScaler(config?: AutoScalerConfig) {
    return new AutoScaler(manager, config, { nowFn: () => clock });
  }

  // Helper: simulate consuming RCU over a period
  function simulateReadLoad(tableName: string, rcu: number) {
    // Each consumeRead with 4096 bytes strongly consistent = 1 RCU
    for (let i = 0; i < rcu; i++) {
      manager.consumeRead(tableName, 'pk1', 4096, true);
    }
  }

  // Helper: simulate consuming WCU over a period
  function simulateWriteLoad(tableName: string, wcu: number) {
    // Each consumeWrite with 1024 bytes = 1 WCU
    for (let i = 0; i < wcu; i++) {
      manager.consumeWrite(tableName, 'pk1', 1024);
    }
  }

  describe('scales up when utilization exceeds target', () => {
    it('scales up read capacity when utilization exceeds 70%', () => {
      manager.registerTable('test-table', {
        billingMode: 'PROVISIONED',
        provisionedThroughput: { ReadCapacityUnits: 100, WriteCapacityUnits: 100 },
      });

      const scaler = createAutoScaler({
        checkIntervalMs: 60_000,
        targetUtilization: 0.70,
        scaleUpCooldownMs: 0, // disable for this test
      });
      scaler.registerTable('test-table');

      // Simulate: 1 interval (60s) elapses, consuming 80 RCU/sec (80% utilization)
      clock += 60_000;
      simulateReadLoad('test-table', 80 * 60); // 80 RCU/sec * 60 seconds

      scaler.check();

      // Should have scaled up
      const events = scaler.getScalingEvents();
      const readUpEvents = events.filter(e => e.direction === 'up' && e.dimension === 'read');
      expect(readUpEvents.length).toBe(1);
      expect(readUpEvents[0].previousValue).toBe(100);
      // New value should be ceil(80 / 0.70) = 115
      expect(readUpEvents[0].newValue).toBe(115);

      // Verify CapacityManager was updated
      const config = manager.getTableConfig('test-table');
      expect(config?.provisionedThroughput?.ReadCapacityUnits).toBe(115);
    });

    it('scales up write capacity when utilization exceeds target', () => {
      manager.registerTable('test-table', {
        billingMode: 'PROVISIONED',
        provisionedThroughput: { ReadCapacityUnits: 100, WriteCapacityUnits: 50 },
      });

      const scaler = createAutoScaler({
        checkIntervalMs: 60_000,
        targetUtilization: 0.70,
        scaleUpCooldownMs: 0,
      });
      scaler.registerTable('test-table');

      // Simulate: 90% write utilization (45 WCU/sec out of 50 provisioned)
      clock += 60_000;
      simulateWriteLoad('test-table', 45 * 60);

      scaler.check();

      const events = scaler.getScalingEvents();
      const writeUpEvents = events.filter(e => e.direction === 'up' && e.dimension === 'write');
      expect(writeUpEvents.length).toBe(1);
      expect(writeUpEvents[0].previousValue).toBe(50);
      // New value should be ceil(45 / 0.70) = 65
      expect(writeUpEvents[0].newValue).toBe(65);
    });

    it('scales up immediately within one check interval', () => {
      manager.registerTable('test-table', {
        billingMode: 'PROVISIONED',
        provisionedThroughput: { ReadCapacityUnits: 100, WriteCapacityUnits: 100 },
      });

      const scaler = createAutoScaler({
        checkIntervalMs: 60_000,
        targetUtilization: 0.70,
        scaleUpCooldownMs: 0,
      });
      scaler.registerTable('test-table');

      // Just one interval of high load should trigger scale-up
      clock += 60_000;
      simulateReadLoad('test-table', 90 * 60); // 90% utilization

      scaler.check();

      const events = scaler.getScalingEvents();
      expect(events.filter(e => e.direction === 'up' && e.dimension === 'read').length).toBe(1);
    });
  });

  describe('scales down after sustained low utilization', () => {
    it('scales down after consecutive low-utilization checks', () => {
      manager.registerTable('test-table', {
        billingMode: 'PROVISIONED',
        provisionedThroughput: { ReadCapacityUnits: 200, WriteCapacityUnits: 200 },
      });

      const scaler = createAutoScaler({
        checkIntervalMs: 60_000,
        targetUtilization: 0.70,
        scaleDownCooldownMs: 0,
        scaleDownConsecutiveChecks: 3, // require 3 consecutive low checks
      });
      scaler.registerTable('test-table');

      // Simulate 3 consecutive intervals with very low utilization (10%)
      for (let i = 0; i < 3; i++) {
        clock += 60_000;
        simulateReadLoad('test-table', 20 * 60); // 20 RCU/sec out of 200 = 10%
        scaler.check();
      }

      const events = scaler.getScalingEvents();
      const readDownEvents = events.filter(e => e.direction === 'down' && e.dimension === 'read');
      expect(readDownEvents.length).toBe(1);
      expect(readDownEvents[0].previousValue).toBe(200);
      // New value should be ceil(20 / 0.70) = 29
      expect(readDownEvents[0].newValue).toBe(29);
    });

    it('does NOT scale down before reaching consecutive check threshold', () => {
      manager.registerTable('test-table', {
        billingMode: 'PROVISIONED',
        provisionedThroughput: { ReadCapacityUnits: 200, WriteCapacityUnits: 200 },
      });

      const scaler = createAutoScaler({
        checkIntervalMs: 60_000,
        targetUtilization: 0.70,
        scaleDownCooldownMs: 0,
        scaleDownConsecutiveChecks: 5,
      });
      scaler.registerTable('test-table');

      // Only 4 consecutive low checks (need 5)
      for (let i = 0; i < 4; i++) {
        clock += 60_000;
        simulateReadLoad('test-table', 20 * 60); // 10% utilization
        scaler.check();
      }

      const events = scaler.getScalingEvents();
      expect(events.filter(e => e.direction === 'down').length).toBe(0);
    });

    it('resets low count when utilization goes back up', () => {
      manager.registerTable('test-table', {
        billingMode: 'PROVISIONED',
        provisionedThroughput: { ReadCapacityUnits: 200, WriteCapacityUnits: 200 },
      });

      const scaler = createAutoScaler({
        checkIntervalMs: 60_000,
        targetUtilization: 0.70,
        scaleDownCooldownMs: 0,
        scaleDownConsecutiveChecks: 3,
        scaleUpCooldownMs: 0,
      });
      scaler.registerTable('test-table');

      // 2 low read checks
      for (let i = 0; i < 2; i++) {
        clock += 60_000;
        simulateReadLoad('test-table', 20 * 60); // 10% read utilization
        simulateWriteLoad('test-table', 100 * 60); // 50% write (in acceptable range)
        scaler.check();
      }

      // Then a moderate read check (within acceptable range: above 50% of target = 35%)
      clock += 60_000;
      simulateReadLoad('test-table', 100 * 60); // 50% utilization (above 35% threshold)
      simulateWriteLoad('test-table', 100 * 60);
      scaler.check();

      // Then 2 more low read checks (should NOT trigger read scale-down since count was reset)
      for (let i = 0; i < 2; i++) {
        clock += 60_000;
        simulateReadLoad('test-table', 20 * 60); // 10%
        simulateWriteLoad('test-table', 100 * 60);
        scaler.check();
      }

      const events = scaler.getScalingEvents();
      // Read should NOT have scaled down (count was reset at check 3)
      expect(events.filter(e => e.direction === 'down' && e.dimension === 'read').length).toBe(0);
    });
  });

  describe('respects cooldown periods', () => {
    it('does not scale up again during scale-up cooldown', () => {
      manager.registerTable('test-table', {
        billingMode: 'PROVISIONED',
        provisionedThroughput: { ReadCapacityUnits: 100, WriteCapacityUnits: 100 },
      });

      const scaler = createAutoScaler({
        checkIntervalMs: 10_000,
        targetUtilization: 0.70,
        scaleUpCooldownMs: 60_000,
      });
      scaler.registerTable('test-table');

      // First check: high utilization, should scale up
      clock += 10_000;
      simulateReadLoad('test-table', 90 * 10); // 90% utilization over 10s
      scaler.check();

      const firstEvents = scaler.getScalingEvents();
      expect(firstEvents.filter(e => e.direction === 'up' && e.dimension === 'read').length).toBe(1);

      // Second check: still high utilization, but within cooldown (only 10s later)
      clock += 10_000;
      // After scale-up, new capacity is ceil(90/0.70) = 129
      // Consume at 100% of new capacity to trigger again
      simulateReadLoad('test-table', 129 * 10);
      scaler.check();

      const secondEvents = scaler.getScalingEvents();
      // Should still only be 1 scale-up event (cooldown blocked second)
      expect(secondEvents.filter(e => e.direction === 'up' && e.dimension === 'read').length).toBe(1);

      // After cooldown expires: should be able to scale up again
      clock += 60_000;
      simulateReadLoad('test-table', 129 * 60); // 100% of current provisioned over 60s
      scaler.check();

      const thirdEvents = scaler.getScalingEvents();
      expect(thirdEvents.filter(e => e.direction === 'up' && e.dimension === 'read').length).toBe(2);
    });

    it('does not scale down during scale-down cooldown', () => {
      manager.registerTable('test-table', {
        billingMode: 'PROVISIONED',
        provisionedThroughput: { ReadCapacityUnits: 200, WriteCapacityUnits: 200 },
      });

      const scaler = createAutoScaler({
        checkIntervalMs: 10_000,
        targetUtilization: 0.70,
        scaleDownCooldownMs: 300_000,
        scaleDownConsecutiveChecks: 2,
      });
      scaler.registerTable('test-table');

      // Trigger first scale-down with 2 low checks
      clock += 10_000;
      simulateReadLoad('test-table', 10 * 10); // 5% utilization
      scaler.check();
      clock += 10_000;
      simulateReadLoad('test-table', 10 * 10);
      scaler.check();

      const firstEvents = scaler.getScalingEvents();
      expect(firstEvents.filter(e => e.direction === 'down' && e.dimension === 'read').length).toBe(1);

      // Try to trigger another scale-down immediately (within cooldown)
      clock += 10_000;
      simulateReadLoad('test-table', 1 * 10); // very low utilization
      scaler.check();
      clock += 10_000;
      simulateReadLoad('test-table', 1 * 10);
      scaler.check();

      const secondEvents = scaler.getScalingEvents();
      // Still only 1 scale-down event due to cooldown
      expect(secondEvents.filter(e => e.direction === 'down' && e.dimension === 'read').length).toBe(1);
    });
  });

  describe('respects min/max bounds', () => {
    it('does not scale below minimum read capacity', () => {
      manager.registerTable('test-table', {
        billingMode: 'PROVISIONED',
        provisionedThroughput: { ReadCapacityUnits: 10, WriteCapacityUnits: 10 },
      });

      const scaler = createAutoScaler({
        checkIntervalMs: 60_000,
        targetUtilization: 0.70,
        scaleDownCooldownMs: 0,
        scaleDownConsecutiveChecks: 1,
        minReadCapacity: 5,
      });
      scaler.registerTable('test-table');

      // Very low utilization (0 consumed)
      clock += 60_000;
      // Consume nothing
      scaler.check();

      const config = manager.getTableConfig('test-table');
      // Should have scaled down but not below min
      const events = scaler.getScalingEvents();
      const readDownEvents = events.filter(e => e.direction === 'down' && e.dimension === 'read');
      if (readDownEvents.length > 0) {
        expect(readDownEvents[0].newValue).toBeGreaterThanOrEqual(5);
      }
      expect(config?.provisionedThroughput?.ReadCapacityUnits).toBeGreaterThanOrEqual(5);
    });

    it('does not scale below minimum write capacity', () => {
      manager.registerTable('test-table', {
        billingMode: 'PROVISIONED',
        provisionedThroughput: { ReadCapacityUnits: 10, WriteCapacityUnits: 10 },
      });

      const scaler = createAutoScaler({
        checkIntervalMs: 60_000,
        targetUtilization: 0.70,
        scaleDownCooldownMs: 0,
        scaleDownConsecutiveChecks: 1,
        minWriteCapacity: 5,
      });
      scaler.registerTable('test-table');

      // Very low utilization
      clock += 60_000;
      scaler.check();

      const config = manager.getTableConfig('test-table');
      expect(config?.provisionedThroughput?.WriteCapacityUnits).toBeGreaterThanOrEqual(5);
    });

    it('does not scale above maximum read capacity', () => {
      manager.registerTable('test-table', {
        billingMode: 'PROVISIONED',
        provisionedThroughput: { ReadCapacityUnits: 900, WriteCapacityUnits: 100 },
      });

      const scaler = createAutoScaler({
        checkIntervalMs: 60_000,
        targetUtilization: 0.70,
        scaleUpCooldownMs: 0,
        maxReadCapacity: 1000,
      });
      scaler.registerTable('test-table');

      // Very high utilization to trigger scale beyond max
      clock += 60_000;
      simulateReadLoad('test-table', 900 * 60); // 100% utilization of 900

      scaler.check();

      const config = manager.getTableConfig('test-table');
      expect(config?.provisionedThroughput?.ReadCapacityUnits).toBeLessThanOrEqual(1000);
    });

    it('does not scale above maximum write capacity', () => {
      manager.registerTable('test-table', {
        billingMode: 'PROVISIONED',
        provisionedThroughput: { ReadCapacityUnits: 100, WriteCapacityUnits: 900 },
      });

      const scaler = createAutoScaler({
        checkIntervalMs: 60_000,
        targetUtilization: 0.70,
        scaleUpCooldownMs: 0,
        maxWriteCapacity: 1000,
      });
      scaler.registerTable('test-table');

      clock += 60_000;
      simulateWriteLoad('test-table', 900 * 60); // 100% utilization

      scaler.check();

      const config = manager.getTableConfig('test-table');
      expect(config?.provisionedThroughput?.WriteCapacityUnits).toBeLessThanOrEqual(1000);
    });
  });

  describe('multiple tables tracked independently', () => {
    it('scales tables independently based on their own utilization', () => {
      manager.registerTable('table-a', {
        billingMode: 'PROVISIONED',
        provisionedThroughput: { ReadCapacityUnits: 100, WriteCapacityUnits: 100 },
      });
      manager.registerTable('table-b', {
        billingMode: 'PROVISIONED',
        provisionedThroughput: { ReadCapacityUnits: 100, WriteCapacityUnits: 100 },
      });

      const scaler = createAutoScaler({
        checkIntervalMs: 60_000,
        targetUtilization: 0.70,
        scaleUpCooldownMs: 0,
        scaleDownCooldownMs: 0,
        scaleDownConsecutiveChecks: 1,
      });
      scaler.registerTable('table-a');
      scaler.registerTable('table-b');

      // table-a: high utilization (should scale up)
      // table-b: very low utilization (should scale down)
      clock += 60_000;
      simulateReadLoad('table-a', 90 * 60); // 90% utilization
      simulateReadLoad('table-b', 5 * 60);  // 5% utilization

      scaler.check();

      const events = scaler.getScalingEvents();

      // table-a should scale up
      const aUpEvents = events.filter(
        e => e.tableName === 'table-a' && e.direction === 'up' && e.dimension === 'read',
      );
      expect(aUpEvents.length).toBe(1);

      // table-b should scale down
      const bDownEvents = events.filter(
        e => e.tableName === 'table-b' && e.direction === 'down' && e.dimension === 'read',
      );
      expect(bDownEvents.length).toBe(1);
    });

    it('cooldowns are independent per table', () => {
      manager.registerTable('table-a', {
        billingMode: 'PROVISIONED',
        provisionedThroughput: { ReadCapacityUnits: 100, WriteCapacityUnits: 100 },
      });
      manager.registerTable('table-b', {
        billingMode: 'PROVISIONED',
        provisionedThroughput: { ReadCapacityUnits: 100, WriteCapacityUnits: 100 },
      });

      const scaler = createAutoScaler({
        checkIntervalMs: 10_000,
        targetUtilization: 0.70,
        scaleUpCooldownMs: 60_000,
      });
      scaler.registerTable('table-a');
      scaler.registerTable('table-b');

      // First check: both scale up
      clock += 10_000;
      simulateReadLoad('table-a', 90 * 10);
      simulateReadLoad('table-b', 90 * 10);
      scaler.check();

      const afterFirst = scaler.getScalingEvents();
      expect(afterFirst.filter(e => e.direction === 'up' && e.dimension === 'read').length).toBe(2);

      // Second check within cooldown: neither should scale
      clock += 10_000;
      const configA = manager.getTableConfig('table-a')!;
      const configB = manager.getTableConfig('table-b')!;
      simulateReadLoad('table-a', configA.provisionedThroughput!.ReadCapacityUnits * 10);
      simulateReadLoad('table-b', configB.provisionedThroughput!.ReadCapacityUnits * 10);
      scaler.check();

      const afterSecond = scaler.getScalingEvents();
      expect(afterSecond.filter(e => e.direction === 'up' && e.dimension === 'read').length).toBe(2);
    });
  });

  describe('start/stop lifecycle', () => {
    it('isRunning returns false before start', () => {
      const scaler = createAutoScaler();
      expect(scaler.isRunning()).toBe(false);
    });

    it('isRunning returns true after start', () => {
      const scaler = createAutoScaler();
      scaler.start();
      expect(scaler.isRunning()).toBe(true);
      scaler.stop(); // cleanup
    });

    it('isRunning returns false after stop', () => {
      const scaler = createAutoScaler();
      scaler.start();
      scaler.stop();
      expect(scaler.isRunning()).toBe(false);
    });

    it('start is idempotent', () => {
      const scaler = createAutoScaler();
      scaler.start();
      scaler.start(); // second call should not create duplicate timers
      expect(scaler.isRunning()).toBe(true);
      scaler.stop();
      expect(scaler.isRunning()).toBe(false);
    });

    it('stop is idempotent', () => {
      const scaler = createAutoScaler();
      scaler.start();
      scaler.stop();
      scaler.stop(); // should not throw
      expect(scaler.isRunning()).toBe(false);
    });

    it('can be restarted after stop', () => {
      const scaler = createAutoScaler();
      scaler.start();
      scaler.stop();
      scaler.start();
      expect(scaler.isRunning()).toBe(true);
      scaler.stop();
    });
  });

  describe('edge cases', () => {
    it('ignores PAY_PER_REQUEST tables', () => {
      manager.registerTable('on-demand', { billingMode: 'PAY_PER_REQUEST' });

      const scaler = createAutoScaler({ checkIntervalMs: 60_000, scaleUpCooldownMs: 0 });
      scaler.registerTable('on-demand');

      clock += 60_000;
      simulateReadLoad('on-demand', 10000); // massive load
      scaler.check();

      const events = scaler.getScalingEvents();
      expect(events.length).toBe(0);
    });

    it('handles unregistered table gracefully', () => {
      const scaler = createAutoScaler();
      scaler.registerTable('ghost-table');

      clock += 60_000;
      // Should not throw even though table is not in capacity manager
      expect(() => scaler.check()).not.toThrow();
    });

    it('does not scale when utilization is within target range', () => {
      manager.registerTable('test-table', {
        billingMode: 'PROVISIONED',
        provisionedThroughput: { ReadCapacityUnits: 100, WriteCapacityUnits: 100 },
      });

      const scaler = createAutoScaler({
        checkIntervalMs: 60_000,
        targetUtilization: 0.70,
        scaleUpCooldownMs: 0,
        scaleDownCooldownMs: 0,
        scaleDownConsecutiveChecks: 1,
      });
      scaler.registerTable('test-table');

      // 60% utilization is below 70% target but above 35% (50% of target)
      clock += 60_000;
      simulateReadLoad('test-table', 60 * 60);
      scaler.check();

      const events = scaler.getScalingEvents();
      expect(events.filter(e => e.dimension === 'read').length).toBe(0);
    });

    it('unregisterTable stops tracking that table', () => {
      manager.registerTable('test-table', {
        billingMode: 'PROVISIONED',
        provisionedThroughput: { ReadCapacityUnits: 100, WriteCapacityUnits: 100 },
      });

      const scaler = createAutoScaler({
        checkIntervalMs: 60_000,
        scaleUpCooldownMs: 0,
      });
      scaler.registerTable('test-table');
      scaler.unregisterTable('test-table');

      clock += 60_000;
      simulateReadLoad('test-table', 90 * 60);
      scaler.check();

      const events = scaler.getScalingEvents();
      expect(events.length).toBe(0);
    });
  });
});

describe('OnDemandScaler', () => {
  let clock: number;
  let manager: CapacityManager;

  beforeEach(() => {
    clock = 0;
    manager = new CapacityManager({ nowFn: () => clock });
  });

  function createScaler(config?: OnDemandScalerConfig) {
    return new OnDemandScaler(manager, config, { nowFn: () => clock });
  }

  function simulateWrites(table: string, count: number) {
    for (let i = 0; i < count; i++) {
      manager.consumeWrite(table, 'pk1', 1024);
    }
  }

  function simulateReads(table: string, count: number) {
    for (let i = 0; i < count; i++) {
      manager.consumeRead(table, 'pk1', 4096, true);
    }
  }

  describe('initial capacity budget', () => {
    it('starts with 4K WCU / 12K RCU for on-demand tables', () => {
      manager.registerTable('t', { billingMode: 'PAY_PER_REQUEST' });
      const scaler = createScaler();
      scaler.registerTable('t');
      const cap = scaler.getCapacity('t');
      expect(cap!.write).toBe(ON_DEMAND_INITIAL_WCU);
      expect(cap!.read).toBe(ON_DEMAND_INITIAL_RCU);
    });

    it('sets budget on CapacityManager config', () => {
      manager.registerTable('t', { billingMode: 'PAY_PER_REQUEST' });
      const scaler = createScaler();
      scaler.registerTable('t');
      const config = manager.getTableConfig('t');
      expect(config?.onDemandReadCapacity).toBe(ON_DEMAND_INITIAL_RCU);
      expect(config?.onDemandWriteCapacity).toBe(ON_DEMAND_INITIAL_WCU);
    });
  });

  describe('capacity doubling under sustained load', () => {
    it('doubles write capacity when load approaches budget', () => {
      manager.registerTable('t', { billingMode: 'PAY_PER_REQUEST' });
      const scaler = createScaler({
        initialWriteCapacity: 100,
        initialReadCapacity: 100,
        checkIntervalMs: 1000,
        scaleUpIntervalMs: 0,
        scaleUpThreshold: 0.75,
      });
      scaler.registerTable('t');

      clock += 1000;
      simulateWrites('t', 80); // 80/sec => 80% of 100
      scaler.check();

      expect(scaler.getCapacity('t')!.write).toBe(200);
      const events = scaler.getScalingEvents();
      expect(events[0].direction).toBe('up');
      expect(events[0].previousValue).toBe(100);
      expect(events[0].newValue).toBe(200);
    });

    it('doubles read capacity when load approaches budget', () => {
      manager.registerTable('t', { billingMode: 'PAY_PER_REQUEST' });
      const scaler = createScaler({
        initialWriteCapacity: 100,
        initialReadCapacity: 100,
        checkIntervalMs: 1000,
        scaleUpIntervalMs: 0,
        scaleUpThreshold: 0.75,
      });
      scaler.registerTable('t');

      clock += 1000;
      simulateReads('t', 80);
      scaler.check();

      expect(scaler.getCapacity('t')!.read).toBe(200);
    });

    it('caps at 40K max capacity', () => {
      manager.registerTable('t', { billingMode: 'PAY_PER_REQUEST' });
      const scaler = createScaler({
        initialWriteCapacity: 20_000,
        initialReadCapacity: 100,
        checkIntervalMs: 1000,
        scaleUpIntervalMs: 0,
        scaleUpThreshold: 0.75,
      });
      scaler.registerTable('t');

      // 80% of 20K = 16K writes in 1 sec
      clock += 1000;
      simulateWrites('t', 16_000);
      scaler.check();
      expect(scaler.getCapacity('t')!.write).toBe(40_000);

      // Another burst — should stay at 40K
      clock += 1000;
      simulateWrites('t', 35_000);
      scaler.check();
      expect(scaler.getCapacity('t')!.write).toBe(40_000);
    });
  });

  describe('capacity retention for fast re-scaling', () => {
    it('retains historical peak and jumps to it on re-scale', () => {
      manager.registerTable('t', { billingMode: 'PAY_PER_REQUEST' });
      const scaler = createScaler({
        initialWriteCapacity: 100,
        initialReadCapacity: 100,
        checkIntervalMs: 1000,
        scaleUpIntervalMs: 0,
        scaleUpThreshold: 0.75,
        scaleDownThreshold: 0.20,
        scaleDownIntervalMs: 0,
        scaleDownChecks: 2,
      });
      scaler.registerTable('t');

      // Scale up to 200
      clock += 1000;
      simulateWrites('t', 80);
      scaler.check();
      expect(scaler.getCapacity('t')!.write).toBe(200);

      // Scale up to 400
      clock += 1000;
      simulateWrites('t', 160);
      scaler.check();
      expect(scaler.getCapacity('t')!.write).toBe(400);

      // Scale down: 2 low-traffic checks
      clock += 1000;
      simulateWrites('t', 5);
      scaler.check();
      clock += 1000;
      simulateWrites('t', 5);
      scaler.check();
      expect(scaler.getCapacity('t')!.write).toBe(200);

      // Scale down again
      clock += 1000;
      simulateWrites('t', 5);
      scaler.check();
      clock += 1000;
      simulateWrites('t', 5);
      scaler.check();
      expect(scaler.getCapacity('t')!.write).toBe(100);

      // Burst again — should jump to historical peak (400) since that > doubling (200)
      clock += 1000;
      simulateWrites('t', 80);
      scaler.check();
      expect(scaler.getCapacity('t')!.write).toBe(400);
    });
  });

  describe('never rejects on-demand', () => {
    it('on-demand tables never throw regardless of load', () => {
      manager.registerTable('t', { billingMode: 'PAY_PER_REQUEST' });
      const scaler = createScaler({ initialWriteCapacity: 10 });
      scaler.registerTable('t');

      expect(() => simulateWrites('t', 1000)).not.toThrow();
    });
  });

  describe('scale-up cooldown', () => {
    it('respects scaleUpIntervalMs between doublings', () => {
      manager.registerTable('t', { billingMode: 'PAY_PER_REQUEST' });
      const scaler = createScaler({
        initialWriteCapacity: 100,
        initialReadCapacity: 100,
        checkIntervalMs: 1000,
        scaleUpIntervalMs: 10_000,
        scaleUpThreshold: 0.75,
      });
      scaler.registerTable('t');

      // First scale-up
      clock += 1000;
      simulateWrites('t', 80);
      scaler.check();
      expect(scaler.getCapacity('t')!.write).toBe(200);

      // 2 seconds later — within cooldown, should NOT scale
      clock += 2000;
      simulateWrites('t', 320);
      scaler.check();
      expect(scaler.getCapacity('t')!.write).toBe(200);

      // 10 seconds later — cooldown expired, should scale
      clock += 8000;
      simulateWrites('t', 1280);
      scaler.check();
      expect(scaler.getCapacity('t')!.write).toBe(400);
    });
  });

  describe('lifecycle', () => {
    it('start/stop controls the check loop', () => {
      const scaler = createScaler();
      expect(scaler.isRunning()).toBe(false);
      scaler.start();
      expect(scaler.isRunning()).toBe(true);
      scaler.stop();
      expect(scaler.isRunning()).toBe(false);
    });
  });
});
