export {
  CapacityManager,
  TokenBucket,
  PartitionLoadTracker,
  calculateItemSizeBytes,
  calculateReadRCU,
  calculateWriteWCU,
  type BillingMode,
  type ProvisionedThroughput,
  type TableCapacityConfig,
  type ConsumedCapacityResult,
  type CapacityConsumption,
} from './CapacityManager';

export {
  AutoScaler,
  type AutoScalerConfig,
  type ScalingEvent,
} from './AutoScaler';

export { ProvisionedThroughputExceededException } from '../errors';
