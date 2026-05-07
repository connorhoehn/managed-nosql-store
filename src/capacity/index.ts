export {
  CapacityManager,
  TokenBucket,
  PartitionLoadTracker,
  calculateAttributeValueSizeBytes,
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

export {
  OnDemandScaler,
  ON_DEMAND_INITIAL_WCU,
  ON_DEMAND_INITIAL_RCU,
  ON_DEMAND_MAX_CAPACITY,
  type OnDemandScalerConfig,
  type OnDemandScalingEvent,
} from './OnDemandScaler';

export { ProvisionedThroughputExceededException } from '../errors';
