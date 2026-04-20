/**
 * Ethereal - Distributed Stream Processing with Exactly-Once Semantics
 * Main Entry Point
 */

// Core types and interfaces
export * from './types';

// Time and watermark management
export * from './core/Time';

// Checkpoint and snapshot management
export * from './checkpoint/CheckpointCoordinator';
export * from './checkpoint/StateBackend';

// Window operators
export * from './window/WindowOperator';

// Stream joins
export * from './join/StreamJoin';

// Flow control and backpressure
export * from './runtime/FlowControl';

// API
export * from './api/StreamAPI';

// Auto-scaling
export * from './scaling/AutoScaler';

// Network layer
export * from './network/NetworkLayer';

// Re-export commonly used types
import { StreamExecutionEnvironmentImpl } from './api/StreamAPI';
import { MemoryStateBackend } from './checkpoint/StateBackend';
import { CheckpointCoordinator } from './checkpoint/CheckpointCoordinator';
import { AutoScalerImpl, ScalingPolicy, ScalingPolicyType } from './scaling/AutoScaler';
import { 
  TumblingWindowAssigner, 
  SlidingWindowAssigner, 
  SessionWindowAssigner,
  GlobalWindowAssigner,
  CountWindowAssigner 
} from './window/WindowOperator';
import { StreamJoinOperator, JoinType } from './join/StreamJoin';
import { FlowController, BackpressureStrategy } from './runtime/FlowControl';

/**
 * Create a new streaming execution environment
 */
export function createStreamExecutionEnvironment(): StreamExecutionEnvironmentImpl {
  return new StreamExecutionEnvironmentImpl();
}

/**
 * Create a memory state backend
 */
export function createMemoryStateBackend(): MemoryStateBackend {
  return new MemoryStateBackend();
}

/**
 * Create a checkpoint coordinator
 */
export function createCheckpointCoordinator(
  checkpointInterval?: number,
  checkpointTimeout?: number
): CheckpointCoordinator {
  return new CheckpointCoordinator(
    checkpointInterval || 60000,
    checkpointTimeout || 300000
  );
}

/**
 * Create an auto-scaler
 */
export function createAutoScaler(
  evaluationInterval?: number
): AutoScalerImpl {
  return new AutoScalerImpl(evaluationInterval || 30000);
}

/**
 * Create a flow controller
 */
export function createFlowController(
  strategy?: BackpressureStrategy
): FlowController {
  return new FlowController(strategy || BackpressureStrategy.BLOCKING);
}

/**
 * Create window assigners
 */
export {
  TumblingWindowAssigner,
  SlidingWindowAssigner,
  SessionWindowAssigner,
  GlobalWindowAssigner,
  CountWindowAssigner,
};

/**
 * Create a stream join operator
 */
export function createStreamJoin<K, T1, T2>(
  joinType: JoinType,
  condition: { leftKey: (r: T1) => K; rightKey: (r: T2) => K },
  windowSize: number,
  allowedLateness?: number
): StreamJoinOperator<K, T1, T2> {
  return new StreamJoinOperator<K, T1, T2>(
    joinType,
    condition,
    { id: 'window', start: 0, end: windowSize, type: 0 as any },
    allowedLateness || 0
  );
}

/**
 * Version information
 */
export const VERSION = '1.0.0';
export const BUILD_DATE = '2024-01-01';
