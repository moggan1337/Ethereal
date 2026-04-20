/**
 * Ethereal - Distributed Stream Processing with Exactly-Once Semantics
 * Auto-Scaling Component - Dynamic Parallelism Adjustment
 */

import {
  ScalingPolicy,
  ScalingPolicyType,
  ScalingAction,
  ScalingActionType,
  ScalingStatus,
  AutoScaler,
  StreamRecord,
} from '../types';
import { AdaptiveRateController, BackpressureDetector, PressureLevel } from '../runtime/FlowControl';

/**
 * Auto-scaler for dynamic scaling of stream processing operators
 */
export class AutoScalerImpl implements AutoScaler {
  private policies: Map<string, ScalingPolicy> = new Map();
  private status: ScalingStatus;
  private operatorMetrics: Map<string, OperatorMetrics> = new Map();
  private listeners: ScalingListener[] = [];
  private evaluationInterval: number;
  private intervalHandle: ReturnType<typeof setInterval> | null = null;
  private evaluator: ScalingEvaluator;

  constructor(evaluationIntervalMs: number = 30000) {
    this.evaluationInterval = evaluationIntervalMs;
    this.status = {
      currentParallelism: new Map(),
      targetParallelism: new Map(),
      lastScaleTime: new Map(),
      pendingActions: [],
      utilization: new Map(),
    };
    this.evaluator = new ScalingEvaluator();
  }

  /**
   * Set scaling policy for an operator
   */
  setPolicy(operatorId: string, policy: ScalingPolicy): void {
    this.policies.set(operatorId, policy);
    this.status.currentParallelism.set(operatorId, policy.minParallelism);
    this.status.targetParallelism.set(operatorId, policy.minParallelism);
  }

  /**
   * Start auto-scaling evaluation
   */
  start(): void {
    if (this.intervalHandle) {
      return;
    }

    this.intervalHandle = setInterval(async () => {
      const actions = await this.evaluate();
      for (const action of actions) {
        await this.execute(action);
      }
    }, this.evaluationInterval);
  }

  /**
   * Stop auto-scaling evaluation
   */
  stop(): void {
    if (this.intervalHandle) {
      clearInterval(this.intervalHandle);
      this.intervalHandle = null;
    }
  }

  /**
   * Record metrics for an operator
   */
  recordMetrics(operatorId: string, metrics: OperatorMetrics): void {
    this.operatorMetrics.set(operatorId, metrics);
  }

  /**
   * Evaluate scaling decisions
   */
  async evaluate(): Promise<ScalingAction[]> {
    const actions: ScalingAction[] = [];

    for (const [operatorId, policy] of this.policies) {
      const metrics = this.operatorMetrics.get(operatorId);
      if (!metrics) continue;

      const action = await this.evaluator.evaluate(operatorId, policy, metrics, this.status);
      if (action) {
        actions.push(action);
        this.status.pendingActions.push(action);
      }
    }

    return actions;
  }

  /**
   * Execute a scaling action
   */
  async execute(action: ScalingAction): Promise<void> {
    const policy = this.policies.get(action.operatorId);
    if (!policy) return;

    // Check cooldown
    const lastScale = this.status.lastScaleTime.get(action.operatorId);
    const cooldown = action.type === ScalingActionType.SCALE_UP 
      ? policy.scaleUpCooldown 
      : policy.scaleDownCooldown;

    if (lastScale && Date.now() - lastScale < cooldown) {
      return;
    }

    // Execute the scaling action
    console.log(`Executing scaling action: ${action.type} for ${action.operatorId} from ${action.currentParallelism} to ${action.targetParallelism}`);

    // Update status
    this.status.currentParallelism.set(action.operatorId, action.targetParallelism);
    this.status.lastScaleTime.set(action.operatorId, Date.now());

    // Remove from pending
    const idx = this.status.pendingActions.indexOf(action);
    if (idx >= 0) {
      this.status.pendingActions.splice(idx, 1);
    }

    // Notify listeners
    for (const listener of this.listeners) {
      await listener.onScalingAction(action);
    }
  }

  /**
   * Get current scaling status
   */
  getStatus(): ScalingStatus {
    return { ...this.status };
  }

  /**
   * Get parallelism for an operator
   */
  getParallelism(operatorId: string): number {
    return this.status.currentParallelism.get(operatorId) || 1;
  }

  /**
   * Set parallelism for an operator
   */
  setParallelism(operatorId: string, parallelism: number): void {
    const policy = this.policies.get(operatorId);
    if (policy) {
      const clampedParallelism = Math.max(
        policy.minParallelism,
        Math.min(policy.maxParallelism, parallelism)
      );
      this.status.currentParallelism.set(operatorId, clampedParallelism);
    }
  }

  /**
   * Add a scaling listener
   */
  addListener(listener: ScalingListener): void {
    this.listeners.push(listener);
  }

  /**
   * Remove a scaling listener
   */
  removeListener(listener: ScalingListener): void {
    const idx = this.listeners.indexOf(listener);
    if (idx >= 0) {
      this.listeners.splice(idx, 1);
    }
  }
}

export interface OperatorMetrics {
  operatorId: string;
  inputRate: number;
  outputRate: number;
  processingLatency: number;
  queueDepth: number;
  cpuUtilization: number;
  memoryUtilization: number;
  watermarkLag: number;
  pendingCheckpoints: number;
  backlog: number;
  timestamp: number;
}

/**
 * Scaling evaluator for making scaling decisions
 */
export class ScalingEvaluator {
  /**
   * Evaluate scaling needs for an operator
   */
  async evaluate(
    operatorId: string,
    policy: ScalingPolicy,
    metrics: OperatorMetrics,
    status: ScalingStatus
  ): Promise<ScalingAction | null> {
    switch (policy.type) {
      case ScalingPolicyType.FIXED:
        return null;

      case ScalingPolicyType.THROUGHPUT:
        return this.evaluateThroughput(operatorId, policy, metrics, status);

      case ScalingPolicyType.LAG:
        return this.evaluateLag(operatorId, policy, metrics, status);

      case ScalingPolicyType.LATENCY:
        return this.evaluateLatency(operatorId, policy, metrics, status);

      case ScalingPolicyType.CUSTOM:
        return this.evaluateCustom(operatorId, policy, metrics, status);

      default:
        return null;
    }
  }

  /**
   * Evaluate based on throughput
   */
  private evaluateThroughput(
    operatorId: string,
    policy: ScalingPolicy,
    metrics: OperatorMetrics,
    status: ScalingStatus
  ): ScalingAction | null {
    const currentParallelism = status.currentParallelism.get(operatorId) || 1;
    const utilization = metrics.outputRate / (metrics.inputRate * currentParallelism);

    // Scale up if utilization exceeds threshold
    if (utilization > policy.scaleUpThreshold && currentParallelism < policy.maxParallelism) {
      const newParallelism = Math.min(
        policy.maxParallelism,
        Math.ceil(currentParallelism * 1.5)
      );

      return {
        type: ScalingActionType.SCALE_UP,
        operatorId,
        currentParallelism,
        targetParallelism: newParallelism,
        reason: `High throughput utilization: ${(utilization * 100).toFixed(1)}%`,
        timestamp: Date.now(),
      };
    }

    // Scale down if utilization below threshold
    if (utilization < policy.scaleDownThreshold && currentParallelism > policy.minParallelism) {
      const newParallelism = Math.max(
        policy.minParallelism,
        Math.floor(currentParallelism * 0.75)
      );

      if (newParallelism < currentParallelism) {
        return {
          type: ScalingActionType.SCALE_DOWN,
          operatorId,
          currentParallelism,
          targetParallelism: newParallelism,
          reason: `Low throughput utilization: ${(utilization * 100).toFixed(1)}%`,
          timestamp: Date.now(),
        };
      }
    }

    return null;
  }

  /**
   * Evaluate based on consumer lag
   */
  private evaluateLag(
    operatorId: string,
    policy: ScalingPolicy,
    metrics: OperatorMetrics,
    status: ScalingStatus
  ): ScalingAction | null {
    const currentParallelism = status.currentParallelism.get(operatorId) || 1;
    const lagPerTask = metrics.backlog / currentParallelism;

    // Scale up if lag is high
    if (metrics.backlog > policy.scaleUpThreshold && currentParallelism < policy.maxParallelism) {
      const targetLag = metrics.backlog * 0.5;
      const requiredTasks = Math.ceil(metrics.backlog / targetLag);
      const newParallelism = Math.min(policy.maxParallelism, requiredTasks);

      if (newParallelism > currentParallelism) {
        return {
          type: ScalingActionType.SCALE_UP,
          operatorId,
          currentParallelism,
          targetParallelism: newParallelism,
          reason: `High backlog lag: ${metrics.backlog} records`,
          timestamp: Date.now(),
        };
      }
    }

    // Scale down if lag is low and stable
    if (metrics.watermarkLag < policy.scaleDownThreshold && currentParallelism > policy.minParallelism) {
      const newParallelism = Math.max(
        policy.minParallelism,
        Math.floor(currentParallelism * 0.75)
      );

      if (newParallelism < currentParallelism) {
        return {
          type: ScalingActionType.SCALE_DOWN,
          operatorId,
          currentParallelism,
          targetParallelism: newParallelism,
          reason: `Low watermark lag: ${metrics.watermarkLag}ms`,
          timestamp: Date.now(),
        };
      }
    }

    return null;
  }

  /**
   * Evaluate based on processing latency
   */
  private evaluateLatency(
    operatorId: string,
    policy: ScalingPolicy,
    metrics: OperatorMetrics,
    status: ScalingStatus
  ): ScalingAction | null {
    const currentParallelism = status.currentParallelism.get(operatorId) || 1;

    // Scale up if latency is high
    if (metrics.processingLatency > policy.scaleUpThreshold && currentParallelism < policy.maxParallelism) {
      const newParallelism = Math.min(
        policy.maxParallelism,
        Math.ceil(currentParallelism * 1.5)
      );

      return {
        type: ScalingActionType.SCALE_UP,
        operatorId,
        currentParallelism,
        targetParallelism: newParallelism,
        reason: `High processing latency: ${metrics.processingLatency}ms`,
        timestamp: Date.now(),
      };
    }

    // Scale down if latency is low
    if (metrics.processingLatency < policy.scaleDownThreshold && currentParallelism > policy.minParallelism) {
      const newParallelism = Math.max(
        policy.minParallelism,
        Math.floor(currentParallelism * 0.75)
      );

      if (newParallelism < currentParallelism) {
        return {
          type: ScalingActionType.SCALE_DOWN,
          operatorId,
          currentParallelism,
          targetParallelism: newParallelism,
          reason: `Low processing latency: ${metrics.processingLatency}ms`,
          timestamp: Date.now(),
        };
      }
    }

    return null;
  }

  /**
   * Evaluate using custom logic
   */
  private evaluateCustom(
    operatorId: string,
    policy: ScalingPolicy,
    metrics: OperatorMetrics,
    status: ScalingStatus
  ): ScalingAction | null {
    // Custom evaluation can be implemented based on specific requirements
    // For now, use a combination of all metrics
    const combinedScore = this.calculateCombinedScore(metrics);
    const currentParallelism = status.currentParallelism.get(operatorId) || 1;

    if (combinedScore > policy.scaleUpThreshold && currentParallelism < policy.maxParallelism) {
      return {
        type: ScalingActionType.SCALE_UP,
        operatorId,
        currentParallelism,
        targetParallelism: Math.min(policy.maxParallelism, currentParallelism + 1),
        reason: `High combined score: ${combinedScore.toFixed(2)}`,
        timestamp: Date.now(),
      };
    }

    if (combinedScore < policy.scaleDownThreshold && currentParallelism > policy.minParallelism) {
      return {
        type: ScalingActionType.SCALE_DOWN,
        operatorId,
        currentParallelism,
        targetParallelism: Math.max(policy.minParallelism, currentParallelism - 1),
        reason: `Low combined score: ${combinedScore.toFixed(2)}`,
        timestamp: Date.now(),
      };
    }

    return null;
  }

  /**
   * Calculate combined utilization score
   */
  private calculateCombinedScore(metrics: OperatorMetrics): number {
    // Weighted combination of different metrics
    const cpuWeight = 0.3;
    const queueWeight = 0.4;
    const latencyWeight = 0.3;

    const cpuScore = metrics.cpuUtilization;
    const queueScore = Math.min(1, metrics.queueDepth / 1000); // Normalize queue depth
    const latencyScore = Math.min(1, metrics.processingLatency / 1000); // Normalize latency

    return cpuWeight * cpuScore + queueWeight * queueScore + latencyWeight * latencyScore;
  }
}

export interface ScalingListener {
  onScalingAction(action: ScalingAction): Promise<void>;
}

/**
 * Resource manager for tracking cluster resources
 */
export class ResourceManager {
  private totalSlots: number = 0;
  private availableSlots: number = 0;
  private allocatedSlots: Map<string, number> = new Map();
  private clusterMetrics: ClusterMetrics;

  constructor() {
    this.clusterMetrics = {
      totalSlots: 0,
      availableSlots: 0,
      cpuUtilization: 0,
      memoryUtilization: 0,
    };
  }

  /**
   * Register a worker with available slots
   */
  registerWorker(workerId: string, slots: number): void {
    this.totalSlots += slots;
    this.availableSlots += slots;
    this.updateClusterMetrics();
  }

  /**
   * Unregister a worker
   */
  unregisterWorker(workerId: string): void {
    const slots = this.allocatedSlots.get(workerId) || 0;
    this.totalSlots -= slots;
    this.availableSlots += slots;
    this.allocatedSlots.delete(workerId);
    this.updateClusterMetrics();
  }

  /**
   * Allocate slots to a job
   */
  allocateSlots(jobId: string, count: number): boolean {
    if (this.availableSlots >= count) {
      this.availableSlots -= count;
      this.allocatedSlots.set(jobId, (this.allocatedSlots.get(jobId) || 0) + count);
      this.updateClusterMetrics();
      return true;
    }
    return false;
  }

  /**
   * Release slots from a job
   */
  releaseSlots(jobId: string, count?: number): void {
    const allocated = this.allocatedSlots.get(jobId) || 0;
    const toRelease = count !== undefined ? Math.min(count, allocated) : allocated;
    
    this.allocatedSlots.set(jobId, allocated - toRelease);
    this.availableSlots += toRelease;
    this.updateClusterMetrics();
  }

  /**
   * Get available slots
   */
  getAvailableSlots(): number {
    return this.availableSlots;
  }

  /**
   * Get total slots
   */
  getTotalSlots(): number {
    return this.totalSlots;
  }

  /**
   * Update cluster metrics
   */
  private updateClusterMetrics(): void {
    this.clusterMetrics = {
      totalSlots: this.totalSlots,
      availableSlots: this.availableSlots,
      cpuUtilization: this.totalSlots > 0 
        ? ((this.totalSlots - this.availableSlots) / this.totalSlots) * 100 
        : 0,
      memoryUtilization: 0, // Would be calculated from actual memory usage
    };
  }

  /**
   * Get cluster metrics
   */
  getClusterMetrics(): ClusterMetrics {
    return { ...this.clusterMetrics };
  }
}

export interface ClusterMetrics {
  totalSlots: number;
  availableSlots: number;
  cpuUtilization: number;
  memoryUtilization: number;
}

/**
 * Dynamic graph modifier for rescaling
 */
export class DynamicGraphModifier {
  /**
   * Rescale an operator to a new parallelism
   */
  rescaleOperator(
    operatorId: string,
    newParallelism: number,
    state: RescalingState
  ): RescalingResult {
    // Create rescaling state for the operator
    const operatorState: OperatorRescalingState = {
      operatorId,
      oldParallelism: state.currentParallelism.get(operatorId) || 1,
      newParallelism,
      partitionMapping: this.createPartitionMapping(
        state.currentParallelism.get(operatorId) || 1,
        newParallelism
      ),
      stateRedistribution: [],
      startTime: Date.now(),
    };

    // Redistribute state
    const redistributedState = this.redistributeState(operatorState);

    return {
      operatorId,
      success: true,
      newParallelism,
      redistributedState,
      estimatedDowntime: this.estimateDowntime(operatorState),
    };
  }

  /**
   * Create partition mapping for rescaling
   */
  private createPartitionMapping(
    oldParallelism: number,
    newParallelism: number
  ): Map<number, number[]> {
    const mapping = new Map<number, number[]>();

    if (newParallelism >= oldParallelism) {
      // Scale up: split partitions
      for (let oldPart = 0; oldPart < oldParallelism; oldPart++) {
        const splitCount = Math.ceil(newParallelism / oldParallelism);
        const newParts: number[] = [];
        for (let i = 0; i < splitCount; i++) {
          const newPart = oldPart * splitCount + i;
          if (newPart < newParallelism) {
            newParts.push(newPart);
          }
        }
        mapping.set(oldPart, newParts);
      }
    } else {
      // Scale down: merge partitions
      const mergeRatio = oldParallelism / newParallelism;
      for (let newPart = 0; newPart < newParallelism; newPart++) {
        const startPart = Math.floor(newPart * mergeRatio);
        const endPart = Math.floor((newPart + 1) * mergeRatio);
        const oldParts: number[] = [];
        for (let p = startPart; p < endPart; p++) {
          oldParts.push(p);
        }
        mapping.set(newPart, oldParts);
      }
    }

    return mapping;
  }

  /**
   * Redistribute state across new parallelism
   */
  private redistributeState(state: OperatorRescalingState): Map<number, Uint8Array> {
    const redistributedState = new Map<number, Uint8Array>();
    
    // In a real implementation, this would:
    // 1. Read state from old partitions
    // 2. Redistribute based on partition mapping
    // 3. Write to new partitions
    
    return redistributedState;
  }

  /**
   * Estimate downtime during rescaling
   */
  private estimateDowntime(state: OperatorRescalingState): number {
    // Estimate based on state size and network speed
    const stateSizeMB = 100; // Would be calculated from actual state
    const networkSpeedMBps = 100;
    return (stateSizeMB / networkSpeedMBps) * 1000; // milliseconds
  }

  /**
   * Check if rescaling is safe
   */
  isRescalingSafe(
    operatorId: string,
    newParallelism: number,
    checkpointComplete: boolean
  ): boolean {
    // Can only rescale if we have a recent checkpoint
    return checkpointComplete;
  }
}

export interface RescalingState {
  currentParallelism: Map<string, number>;
  operatorStates: Map<string, Uint8Array>;
}

export interface OperatorRescalingState {
  operatorId: string;
  oldParallelism: number;
  newParallelism: number;
  partitionMapping: Map<number, number[]>;
  stateRedistribution: StateRedistribution[];
  startTime: number;
}

export interface StateRedistribution {
  fromPartition: number;
  toPartition: number;
  stateKey: string;
}

export interface RescalingResult {
  operatorId: string;
  success: boolean;
  newParallelism: number;
  redistributedState: Map<number, Uint8Array>;
  estimatedDowntime: number;
}

/**
 * Scaling metric collector
 */
export class ScalingMetricCollector {
  private metrics: Map<string, OperatorMetrics[]> = new Map();
  private maxHistory: number = 100;

  /**
   * Record metrics for an operator
   */
  recordMetrics(metrics: OperatorMetrics): void {
    if (!this.metrics.has(metrics.operatorId)) {
      this.metrics.set(metrics.operatorId, []);
    }

    const history = this.metrics.get(metrics.operatorId)!;
    history.push(metrics);

    if (history.length > this.maxHistory) {
      history.shift();
    }
  }

  /**
   * Get average metrics over a time window
   */
  getAverageMetrics(operatorId: string, windowMs: number): OperatorMetrics | null {
    const history = this.metrics.get(operatorId);
    if (!history || history.length === 0) return null;

    const cutoff = Date.now() - windowMs;
    const windowMetrics = history.filter(m => m.timestamp >= cutoff);

    if (windowMetrics.length === 0) return null;

    return {
      operatorId,
      inputRate: this.average(windowMetrics.map(m => m.inputRate)),
      outputRate: this.average(windowMetrics.map(m => m.outputRate)),
      processingLatency: this.average(windowMetrics.map(m => m.processingLatency)),
      queueDepth: this.average(windowMetrics.map(m => m.queueDepth)),
      cpuUtilization: this.average(windowMetrics.map(m => m.cpuUtilization)),
      memoryUtilization: this.average(windowMetrics.map(m => m.memoryUtilization)),
      watermarkLag: this.average(windowMetrics.map(m => m.watermarkLag)),
      pendingCheckpoints: this.average(windowMetrics.map(m => m.pendingCheckpoints)),
      backlog: this.average(windowMetrics.map(m => m.backlog)),
      timestamp: Date.now(),
    };
  }

  /**
   * Get trend for a metric
   */
  getTrend(operatorId: string, metricName: keyof OperatorMetrics): 'INCREASING' | 'DECREASING' | 'STABLE' {
    const history = this.metrics.get(operatorId);
    if (!history || history.length < 10) return 'STABLE';

    const recentHalf = history.slice(Math.floor(history.length / 2));
    const olderHalf = history.slice(0, Math.floor(history.length / 2));

    const recentAvg = this.average(recentHalf.map(m => m[metricName] as number));
    const olderAvg = this.average(olderHalf.map(m => m[metricName] as number));

    const change = (recentAvg - olderAvg) / olderAvg;

    if (change > 0.1) return 'INCREASING';
    if (change < -0.1) return 'DECREASING';
    return 'STABLE';
  }

  private average(values: number[]): number {
    if (values.length === 0) return 0;
    return values.reduce((a, b) => a + b, 0) / values.length;
  }
}

/**
 * Kubernetes-based scaler for container orchestration
 */
export class KubernetesScaler {
  private deploymentName: string;
  private namespace: string;
  private minReplicas: number;
  private maxReplicas: number;

  constructor(
    deploymentName: string,
    namespace: string = 'default',
    minReplicas: number = 1,
    maxReplicas: number = 10
  ) {
    this.deploymentName = deploymentName;
    this.namespace = namespace;
    this.minReplicas = minReplicas;
    this.maxReplicas = maxReplicas;
  }

  /**
   * Scale deployment
   */
  async scaleTo(replicas: number): Promise<boolean> {
    const targetReplicas = Math.max(this.minReplicas, Math.min(this.maxReplicas, replicas));
    
    // In real implementation, would call Kubernetes API
    console.log(`Scaling ${this.deploymentName} to ${targetReplicas} replicas`);
    
    return true;
  }

  /**
   * Get current replicas
   */
  async getCurrentReplicas(): Promise<number> {
    // Would call Kubernetes API
    return this.minReplicas;
  }
}
