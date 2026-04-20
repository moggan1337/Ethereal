/**
 * Ethereal - Distributed Stream Processing with Exactly-Once Semantics
 * Flow Control and Backpressure Management
 */

import {
  ChannelMetrics,
  BackpressureConfig,
  BackpressureStrategy,
  FlowControlSignal,
  FlowControlType,
  Watermark,
  StreamRecord,
} from '../types';

/**
 * Flow controller for managing data flow between operators
 */
export class FlowController {
  private channels: Map<string, FlowChannel> = new Map();
  private strategy: BackpressureStrategy;
  private listeners: FlowControlListener[] = [];

  constructor(strategy: BackpressureStrategy = BackpressureStrategy.BLOCKING) {
    this.strategy = strategy;
  }

  /**
   * Register a channel
   */
  registerChannel(channelId: string, sourceId: string, targetId: string): void {
    this.channels.set(channelId, new FlowChannel(channelId, sourceId, targetId));
  }

  /**
   * Unregister a channel
   */
  unregisterChannel(channelId: string): void {
    this.channels.delete(channelId);
  }

  /**
   * Send a record through a channel
   */
  async send(channelId: string, record: StreamRecord): Promise<SendResult> {
    const channel = this.channels.get(channelId);
    if (!channel) {
      return { success: false, reason: 'Channel not found' };
    }

    // Check if channel can accept more data
    const canAccept = channel.canAccept();
    if (!canAccept) {
      return this.handleBackpressure(channel, record);
    }

    // Send the record
    channel.addPendingRecord(record);
    channel.incrementSent();

    // Notify listeners
    this.notifyListeners({
      type: FlowControlType.CREDIT_AVAILABLE,
      channelId,
      value: channel.getAvailableCredit(),
      timestamp: Date.now(),
    });

    return { success: true, recordId: record.id };
  }

  /**
   * Acknowledge a record
   */
  acknowledge(channelId: string, recordId: string): void {
    const channel = this.channels.get(channelId);
    if (channel) {
      channel.removePendingRecord(recordId);
      channel.incrementAcknowledged();
    }
  }

  /**
   * Handle backpressure based on strategy
   */
  private handleBackpressure(channel: FlowChannel, record: StreamRecord): SendResult {
    switch (this.strategy) {
      case BackpressureStrategy.BLOCKING:
        // Block until capacity is available
        return this.waitForCapacity(channel, record);
      
      case BackpressureStrategy.DROPPING:
        // Drop the record
        channel.incrementDropped();
        return { success: false, reason: 'Backpressure: dropping record' };
      
      case BackpressureStrategy.SPILLING:
        // Spill to disk (simplified - would need actual disk implementation)
        channel.spillRecord(record);
        return { success: true, recordId: record.id, spilled: true };
      
      case BackpressureStrategy.ADAPTIVE:
        // Adaptive: combine strategies based on pressure level
        return this.adaptiveBackpressure(channel, record);
      
      default:
        return { success: false, reason: 'Unknown backpressure strategy' };
    }
  }

  /**
   * Wait for channel capacity
   */
  private waitForCapacity(channel: FlowChannel, record: StreamRecord): SendResult {
    // In a real implementation, this would block with a timeout
    // For now, we return a pending status
    return { success: true, recordId: record.id, pending: true };
  }

  /**
   * Adaptive backpressure - dynamically choose strategy based on pressure
   */
  private adaptiveBackpressure(channel: FlowChannel, record: StreamRecord): SendResult {
    const pressure = channel.getPressure();
    
    if (pressure < 0.5) {
      // Low pressure - send normally
      channel.addPendingRecord(record);
      return { success: true, recordId: record.id };
    } else if (pressure < 0.8) {
      // Medium pressure - wait with timeout
      return this.waitForCapacity(channel, record);
    } else {
      // High pressure - drop
      channel.incrementDropped();
      return { success: false, reason: 'High backpressure: dropping record' };
    }
  }

  /**
   * Get channel metrics
   */
  getChannelMetrics(channelId: string): ChannelMetrics | null {
    const channel = this.channels.get(channelId);
    if (!channel) return null;

    return channel.getMetrics();
  }

  /**
   * Get all channel metrics
   */
  getAllMetrics(): Map<string, ChannelMetrics> {
    const metrics = new Map<string, ChannelMetrics>();
    for (const [id, channel] of this.channels) {
      metrics.set(id, channel.getMetrics());
    }
    return metrics;
  }

  /**
   * Configure a channel
   */
  configureChannel(channelId: string, config: ChannelConfig): void {
    const channel = this.channels.get(channelId);
    if (channel) {
      channel.configure(config);
    }
  }

  /**
   * Add a listener for flow control events
   */
  addListener(listener: FlowControlListener): void {
    this.listeners.push(listener);
  }

  /**
   * Remove a listener
   */
  removeListener(listener: FlowControlListener): void {
    const idx = this.listeners.indexOf(listener);
    if (idx >= 0) {
      this.listeners.splice(idx, 1);
    }
  }

  /**
   * Notify listeners of flow control events
   */
  private notifyListeners(signal: FlowControlSignal): void {
    for (const listener of this.listeners) {
      listener.onFlowControlSignal(signal);
    }
  }
}

export interface SendResult {
  success: boolean;
  recordId?: string;
  reason?: string;
  pending?: boolean;
  spilled?: boolean;
}

export interface ChannelConfig {
  bufferSize: number;
  highWatermark: number;
  lowWatermark: number;
  timeout: number;
}

/**
 * Individual flow channel
 */
export class FlowChannel {
  private channelId: string;
  private sourceId: string;
  private targetId: string;
  private bufferSize: number;
  private highWatermark: number;
  private lowWatermark: number;
  private timeout: number;

  private pendingRecords: Map<string, StreamRecord> = new Map();
  private spilledRecords: StreamRecord[] = [];
  private sentCount: number = 0;
  private acknowledgedCount: number = 0;
  private droppedCount: number = 0;
  private lastUpdateTime: number = Date.now();
  private watermark: Watermark = { timestamp: 0, source: '', isIdle: false };

  constructor(channelId: string, sourceId: string, targetId: string) {
    this.channelId = channelId;
    this.sourceId = sourceId;
    this.targetId = targetId;
    this.bufferSize = 1000;
    this.highWatermark = 800;
    this.lowWatermark = 200;
    this.timeout = 30000;
  }

  /**
   * Configure channel parameters
   */
  configure(config: ChannelConfig): void {
    this.bufferSize = config.bufferSize;
    this.highWatermark = config.highWatermark;
    this.lowWatermark = config.lowWatermark;
    this.timeout = config.timeout;
  }

  /**
   * Check if channel can accept more data
   */
  canAccept(): boolean {
    return this.pendingRecords.size < this.bufferSize;
  }

  /**
   * Check if channel is under backpressure
   */
  isUnderBackpressure(): boolean {
    return this.pendingRecords.size >= this.highWatermark;
  }

  /**
   * Get pressure level (0-1)
   */
  getPressure(): number {
    return this.pendingRecords.size / this.bufferSize;
  }

  /**
   * Add a pending record
   */
  addPendingRecord(record: StreamRecord): void {
    this.pendingRecords.set(record.id, record);
    this.lastUpdateTime = Date.now();
  }

  /**
   * Remove a pending record
   */
  removePendingRecord(recordId: string): void {
    this.pendingRecords.delete(recordId);
    this.lastUpdateTime = Date.now();
  }

  /**
   * Spill a record to disk
   */
  spillRecord(record: StreamRecord): void {
    this.spilledRecords.push(record);
  }

  /**
   * Retrieve spilled records
   */
  retrieveSpilledRecords(): StreamRecord[] {
    const records = [...this.spilledRecords];
    this.spilledRecords = [];
    return records;
  }

  /**
   * Get available credit
   */
  getAvailableCredit(): number {
    return Math.max(0, this.bufferSize - this.pendingRecords.size);
  }

  /**
   * Increment sent counter
   */
  incrementSent(): void {
    this.sentCount++;
  }

  /**
   * Increment acknowledged counter
   */
  incrementAcknowledged(): void {
    this.acknowledgedCount++;
  }

  /**
   * Increment dropped counter
   */
  incrementDropped(): void {
    this.droppedCount++;
  }

  /**
   * Update watermark
   */
  updateWatermark(watermark: Watermark): void {
    this.watermark = watermark;
  }

  /**
   * Get channel metrics
   */
  getMetrics(): ChannelMetrics {
    const now = Date.now();
    const elapsed = (now - this.lastUpdateTime) / 1000;
    const throughput = elapsed > 0 ? this.sentCount / elapsed : 0;

    return {
      channelId: this.channelId,
      pendingRecords: this.pendingRecords.size,
      throughput,
      latency: now - this.lastUpdateTime,
      utilization: this.getPressure(),
      watermark: this.watermark,
    };
  }

  /**
   * Get pending records
   */
  getPendingRecords(): StreamRecord[] {
    return Array.from(this.pendingRecords.values());
  }

  /**
   * Check for timed out records
   */
  getTimedOutRecords(): StreamRecord[] {
    const now = Date.now();
    const timedOut: StreamRecord[] = [];
    
    for (const [id, record] of this.pendingRecords) {
      if (now - record.processingTime > this.timeout) {
        timedOut.push(record);
      }
    }
    
    return timedOut;
  }

  /**
   * Clear all records
   */
  clear(): void {
    this.pendingRecords.clear();
    this.spilledRecords = [];
  }
}

export interface FlowControlListener {
  onFlowControlSignal(signal: FlowControlSignal): void;
}

/**
 * Credit-based flow control
 */
export class CreditBasedFlowControl implements FlowControlListener {
  private credits: Map<string, number> = new Map();
  private pendingRequests: Map<string, number> = new Map();
  private minCredits: number = 10;
  private maxCredits: number = 100;

  /**
   * Initialize credits for a channel
   */
  initializeCredits(channelId: string, credits: number = 50): void {
    this.credits.set(channelId, Math.min(credits, this.maxCredits));
  }

  /**
   * Request credits from a channel
   */
  requestCredits(channelId: string, amount: number): void {
    const current = this.pendingRequests.get(channelId) || 0;
    this.pendingRequests.set(channelId, current + amount);
  }

  /**
   * Grant credits to a channel
   */
  grantCredits(channelId: string, amount: number): void {
    const current = this.credits.get(channelId) || 0;
    const newCredits = Math.min(current + amount, this.maxCredits);
    this.credits.set(channelId, newCredits);
  }

  /**
   * Consume credits
   */
  consumeCredits(channelId: string, amount: number): boolean {
    const available = this.credits.get(channelId) || 0;
    if (available >= amount) {
      this.credits.set(channelId, available - amount);
      return true;
    }
    return false;
  }

  /**
   * Get available credits
   */
  getAvailableCredits(channelId: string): number {
    return this.credits.get(channelId) || 0;
  }

  /**
   * Handle flow control signals
   */
  onFlowControlSignal(signal: FlowControlSignal): void {
    switch (signal.type) {
      case FlowControlType.CREDIT_AVAILABLE:
        this.grantCredits(signal.channelId, signal.value);
        break;
      case FlowControlType.CREDIT_REQUEST:
        this.requestCredits(signal.channelId, signal.value);
        break;
      case FlowControlType.PAUSE:
        this.credits.set(signal.channelId, 0);
        break;
      case FlowControlType.RESUME:
        this.initializeCredits(signal.channelId, this.minCredits);
        break;
    }
  }
}

/**
 * Adaptive rate controller for dynamic throughput adjustment
 */
export class AdaptiveRateController {
  private targetUtilization: number;
  private currentRate: number = 0;
  private minRate: number = 1;
  private maxRate: number = 10000;
  private adjustmentFactor: number = 0.1;
  private measurements: RateMeasurement[] = [];
  private maxMeasurements: number = 100;

  constructor(targetUtilization: number = 0.7) {
    this.targetUtilization = targetUtilization;
  }

  /**
   * Record a measurement
   */
  recordMeasurement(utilization: number, throughput: number): void {
    this.measurements.push({
      utilization,
      throughput,
      timestamp: Date.now(),
    });

    if (this.measurements.length > this.maxMeasurements) {
      this.measurements.shift();
    }
  }

  /**
   * Calculate adjusted rate based on measurements
   */
  adjustRate(): number {
    if (this.measurements.length === 0) {
      return this.currentRate;
    }

    // Calculate average utilization
    const avgUtilization = this.measurements.reduce(
      (sum, m) => sum + m.utilization,
      0
    ) / this.measurements.length;

    // Calculate adjustment
    const utilizationError = this.targetUtilization - avgUtilization;
    const adjustment = utilizationError * this.adjustmentFactor * this.currentRate;

    // Apply adjustment with bounds
    this.currentRate = Math.max(
      this.minRate,
      Math.min(this.maxRate, this.currentRate + adjustment)
    );

    // Clear old measurements
    const cutoff = Date.now() - 60000;
    this.measurements = this.measurements.filter(m => m.timestamp >= cutoff);

    return this.currentRate;
  }

  /**
   * Get current rate
   */
  getCurrentRate(): number {
    return this.currentRate;
  }

  /**
   * Set rate directly
   */
  setRate(rate: number): void {
    this.currentRate = Math.max(this.minRate, Math.min(this.maxRate, rate));
  }
}

interface RateMeasurement {
  utilization: number;
  throughput: number;
  timestamp: number;
}

/**
 * Backpressure detector
 */
export class BackpressureDetector {
  private operators: Map<string, OperatorPressure> = new Map();
  private windowSize: number = 10;
  private thresholds = {
    low: 0.5,
    medium: 0.7,
    high: 0.9,
  };

  /**
   * Record operator pressure
   */
  recordPressure(operatorId: string, pressure: number): void {
    if (!this.operators.has(operatorId)) {
      this.operators.set(operatorId, {
        operatorId,
        measurements: [],
        currentLevel: 'NORMAL',
      });
    }

    const op = this.operators.get(operatorId)!;
    op.measurements.push(pressure);

    if (op.measurements.length > this.windowSize) {
      op.measurements.shift();
    }

    // Calculate level
    const avgPressure = op.measurements.reduce((a, b) => a + b, 0) / op.measurements.length;
    
    if (avgPressure >= this.thresholds.high) {
      op.currentLevel = 'HIGH';
    } else if (avgPressure >= this.thresholds.medium) {
      op.currentLevel = 'MEDIUM';
    } else if (avgPressure >= this.thresholds.low) {
      op.currentLevel = 'LOW';
    } else {
      op.currentLevel = 'NORMAL';
    }
  }

  /**
   * Get pressure level for an operator
   */
  getPressureLevel(operatorId: string): PressureLevel {
    return this.operators.get(operatorId)?.currentLevel || 'NORMAL';
  }

  /**
   * Get all operators with backpressure
   */
  getOperatorsWithBackpressure(): string[] {
    const result: string[] = [];
    for (const [id, op] of this.operators) {
      if (op.currentLevel !== 'NORMAL') {
        result.push(id);
      }
    }
    return result;
  }

  /**
   * Get detailed pressure info
   */
  getPressureInfo(operatorId: string): OperatorPressure | null {
    return this.operators.get(operatorId) || null;
  }
}

export interface OperatorPressure {
  operatorId: string;
  measurements: number[];
  currentLevel: PressureLevel;
}

export type PressureLevel = 'NORMAL' | 'LOW' | 'MEDIUM' | 'HIGH';

/**
 * Queue manager for bounded channels
 */
export class BoundedQueue<T> {
  private queue: T[] = [];
  private capacity: number;
  private droppedCount: number = 0;
  private策略: DropStrategy;

  constructor(capacity: number, strategy: DropStrategy = DropStrategy.TAIL_DROP) {
    this.capacity = capacity;
    this.策略 = strategy;
  }

  /**
   * Add an element
   */
  enqueue(element: T): boolean {
    if (this.queue.length >= this.capacity) {
      switch (this.策略) {
        case DropStrategy.TAIL_DROP:
          this.droppedCount++;
          return false;
        case DropStrategy.HEAD_DROP:
          this.queue.shift();
          this.queue.push(element);
          return true;
        case DropStrategy.NONE:
          return false;
      }
    }
    this.queue.push(element);
    return true;
  }

  /**
   * Remove and return the first element
   */
  dequeue(): T | undefined {
    return this.queue.shift();
  }

  /**
   * Peek at the first element
   */
  peek(): T | undefined {
    return this.queue[0];
  }

  /**
   * Get current size
   */
  size(): number {
    return this.queue.length;
  }

  /**
   * Get remaining capacity
   */
  remainingCapacity(): number {
    return Math.max(0, this.capacity - this.queue.length);
  }

  /**
   * Check if empty
   */
  isEmpty(): boolean {
    return this.queue.length === 0;
  }

  /**
   * Check if full
   */
  isFull(): boolean {
    return this.queue.length >= this.capacity;
  }

  /**
   * Get drop count
   */
  getDroppedCount(): number {
    return this.droppedCount;
  }

  /**
   * Clear the queue
   */
  clear(): void {
    this.queue = [];
  }

  /**
   * Get all elements
   */
  toArray(): T[] {
    return [...this.queue];
  }
}

export enum DropStrategy {
  NONE = 'NONE',
  TAIL_DROP = 'TAIL_DROP',
  HEAD_DROP = 'HEAD_DROP',
}

/**
 * Token bucket rate limiter
 */
export class TokenBucketRateLimiter {
  private tokens: number;
  private maxTokens: number;
  private refillRate: number; // tokens per second
  private lastRefillTime: number;
  private burstCapacity: number;

  constructor(
    rate: number,
    burstCapacity: number = rate
  ) {
    this.refillRate = rate;
    this.maxTokens = burstCapacity;
    this.tokens = burstCapacity;
    this.burstCapacity = burstCapacity;
    this.lastRefillTime = Date.now();
  }

  /**
   * Try to acquire tokens
   */
  tryAcquire(count: number = 1): boolean {
    this.refill();

    if (this.tokens >= count) {
      this.tokens -= count;
      return true;
    }
    return false;
  }

  /**
   * Refill tokens based on elapsed time
   */
  private refill(): void {
    const now = Date.now();
    const elapsed = (now - this.lastRefillTime) / 1000;
    const tokensToAdd = elapsed * this.refillRate;

    this.tokens = Math.min(this.maxTokens, this.tokens + tokensToAdd);
    this.lastRefillTime = now;
  }

  /**
   * Get available tokens
   */
  getAvailableTokens(): number {
    this.refill();
    return this.tokens;
  }

  /**
   * Set rate
   */
  setRate(rate: number): void {
    this.refillRate = rate;
    this.maxTokens = rate;
    this.tokens = Math.min(this.tokens, this.maxTokens);
  }
}
