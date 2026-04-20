/**
 * Ethereal - Distributed Stream Processing with Exactly-Once Semantics
 * Time and Watermark Management
 */

import { 
  Watermark, 
  EventTime, 
  WatermarkStrategy, 
  StreamRecord,
  RecordId 
} from '../types';

/**
 * Monotonically increasing logical time for event ordering
 */
export class LogicalTime {
  private currentTime: number = 0;
  private sourceTimes: Map<string, number> = new Map();
  private readonly maxDrift: number;

  constructor(maxDriftMs: number = 5000) {
    this.maxDrift = maxDriftMs;
  }

  /**
   * Advance time for a specific source
   */
  advanceTime(source: string, timestamp: number): void {
    const currentSourceTime = this.sourceTimes.get(source) || 0;
    if (timestamp > currentSourceTime) {
      this.sourceTimes.set(source, timestamp);
      // Advance global logical time if within acceptable drift
      const maxSourceTime = this.getMaxSourceTime();
      if (maxSourceTime - timestamp <= this.maxDrift) {
        this.currentTime = Math.max(this.currentTime, timestamp);
      }
    }
  }

  /**
   * Get current logical time
   */
  getCurrentTime(): number {
    return this.currentTime;
  }

  /**
   * Get the maximum timestamp across all sources
   */
  getMaxSourceTime(): number {
    let max = 0;
    for (const time of this.sourceTimes.values()) {
      max = Math.max(max, time);
    }
    return max;
  }

  /**
   * Get time for a specific source
   */
  getSourceTime(source: string): number {
    return this.sourceTimes.get(source) || 0;
  }

  /**
   * Check if a timestamp is late (before current watermark)
   */
  isLate(timestamp: number, watermarkTimestamp: number): boolean {
    return timestamp < watermarkTimestamp;
  }

  /**
   * Serialize for checkpointing
   */
  toBytes(): Uint8Array {
    const encoder = new TextEncoder();
    const data = JSON.stringify({
      currentTime: this.currentTime,
      sourceTimes: Array.from(this.sourceTimes.entries()),
    });
    return encoder.encode(data);
  }

  /**
   * Restore from checkpoint
   */
  static fromBytes(bytes: Uint8Array): LogicalTime {
    const decoder = new TextDecoder();
    const data = JSON.parse(decoder.decode(bytes));
    const time = new LogicalTime();
    time.currentTime = data.currentTime;
    time.sourceTimes = new Map(data.sourceTimes);
    return time;
  }
}

/**
 * Watermark generator with configurable strategies
 */
export class WatermarkGenerator {
  private watermarkStrategy: WatermarkStrategy;
  private allowedLateness: number;
  private sourceWatermarks: Map<string, Watermark> = new Map();
  private lastEmittedWatermark: Watermark | null = null;
  private idleTimeout: number;
  private idleSources: Set<string> = new Set();
  private watermarkInterval: number;
  private watermarkEmitter: ((wm: Watermark) => void) | null = null;
  private intervalHandle: ReturnType<typeof setInterval> | null = null;

  constructor(
    watermarkStrategy: WatermarkStrategy = WatermarkStrategy.PERMISSIVE,
    allowedLatenessMs: number = 0,
    idleTimeoutMs: number = 30000,
    watermarkIntervalMs: number = 200
  ) {
    this.watermarkStrategy = watermarkStrategy;
    this.allowedLateness = allowedLatenessMs;
    this.idleTimeout = idleTimeoutMs;
    this.watermarkInterval = watermarkIntervalMs;
  }

  /**
   * Start periodic watermark emission
   */
  start(emitter: (wm: Watermark) => void): void {
    this.watermarkEmitter = emitter;
    this.intervalHandle = setInterval(() => {
      this.emitPeriodicWatermark();
    }, this.watermarkInterval);
  }

  /**
   * Stop watermark emission
   */
  stop(): void {
    if (this.intervalHandle) {
      clearInterval(this.intervalHandle);
      this.intervalHandle = null;
    }
    this.watermarkEmitter = null;
  }

  /**
   * Record event time from a source
   */
  recordEvent(timestamp: number, source: string): Watermark | null {
    const previousWatermark = this.sourceWatermarks.get(source);
    const isIdle = this.idleSources.has(source);
    
    // Don't advance watermark for idle sources
    if (isIdle) {
      return null;
    }

    // Only advance if timestamp is monotonically increasing
    if (previousWatermark && timestamp <= previousWatermark.timestamp) {
      return null;
    }

    const watermark: Watermark = {
      timestamp,
      source,
      isIdle: false,
    };

    this.sourceWatermarks.set(source, watermark);
    
    // Check if we should emit new watermark
    const newWatermark = this.computeWatermark();
    if (!this.lastEmittedWatermark || newWatermark.timestamp > this.lastEmittedWatermark.timestamp) {
      this.lastEmittedWatermark = newWatermark;
      if (this.watermarkEmitter) {
        this.watermarkEmitter(newWatermark);
      }
      return newWatermark;
    }

    return null;
  }

  /**
   * Mark a source as idle (no more data expected)
   */
  markSourceIdle(source: string): void {
    this.idleSources.add(source);
    const watermark: Watermark = {
      timestamp: this.getCurrentWatermarkTimestamp(),
      source,
      isIdle: true,
    };
    this.sourceWatermarks.set(source, watermark);
  }

  /**
   * Mark a source as active again
   */
  markSourceActive(source: string): void {
    this.idleSources.delete(source);
  }

  /**
   * Get current watermark timestamp
   */
  getCurrentWatermarkTimestamp(): number {
    if (this.sourceWatermarks.size === 0) {
      return -Infinity;
    }
    return this.computeWatermark().timestamp;
  }

  /**
   * Get current watermark
   */
  getCurrentWatermark(): Watermark {
    return this.computeWatermark();
  }

  /**
   * Compute the minimum watermark across all active sources
   */
  private computeWatermark(): Watermark {
    const activeSources = Array.from(this.sourceWatermarks.entries())
      .filter(([_, wm]) => !wm.isIdle);

    if (activeSources.length === 0) {
      // All sources are idle, use the minimum watermark
      const allWatermarks = Array.from(this.sourceWatermarks.values());
      if (allWatermarks.length === 0) {
        return { timestamp: -Infinity, source: 'system', isIdle: false };
      }
      return allWatermarks.reduce((min, wm) => 
        wm.timestamp < min.timestamp ? wm : min
      );
    }

    // Return minimum timestamp across active sources
    return activeSources.reduce((min, [source, wm]) =>
      wm.timestamp < min.timestamp ? { ...wm, source } : min,
      { timestamp: Infinity, source: '', isIdle: false }
    );
  }

  /**
   * Emit watermark on interval
   */
  private emitPeriodicWatermark(): void {
    const watermark = this.computeWatermark();
    if (watermark.timestamp !== -Infinity && 
        (!this.lastEmittedWatermark || watermark.timestamp > this.lastEmittedWatermark.timestamp)) {
      this.lastEmittedWatermark = watermark;
      this.watermarkEmitter?.(watermark);
    }

    // Check for idle sources timeout
    const now = Date.now();
    for (const source of this.idleSources) {
      const wm = this.sourceWatermarks.get(source);
      if (wm && !wm.isIdle) {
        this.markSourceIdle(source);
      }
    }
  }

  /**
   * Check if a record should be considered late
   */
  isRecordLate(record: StreamRecord): boolean {
    const watermarkTimestamp = this.getCurrentWatermarkTimestamp();
    
    switch (this.watermarkStrategy) {
      case WatermarkStrategy.STRICT:
        return record.eventTime.timestamp <= watermarkTimestamp;
      
      case WatermarkStrategy.PERMISSIVE:
        return record.eventTime.timestamp < watermarkTimestamp;
      
      case WatermarkStrategy.ALLOWED_LATENESS:
        return record.eventTime.timestamp < watermarkTimestamp - this.allowedLateness;
      
      default:
        return false;
    }
  }

  /**
   * Get allowed lateness window
   */
  getAllowedLateness(): number {
    return this.allowedLateness;
  }

  /**
   * Get watermark strategy
   */
  getStrategy(): WatermarkStrategy {
    return this.watermarkStrategy;
  }
}

/**
 * Timestamp assigner with watermark extraction
 */
export class TimestampAssigner<T> {
  private timestampExtractor: (record: T) => number;
  private watermarkGenerator: WatermarkGenerator;
  private maxOutOfOrderness: number;

  constructor(
    timestampExtractor: (record: T) => number,
    maxOutOfOrdernessMs: number = 5000,
    strategy: WatermarkStrategy = WatermarkStrategy.PERMISSIVE,
    allowedLatenessMs: number = 0
  ) {
    this.timestampExtractor = timestampExtractor;
    this.maxOutOfOrderness = maxOutOfOrdernessMs;
    this.watermarkGenerator = new WatermarkGenerator(strategy, allowedLatenessMs);
  }

  /**
   * Extract timestamp and update watermark
   */
  extractTimestamp(record: T, source: string): number {
    const timestamp = this.timestampExtractor(record);
    this.watermarkGenerator.recordEvent(timestamp, source);
    return timestamp;
  }

  /**
   * Get current watermark
   */
  getCurrentWatermark(): Watermark {
    return this.watermarkGenerator.getCurrentWatermark();
  }

  /**
   * Check if record is late
   */
  isLate(record: StreamRecord): boolean {
    return this.watermarkGenerator.isRecordLate(record);
  }

  /**
   * Start watermark generation
   */
  start(emitter: (wm: Watermark) => void): void {
    this.watermarkGenerator.start(emitter);
  }

  /**
   * Stop watermark generation
   */
  stop(): void {
    this.watermarkGenerator.stop();
  }

  /**
   * Mark source as idle
   */
  markIdle(source: string): void {
    this.watermarkGenerator.markSourceIdle(source);
  }
}

/**
 * Out-of-order buffer for handling late events
 */
export class OutOfOrderBuffer<T> {
  private buffer: Map<number, StreamRecord<T>[]> = new Map();
  private allowedLateness: number;
  private watermarkTimestamp: number = -Infinity;
  private lateRecordsHandler: ((record: StreamRecord<T>) => void) | null = null;
  private droppedLateRecords: number = 0;

  constructor(allowedLatenessMs: number = 0) {
    this.allowedLateness = allowedLatenessMs;
  }

  /**
   * Add a record to the buffer
   */
  add(record: StreamRecord<T>): boolean {
    const eventTime = record.eventTime.timestamp;
    
    // Check if record is late and should be dropped
    if (eventTime < this.watermarkTimestamp - this.allowedLateness) {
      this.droppedLateRecords++;
      this.lateRecordsHandler?.(record);
      return false;
    }

    // Add to buffer
    if (!this.buffer.has(eventTime)) {
      this.buffer.set(eventTime, []);
    }
    this.buffer.get(eventTime)!.push(record);
    
    return true;
  }

  /**
   * Advance watermark and get ready-to-process records
   */
  advanceWatermark(watermark: Watermark): StreamRecord<T>[] {
    this.watermarkTimestamp = watermark.timestamp;
    
    const readyRecords: StreamRecord<T>[] = [];
    const keysToRemove: number[] = [];

    for (const [timestamp, records] of this.buffer.entries()) {
      if (timestamp <= watermark.timestamp) {
        readyRecords.push(...records);
        keysToRemove.push(timestamp);
      }
    }

    // Clean up processed records
    for (const key of keysToRemove) {
      this.buffer.delete(key);
    }

    // Sort by timestamp
    readyRecords.sort((a, b) => a.eventTime.timestamp - b.eventTime.timestamp);

    return readyRecords;
  }

  /**
   * Get buffer size
   */
  getBufferSize(): number {
    let size = 0;
    for (const records of this.buffer.values()) {
      size += records.length;
    }
    return size;
  }

  /**
   * Get count of dropped late records
   */
  getDroppedLateCount(): number {
    return this.droppedLateRecords;
  }

  /**
   * Set late records handler
   */
  setLateRecordsHandler(handler: (record: StreamRecord<T>) => void): void {
    this.lateRecordsHandler = handler;
  }

  /**
   * Clear the buffer
   */
  clear(): void {
    this.buffer.clear();
  }

  /**
   * Checkpoint the buffer state
   */
  checkpoint(): Uint8Array {
    const data = {
      watermarkTimestamp: this.watermarkTimestamp,
      buffer: Array.from(this.buffer.entries()),
      droppedLateRecords: this.droppedLateRecords,
    };
    return new TextEncoder().encode(JSON.stringify(data));
  }

  /**
   * Restore from checkpoint
   */
  restore(bytes: Uint8Array): void {
    const decoder = new TextDecoder();
    const data = JSON.parse(decoder.decode(bytes));
    this.watermarkTimestamp = data.watermarkTimestamp;
    this.buffer = new Map(data.buffer);
    this.droppedLateRecords = data.droppedLateRecords;
  }
}

/**
 * Session window manager for handling session gaps
 */
export class SessionWindowManager<T> {
  private sessions: Map<string, SessionWindow> = new Map();
  private gap: number;
  private maxGap: number;
  private timestampExtractor: (record: T) => number;

  constructor(
    gapMs: number,
    maxGapMs: number = gapMs * 2,
    timestampExtractor: (record: T) => number
  ) {
    this.gap = gapMs;
    this.maxGap = maxGapMs;
    this.timestampExtractor = timestampExtractor;
  }

  /**
   * Process a record and create/merge sessions as needed
   */
  processRecord(
    record: T,
    key: string,
    watermark: Watermark
  ): SessionWindow[] {
    const timestamp = this.timestampExtractor(record);
    const closedSessions: SessionWindow[] = [];

    // Find existing sessions that should be closed
    const existingSessions = this.sessions.get(key) || [];
    const newSessions: SessionWindow[] = [];
    const mergedSessions: SessionWindow[] = [];

    for (const session of existingSessions) {
      if (timestamp - session.end < this.gap) {
        // Extend existing session
        session.end = Math.max(session.end, timestamp);
        session.lastActivity = timestamp;
        mergedSessions.push(session);
      } else {
        // Close session if gap exceeds threshold
        if (timestamp - session.end >= this.maxGap) {
          closedSessions.push(session);
        } else {
          newSessions.push(session);
        }
      }
    }

    // Create new session for this record
    const newSession: SessionWindow = {
      id: `${key}-${timestamp}`,
      key,
      start: timestamp,
      end: timestamp,
      lastActivity: timestamp,
      gap: this.gap,
    };
    mergedSessions.push(newSession);

    // Update sessions map
    this.sessions.set(key, [...newSessions, ...mergedSessions]);

    // Check for sessions that should be closed based on watermark
    const watermarkSessions = this.sessions.get(key) || [];
    for (const session of watermarkSessions) {
      if (watermark.timestamp - session.lastActivity >= this.gap) {
        if (!closedSessions.find(s => s.id === session.id)) {
          closedSessions.push(session);
        }
      }
    }

    // Remove closed sessions
    for (const closed of closedSessions) {
      const idx = (this.sessions.get(key) || []).findIndex(s => s.id === closed.id);
      if (idx >= 0) {
        this.sessions.get(key)!.splice(idx, 1);
      }
    }

    return closedSessions;
  }

  /**
   * Get all active sessions for a key
   */
  getActiveSessions(key: string): SessionWindow[] {
    return this.sessions.get(key) || [];
  }

  /**
   * Close all sessions
   */
  closeAllSessions(): SessionWindow[] {
    const allSessions: SessionWindow[] = [];
    for (const sessions of this.sessions.values()) {
      allSessions.push(...sessions);
    }
    this.sessions.clear();
    return allSessions;
  }

  /**
   * Get session gap
   */
  getGap(): number {
    return this.gap;
  }
}

export interface SessionWindow {
  id: string;
  key: string;
  start: number;
  end: number;
  lastActivity: number;
  gap: number;
}

/**
 * Event time timer service for scheduling callbacks
 */
export class EventTimeTimerService {
  private processingTimers: Map<string, Map<number, TimerCallback>> = new Map();
  private eventTimers: Map<string, Map<number, TimerCallback>> = new Map();
  private watermark: Watermark = { timestamp: -Infinity, source: 'system', isIdle: false };

  /**
   * Register a processing time timer
   */
  registerProcessingTimeTimer(key: string, timestamp: number, callback: TimerCallback): void {
    if (!this.processingTimers.has(key)) {
      this.processingTimers.set(key, new Map());
    }
    this.processingTimers.get(key)!.set(timestamp, callback);
  }

  /**
   * Register an event time timer
   */
  registerEventTimeTimer(key: string, timestamp: number, callback: TimerCallback): void {
    if (!this.eventTimers.has(key)) {
      this.eventTimers.set(key, new Map());
    }
    this.eventTimers.get(key)!.set(timestamp, callback);
  }

  /**
   * Delete a processing time timer
   */
  deleteProcessingTimeTimer(key: string, timestamp: number): void {
    this.processingTimers.get(key)?.delete(timestamp);
  }

  /**
   * Delete an event time timer
   */
  deleteEventTimeTimer(key: string, timestamp: number): void {
    this.eventTimers.get(key)?.delete(timestamp);
  }

  /**
   * Advance watermark and fire eligible event time timers
   */
  advanceWatermark(watermark: Watermark): TimerCallback[] {
    this.watermark = watermark;
    const firedCallbacks: TimerCallback[] = [];
    const toRemove: [string, number][] = [];

    for (const [key, timers] of this.eventTimers.entries()) {
      for (const [timestamp, callback] of timers.entries()) {
        if (timestamp <= watermark.timestamp) {
          firedCallbacks.push(callback);
          toRemove.push([key, timestamp]);
        }
      }
    }

    // Remove fired timers
    for (const [key, timestamp] of toRemove) {
      this.eventTimers.get(key)?.delete(timestamp);
    }

    return firedCallbacks;
  }

  /**
   * Fire processing time timers that are due
   */
  fireProcessingTimeTimers(): TimerCallback[] {
    const now = Date.now();
    const firedCallbacks: TimerCallback[] = [];
    const toRemove: [string, number][] = [];

    for (const [key, timers] of this.processingTimers.entries()) {
      for (const [timestamp, callback] of timers.entries()) {
        if (timestamp <= now) {
          firedCallbacks.push(callback);
          toRemove.push([key, timestamp]);
        }
      }
    }

    for (const [key, timestamp] of toRemove) {
      this.processingTimers.get(key)?.delete(timestamp);
    }

    return firedCallbacks;
  }

  /**
   * Get current watermark
   */
  currentWatermark(): number {
    return this.watermark.timestamp;
  }

  /**
   * Get pending timer count
   */
  getPendingTimerCount(): number {
    let count = 0;
    for (const timers of this.processingTimers.values()) {
      count += timers.size;
    }
    for (const timers of this.eventTimers.values()) {
      count += timers.size;
    }
    return count;
  }
}

type TimerCallback = () => void;
