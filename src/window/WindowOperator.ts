/**
 * Ethereal - Distributed Stream Processing with Exactly-Once Semantics
 * Window Operators - Tumbling, Sliding, Session, Count Windows
 */

import {
  Window,
  WindowType,
  TumblingWindow,
  SlidingWindow,
  SessionWindow,
  CountWindow,
  WindowAssigner,
  WindowTrigger,
  TriggerContext,
  TriggerResult,
  Watermark,
  WatermarkStrategy,
  StreamRecord,
  RecordId,
  WindowedDataStream,
  WindowFunction,
  WindowContext,
  OutputCollector,
} from '../types';
import { OutOfOrderBuffer, SessionWindowManager } from '../core/Time';
import { WindowStateManager } from '../checkpoint/StateBackend';

/**
 * Base window assigner interface
 */
export interface WindowAssignerInterface<T> {
  assignWindows(record: StreamRecord<T>): Window[];
  getWindowType(): WindowType;
  getAllowedLateness(): number;
}

/**
 * Tumbling window assigner - fixed-size, non-overlapping windows
 */
export class TumblingWindowAssigner<T> implements WindowAssignerInterface<T> {
  private windowSize: number;
  private offset: number;
  private allowedLateness: number;

  constructor(windowSizeMs: number, offsetMs: number = 0, allowedLatenessMs: number = 0) {
    this.windowSize = windowSizeMs;
    this.offset = offsetMs;
    this.allowedLateness = allowedLatenessMs;
  }

  /**
   * Assign a record to a tumbling window
   */
  assignWindows(record: StreamRecord<T>): Window[] {
    const timestamp = record.eventTime.timestamp;
    const windowStart = this.getWindowStart(timestamp);
    const windowEnd = windowStart + this.windowSize;

    const window: TumblingWindow = {
      id: `tumbling-${windowStart}-${windowEnd}`,
      type: WindowType.TUMBLING,
      start: windowStart,
      end: windowEnd,
    };

    return [window];
  }

  /**
   * Get the start time of the window containing a timestamp
   */
  private getWindowStart(timestamp: number): number {
    return Math.floor((timestamp - this.offset) / this.windowSize) * this.windowSize + this.offset;
  }

  getWindowType(): WindowType {
    return WindowType.TUMBLING;
  }

  getAllowedLateness(): number {
    return this.allowedLateness;
  }

  /**
   * Get all window boundaries within a time range
   */
  getWindowsInRange(startTime: number, endTime: number): Window[] {
    const windows: Window[] = [];
    const firstWindowStart = this.getWindowStart(startTime);
    
    for (let windowStart = firstWindowStart; windowStart < endTime; windowStart += this.windowSize) {
      windows.push({
        id: `tumbling-${windowStart}-${windowStart + this.windowSize}`,
        type: WindowType.TUMBLING,
        start: windowStart,
        end: windowStart + this.windowSize,
      });
    }

    return windows;
  }
}

/**
 * Sliding window assigner - overlapping windows with fixed slide interval
 */
export class SlidingWindowAssigner<T> implements WindowAssignerInterface<T> {
  private windowSize: number;
  private slideInterval: number;
  private offset: number;
  private allowedLateness: number;

  constructor(
    windowSizeMs: number,
    slideIntervalMs: number,
    offsetMs: number = 0,
    allowedLatenessMs: number = 0
  ) {
    this.windowSize = windowSizeMs;
    this.slideInterval = slideIntervalMs;
    this.offset = offsetMs;
    this.allowedLateness = allowedLatenessMs;
  }

  /**
   * Assign a record to all overlapping sliding windows
   */
  assignWindows(record: StreamRecord<T>): Window[] {
    const timestamp = record.eventTime.timestamp;
    const windows: Window[] = [];
    
    // Calculate the earliest window start
    const earliestWindowStart = this.getEarliestWindowStart(timestamp);
    
    // Generate all windows that contain this timestamp
    for (
      let windowStart = earliestWindowStart;
      windowStart <= timestamp;
      windowStart += this.slideInterval
    ) {
      windows.push({
        id: `sliding-${windowStart}-${windowStart + this.windowSize}`,
        type: WindowType.SLIDING,
        start: windowStart,
        end: windowStart + this.windowSize,
      } as SlidingWindow);
    }

    return windows;
  }

  /**
   * Get the earliest window start that could contain a timestamp
   */
  private getEarliestWindowStart(timestamp: number): number {
    const adjusted = timestamp - this.offset;
    const numWindowsBack = Math.floor((this.windowSize - 1) / this.slideInterval);
    return (
      Math.floor(adjusted / this.slideInterval) * this.slideInterval -
      numWindowsBack * this.slideInterval +
      this.offset
    );
  }

  getWindowType(): WindowType {
    return WindowType.SLIDING;
  }

  getAllowedLateness(): number {
    return this.allowedLateness;
  }

  /**
   * Get slide interval
   */
  getSlideInterval(): number {
    return this.slideInterval;
  }

  /**
   * Get window size
   */
  getWindowSize(): number {
    return this.windowSize;
  }
}

/**
 * Session window assigner - windows defined by gaps in activity
 */
export class SessionWindowAssigner<T> implements WindowAssignerInterface<T> {
  private gap: number;
  private maxGap: number;
  private allowedLateness: number;
  private windowManager: SessionWindowManager<T>;

  constructor(
    gapMs: number,
    maxGapMs: number = gapMs * 3,
    allowedLatenessMs: number = 0,
    timestampExtractor?: (record: T) => number
  ) {
    this.gap = gapMs;
    this.maxGap = maxGapMs;
    this.allowedLateness = allowedLatenessMs;
    this.windowManager = new SessionWindowManager(gapMs, maxGapMs, timestampExtractor || (() => Date.now()));
  }

  /**
   * Assign a record to a session window (creates or merges)
   */
  assignWindows(record: StreamRecord<T>): Window[] {
    const timestamp = record.eventTime.timestamp;
    const key = record.headers['key'] || 'default';
    
    const closedSessions = this.windowManager.processRecord(
      record.value,
      key,
      { timestamp, source: '', isIdle: false }
    );

    return closedSessions.map(session => ({
      id: `session-${session.id}`,
      type: WindowType.SESSION as WindowType.SESSION,
      start: session.start,
      end: session.end,
      gap: session.gap,
    }));
  }

  /**
   * Process record without returning closed windows
   */
  processRecord(record: StreamRecord<T>, key: string, watermark: Watermark): SessionWindow[] {
    return this.windowManager.processRecord(record.value, key, watermark);
  }

  getWindowType(): WindowType {
    return WindowType.SESSION;
  }

  getAllowedLateness(): number {
    return this.allowedLateness;
  }

  getGap(): number {
    return this.gap;
  }

  getMaxGap(): number {
    return this.maxGap;
  }
}

/**
 * Count window assigner - fixed-count windows
 */
export class CountWindowAssigner<T> implements WindowAssignerInterface<T> {
  private count: number;
  private allowedLateness: number;
  private counters: Map<string, { count: number; windowStart: number }> = new Map();

  constructor(count: number, allowedLatenessMs: number = 0) {
    this.count = count;
    this.allowedLateness = allowedLatenessMs;
  }

  /**
   * Assign a record to a count window
   */
  assignWindows(record: StreamRecord<T>): Window[] {
    const key = record.headers['key'] || 'default';
    const counter = this.counters.get(key) || { count: 0, windowStart: 0 };

    counter.count++;
    this.counters.set(key, counter);

    // Check if window should close
    if (counter.count >= this.count) {
      const window: CountWindow = {
        id: `count-${key}-${counter.windowStart}-${counter.count}`,
        type: WindowType.COUNT,
        start: counter.windowStart,
        end: counter.count,
        count: this.count,
      };
      
      // Reset for next window
      this.counters.set(key, { count: 0, windowStart: counter.count });
      
      return [window];
    }

    return [];
  }

  getWindowType(): WindowType {
    return WindowType.COUNT;
  }

  getAllowedLateness(): number {
    return this.allowedLateness;
  }

  getCount(): number {
    return this.count;
  }

  /**
   * Get current count for a key
   */
  getCurrentCount(key: string): number {
    return this.counters.get(key)?.count || 0;
  }

  /**
   * Reset counter for a key
   */
  resetCounter(key: string): void {
    const counter = this.counters.get(key);
    if (counter) {
      this.counters.set(key, { count: 0, windowStart: counter.windowStart });
    }
  }
}

/**
 * Global window assigner - all records in one window
 */
export class GlobalWindowAssigner<T> implements WindowAssignerInterface<T> {
  private allowedLateness: number;

  constructor(allowedLatenessMs: number = 0) {
    this.allowedLateness = allowedLatenessMs;
  }

  assignWindows(record: StreamRecord<T>): Window[] {
    return [{
      id: 'global-0-9223372036854775807',
      type: WindowType.GLOBAL,
      start: 0,
      end: Number.MAX_SAFE_INTEGER,
    }];
  }

  getWindowType(): WindowType {
    return WindowType.GLOBAL;
  }

  getAllowedLateness(): number {
    return this.allowedLateness;
  }
}

/**
 * Window trigger for controlling when windows emit results
 */
export class WindowTrigger<T> {
  private triggers: Map<string, TriggerFunction> = new Map();
  private defaultTrigger: TriggerFunction;

  constructor(defaultTrigger: TriggerFunction = new DefaultTrigger()) {
    this.defaultTrigger = defaultTrigger;
  }

  /**
   * Register a trigger for a specific window type
   */
  registerTrigger(windowType: WindowType, trigger: TriggerFunction): void {
    this.triggers.set(windowType.name, trigger);
  }

  /**
   * Get trigger for a window type
   */
  getTrigger(windowType: WindowType): TriggerFunction {
    return this.triggers.get(windowType.name) || this.defaultTrigger;
  }

  /**
   * Check if a window should fire
   */
  async shouldFire(
    window: Window,
    context: TriggerContext
  ): Promise<TriggerResult> {
    const trigger = this.getTrigger(window.type);
    return trigger.shouldFire(window, context);
  }
}

export interface TriggerFunction {
  shouldFire(window: Window, context: TriggerContext): Promise<TriggerResult>;
}

export class DefaultTrigger implements TriggerFunction {
  async shouldFire(window: Window, context: TriggerContext): Promise<TriggerResult> {
    // Fire when watermark passes the window end
    if (context.watermark.timestamp >= window.end) {
      return { fire: true, purge: true };
    }
    return { fire: false, purge: false };
  }
}

export class CountTrigger implements TriggerFunction {
  private count: number;

  constructor(count: number) {
    this.count = count;
  }

  async shouldFire(window: Window, context: TriggerContext): Promise<TriggerResult> {
    // Fire when count threshold is reached
    const windowData = context as unknown as { recordCount?: number };
    if (windowData.recordCount && windowData.recordCount >= this.count) {
      return { fire: true, purge: true };
    }
    return { fire: false, purge: false };
  }
}

export class ProcessingTimeTrigger implements TriggerFunction {
  private interval: number;

  constructor(intervalMs: number) {
    this.interval = intervalMs;
  }

  async shouldFire(window: Window, context: TriggerContext): Promise<TriggerResult> {
    // Fire when processing time reaches window end
    const windowEnd = window.end;
    if (context.processingTime >= windowEnd) {
      return { fire: true, purge: true };
    }
    return { fire: false, purge: false };
  }
}

export class EventTimeTrigger implements TriggerFunction {
  async shouldFire(window: Window, context: TriggerContext): Promise<TriggerResult> {
    // Fire when event time watermark passes window end
    if (context.watermark.timestamp >= window.end) {
      return { fire: true, purge: true };
    }
    return { fire: false, purge: false };
  }
}

/**
 * Late data handler for managing records that arrive after window closes
 */
export class LateDataHandler<T> {
  private allowedLateness: number;
  private lateDataTag: string;
  private droppedCount: number = 0;
  private handler: ((record: StreamRecord<T>) => void) | null = null;

  constructor(allowedLatenessMs: number = 0, lateDataTag: string = 'late-data') {
    this.allowedLateness = allowedLatenessMs;
    this.lateDataTag = lateDataTag;
  }

  /**
   * Check if a record is late
   */
  isLate(record: StreamRecord<T>, watermark: Watermark): boolean {
    return record.eventTime.timestamp < watermark.timestamp - this.allowedLateness;
  }

  /**
   * Check if a record is within allowed lateness
   */
  isWithinAllowedLateness(record: StreamRecord<T>, watermark: Watermark): boolean {
    return record.eventTime.timestamp >= watermark.timestamp - this.allowedLateness;
  }

  /**
   * Handle late data
   */
  handleLateData(record: StreamRecord<T>, watermark: Watermark): LateDataAction {
    if (this.isLate(record, watermark)) {
      this.droppedCount++;
      return { action: 'DROP', record };
    }

    if (this.isWithinAllowedLateness(record, watermark)) {
      return { action: 'ALLOW', record };
    }

    return { action: 'SIDEOUTPUT', record, tag: this.lateDataTag };
  }

  /**
   * Set late data handler
   */
  setHandler(handler: (record: StreamRecord<T>) => void): void {
    this.handler = handler;
  }

  /**
   * Get dropped late data count
   */
  getDroppedCount(): number {
    return this.droppedCount;
  }

  /**
   * Reset dropped count
   */
  resetDroppedCount(): void {
    this.droppedCount = 0;
  }
}

export interface LateDataAction {
  action: 'DROP' | 'ALLOW' | 'SIDEOUTPUT';
  record: StreamRecord<T>;
  tag?: string;
}

/**
 * Window state for accumulating records
 */
export class WindowState<T> {
  private windows: Map<string, WindowBuffer<T>> = new Map();
  private windowManager: WindowStateManager<T>;
  private allowedLateness: number;
  private watermarkStrategy: WatermarkStrategy;

  constructor(
    windowManager: WindowStateManager<T>,
    allowedLatenessMs: number = 0,
    watermarkStrategy: WatermarkStrategy = WatermarkStrategy.PERMISSIVE
  ) {
    this.windowManager = windowManager;
    this.allowedLateness = allowedLatenessMs;
    this.watermarkStrategy = watermarkStrategy;
  }

  /**
   * Add a record to a window
   */
  async add(windowId: string, record: StreamRecord<T>): Promise<void> {
    if (!this.windows.has(windowId)) {
      this.windows.set(windowId, new WindowBuffer());
    }
    this.windows.get(windowId)!.add(record);
    await this.windowManager.addToWindow(windowId, record);
  }

  /**
   * Get all records in a window
   */
  async getRecords(windowId: string): Promise<StreamRecord<T>[]> {
    return this.windowManager.getWindowRecords(windowId);
  }

  /**
   * Get window buffer
   */
  getWindowBuffer(windowId: string): WindowBuffer<T> | undefined {
    return this.windows.get(windowId);
  }

  /**
   * Get all active window IDs
   */
  async getActiveWindowIds(): Promise<string[]> {
    return this.windowManager.getWindowIds();
  }

  /**
   * Prune windows past allowed lateness
   */
  async pruneOldWindows(watermark: Watermark): Promise<string[]> {
    return this.windowManager.pruneOldWindows(watermark);
  }

  /**
   * Clear a window
   */
  async clearWindow(windowId: string): Promise<void> {
    this.windows.delete(windowId);
    await this.windowManager.clearWindow(windowId);
  }

  /**
   * Clear all windows
   */
  clear(): void {
    this.windows.clear();
  }

  /**
   * Get total number of records across all windows
   */
  getTotalRecordCount(): number {
    let count = 0;
    for (const buffer of this.windows.values()) {
      count += buffer.size();
    }
    return count;
  }

  /**
   * Get window count
   */
  getWindowCount(): number {
    return this.windows.size;
  }
}

export class WindowBuffer<T> {
  private records: StreamRecord<T>[] = [];
  private evictCount: number = 0;

  /**
   * Add a record to the buffer
   */
  add(record: StreamRecord<T>): void {
    this.records.push(record);
    // Sort by event time
    this.records.sort((a, b) => a.eventTime.timestamp - b.eventTime.timestamp);
  }

  /**
   * Add multiple records
   */
  addAll(records: StreamRecord<T>[]): void {
    this.records.push(...records);
    this.records.sort((a, b) => a.eventTime.timestamp - b.eventTime.timestamp);
  }

  /**
   * Get all records
   */
  getRecords(): StreamRecord<T>[] {
    return [...this.records];
  }

  /**
   * Get records as iterable
   */
  iterate(): Iterable<StreamRecord<T>> {
    return this.records;
  }

  /**
   * Get record count
   */
  size(): number {
    return this.records.length;
  }

  /**
   * Clear the buffer
   */
  clear(): void {
    this.records = [];
  }

  /**
   * Get evicted late record count
   */
  getEvictedCount(): number {
    return this.evictCount;
  }

  /**
   * Increment evicted count
   */
  incrementEvicted(count: number = 1): void {
    this.evictCount += count;
  }

  /**
   * Get first record
   */
  first(): StreamRecord<T> | undefined {
    return this.records[0];
  }

  /**
   * Get last record
   */
  last(): StreamRecord<T> | undefined {
    return this.records[this.records.length - 1];
  }

  /**
   * Get records within a time range
   */
  getRecordsInRange(start: number, end: number): StreamRecord<T>[] {
    return this.records.filter(
      r => r.eventTime.timestamp >= start && r.eventTime.timestamp < end
    );
  }

  /**
   * Merge with another buffer
   */
  merge(other: WindowBuffer<T>): void {
    this.records.push(...other.records);
    this.records.sort((a, b) => a.eventTime.timestamp - b.eventTime.timestamp);
  }
}

/**
 * Window evictor for removing elements from windows
 */
export class WindowEvictor<T> {
  /**
   * Evict elements from a window buffer based on trigger context
   */
  evict(
    buffer: WindowBuffer<T>,
    context: TriggerContext,
    evictorType: EvictorType
  ): StreamRecord<T>[] {
    switch (evictorType) {
      case EvictorType.COUNT:
        return this.evictByCount(buffer, context as CountEvictorContext);
      case EvictorType.TIME:
        return this.evictByTime(buffer, context as TimeEvictorContext);
      default:
        return [];
    }
  }

  /**
   * Evict by count (keep last N elements)
   */
  private evictByCount(buffer: WindowBuffer<T>, context: CountEvictorContext): StreamRecord<T>[] {
    const records = buffer.getRecords();
    const toEvict = records.length - context.keepCount;
    
    if (toEvict > 0) {
      const evicted = records.slice(0, toEvict);
      buffer.incrementEvicted(toEvict);
      return evicted;
    }
    
    return [];
  }

  /**
   * Evict by time (keep elements within time range)
   */
  private evictByTime(buffer: WindowBuffer<T>, context: TimeEvictorContext): StreamRecord<T>[] {
    const records = buffer.getRecords();
    const cutoff = context.watermark.timestamp - context.evictTime;
    
    const toEvict = records.filter(r => r.eventTime.timestamp < cutoff);
    buffer.incrementEvicted(toEvict.length);
    
    return toEvict;
  }
}

export enum EvictorType {
  NONE = 'NONE',
  COUNT = 'COUNT',
  TIME = 'TIME',
}

export interface CountEvictorContext {
  keepCount: number;
}

export interface TimeEvictorContext {
  evictTime: number;
  watermark: Watermark;
}

/**
 * Window serializer for checkpointing
 */
export class WindowSerializer {
  /**
   * Serialize window state
   */
  serialize(state: Map<string, StreamRecord[]>): Uint8Array {
    const data = Array.from(state.entries()).map(([id, records]) => [
      id,
      records.map(r => this.serializeRecord(r)),
    ]);
    return new TextEncoder().encode(JSON.stringify(data));
  }

  /**
   * Deserialize window state
   */
  deserialize(bytes: Uint8Array): Map<string, StreamRecord[]> {
    const decoder = new TextDecoder();
    const data = JSON.parse(decoder.decode(bytes));
    const state = new Map<string, StreamRecord[]>();
    
    for (const [id, records] of data) {
      state.set(id, (records as string[]).map(r => this.deserializeRecord(r)));
    }
    
    return state;
  }

  private serializeRecord(record: StreamRecord): string {
    return JSON.stringify(record);
  }

  private deserializeRecord(json: string): StreamRecord {
    return JSON.parse(json);
  }
}
