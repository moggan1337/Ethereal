/**
 * Ethereal - Distributed Stream Processing with Exactly-Once Semantics
 * Stream Joins - Windowed Joins with Exactly-Once Semantics
 */

import {
  JoinType,
  JoinCondition,
  StreamJoinState,
  JoinBufferEntry,
  StreamRecord,
  Watermark,
  Window,
  RecordId,
} from '../types';
import { WindowBuffer } from '../window/WindowOperator';
import { MemoryStateBackend } from '../checkpoint/StateBackend';

/**
 * Stream join operator for joining two streams with windowed semantics
 */
export class StreamJoinOperator<K, T1, T2> {
  private joinType: JoinType;
  private condition: JoinCondition<T1, T2>;
  private window: Window;
  private state: StreamJoinState<K, T1, T2>;
  private leftBuffer: Map<string, WindowBuffer<JoinBufferEntry<T1>>> = new Map();
  private rightBuffer: Map<string, WindowBuffer<JoinBufferEntry<T2>>> = new Map();
  private lateDataHandler: JoinLateDataHandler;
  private emittedPairs: Set<string> = new Set();
  private stateBackend: MemoryStateBackend;

  constructor(
    joinType: JoinType,
    condition: JoinCondition<T1, T2>,
    window: Window,
    allowedLatenessMs: number = 0
  ) {
    this.joinType = joinType;
    this.condition = condition;
    this.window = window;
    this.state = {
      leftBuffer: new Map(),
      rightBuffer: new Map(),
      emittedPairs: new Set(),
    };
    this.lateDataHandler = new JoinLateDataHandler(allowedLatenessMs);
    this.stateBackend = new MemoryStateBackend();
  }

  /**
   * Process a record from the left stream
   */
  async processLeftRecord(
    record: StreamRecord<T1>,
    watermark: Watermark
  ): Promise<JoinResult<T1, T2>[]> {
    const key = this.condition.leftKey(record.value);
    const windowId = this.getWindowId(record.eventTime.timestamp);

    // Check for late data
    const lateAction = this.lateDataHandler.handleLateData(record, watermark);
    if (lateAction.action === 'DROP') {
      return [];
    }

    // Add to left buffer
    const entry: JoinBufferEntry<T1> = {
      value: record.value,
      eventTime: record.eventTime.timestamp,
      watermark,
      emitted: false,
    };

    this.addToLeftBuffer(windowId, key, entry);

    // Perform join based on type
    const results: JoinResult<T1, T2>[] = [];
    
    switch (this.joinType) {
      case JoinType.INNER:
        results.push(...await this.innerJoinLeft(key, windowId, record));
        break;
      case JoinType.LEFT:
        results.push(...await this.leftJoinLeft(key, windowId, record));
        break;
      case JoinType.RIGHT:
        results.push(...await this.rightJoinLeft(key, windowId, record));
        break;
      case JoinType.FULL:
        results.push(...await this.fullJoinLeft(key, windowId, record));
        break;
      case JoinType.SEMI:
        results.push(...await this.semiJoinLeft(key, windowId, record));
        break;
      case JoinType.ANTI:
        results.push(...await this.antiJoinLeft(key, windowId, record));
        break;
    }

    return results;
  }

  /**
   * Process a record from the right stream
   */
  async processRightRecord(
    record: StreamRecord<T2>,
    watermark: Watermark
  ): Promise<JoinResult<T1, T2>[]> {
    const key = this.condition.rightKey(record.value);
    const windowId = this.getWindowId(record.eventTime.timestamp);

    // Check for late data
    const lateAction = this.lateDataHandler.handleLateData(record, watermark);
    if (lateAction.action === 'DROP') {
      return [];
    }

    // Add to right buffer
    const entry: JoinBufferEntry<T2> = {
      value: record.value,
      eventTime: record.eventTime.timestamp,
      watermark,
      emitted: false,
    };

    this.addToRightBuffer(windowId, key, entry);

    // Perform join based on type
    const results: JoinResult<T1, T2>[] = [];
    
    switch (this.joinType) {
      case JoinType.INNER:
        results.push(...await this.innerJoinRight(key, windowId, record));
        break;
      case JoinType.LEFT:
        results.push(...await this.leftJoinRight(key, windowId, record));
        break;
      case JoinType.RIGHT:
        results.push(...await this.rightJoinRight(key, windowId, record));
        break;
      case JoinType.FULL:
        results.push(...await this.fullJoinRight(key, windowId, record));
        break;
      case JoinType.SEMI:
        results.push(...await this.semiJoinRight(key, windowId, record));
        break;
      case JoinType.ANTI:
        results.push(...await this.antiJoinRight(key, windowId, record));
        break;
    }

    return results;
  }

  /**
   * Inner join - emit when both sides have matching keys
   */
  private async innerJoinLeft(
    key: string,
    windowId: string,
    leftRecord: StreamRecord<T1>
  ): Promise<JoinResult<T1, T2>[]> {
    const results: JoinResult<T1, T2>[] = [];
    const rightBuffer = this.rightBuffer.get(windowId)?.get(key);

    if (rightBuffer) {
      for (const entry of rightBuffer.getRecords()) {
        if (!entry.emitted && this.matchesAdditionalConditions(leftRecord.value, entry.value)) {
          const pairId = this.getPairId(windowId, key, leftRecord.id, entry.id);
          if (!this.emittedPairs.has(pairId)) {
            results.push({
              type: JoinType.INNER,
              left: leftRecord.value,
              right: entry.value,
              leftTimestamp: leftRecord.eventTime.timestamp,
              rightTimestamp: entry.eventTime,
            });
            this.emittedPairs.add(pairId);
            entry.emitted = true;
          }
        }
      }
    }

    return results;
  }

  private async innerJoinRight(
    key: string,
    windowId: string,
    rightRecord: StreamRecord<T2>
  ): Promise<JoinResult<T1, T2>[]> {
    const results: JoinResult<T1, T2>[] = [];
    const leftBuffer = this.leftBuffer.get(windowId)?.get(key);

    if (leftBuffer) {
      for (const entry of leftBuffer.getRecords()) {
        if (!entry.emitted && this.matchesAdditionalConditions(entry.value, rightRecord.value)) {
          const pairId = this.getPairId(windowId, key, entry.id, rightRecord.id);
          if (!this.emittedPairs.has(pairId)) {
            results.push({
              type: JoinType.INNER,
              left: entry.value,
              right: rightRecord.value,
              leftTimestamp: entry.eventTime,
              rightTimestamp: rightRecord.eventTime.timestamp,
            });
            this.emittedPairs.add(pairId);
            entry.emitted = true;
          }
        }
      }
    }

    return results;
  }

  /**
   * Left join - emit all left records, with null for non-matching right
   */
  private async leftJoinLeft(
    key: string,
    windowId: string,
    leftRecord: StreamRecord<T1>
  ): Promise<JoinResult<T1, T2>[]> {
    const results: JoinResult<T1, T2>[] = [];
    const rightBuffer = this.rightBuffer.get(windowId)?.get(key);
    let hasMatch = false;

    if (rightBuffer) {
      for (const entry of rightBuffer.getRecords()) {
        if (this.matchesAdditionalConditions(leftRecord.value, entry.value)) {
          const pairId = this.getPairId(windowId, key, leftRecord.id, entry.id);
          if (!this.emittedPairs.has(pairId)) {
            results.push({
              type: JoinType.LEFT,
              left: leftRecord.value,
              right: entry.value,
              leftTimestamp: leftRecord.eventTime.timestamp,
              rightTimestamp: entry.eventTime,
            });
            this.emittedPairs.add(pairId);
            entry.emitted = true;
            hasMatch = true;
          }
        }
      }
    }

    // Emit left with null if no match
    if (!hasMatch) {
      results.push({
        type: JoinType.LEFT,
        left: leftRecord.value,
        right: null,
        leftTimestamp: leftRecord.eventTime.timestamp,
        rightTimestamp: null,
      });
    }

    return results;
  }

  private async leftJoinRight(
    key: string,
    windowId: string,
    rightRecord: StreamRecord<T2>
  ): Promise<JoinResult<T1, T2>[]> {
    // In left join, right records only contribute to matches
    return this.innerJoinRight(key, windowId, rightRecord);
  }

  /**
   * Right join - emit all right records, with null for non-matching left
   */
  private async rightJoinLeft(
    key: string,
    windowId: string,
    leftRecord: StreamRecord<T1>
  ): Promise<JoinResult<T1, T2>[]> {
    return this.innerJoinLeft(key, windowId, leftRecord);
  }

  private async rightJoinRight(
    key: string,
    windowId: string,
    rightRecord: StreamRecord<T2>
  ): Promise<JoinResult<T1, T2>[]> {
    const results: JoinResult<T1, T2>[] = [];
    const leftBuffer = this.leftBuffer.get(windowId)?.get(key);
    let hasMatch = false;

    if (leftBuffer) {
      for (const entry of leftBuffer.getRecords()) {
        if (this.matchesAdditionalConditions(entry.value, rightRecord.value)) {
          const pairId = this.getPairId(windowId, key, entry.id, rightRecord.id);
          if (!this.emittedPairs.has(pairId)) {
            results.push({
              type: JoinType.RIGHT,
              left: entry.value,
              right: rightRecord.value,
              leftTimestamp: entry.eventTime,
              rightTimestamp: rightRecord.eventTime.timestamp,
            });
            this.emittedPairs.add(pairId);
            entry.emitted = true;
            hasMatch = true;
          }
        }
      }
    }

    // Emit right with null if no match
    if (!hasMatch) {
      results.push({
        type: JoinType.RIGHT,
        left: null,
        right: rightRecord.value,
        leftTimestamp: null,
        rightTimestamp: rightRecord.eventTime.timestamp,
      });
    }

    return results;
  }

  /**
   * Full outer join - emit all records with matches and nulls
   */
  private async fullJoinLeft(
    key: string,
    windowId: string,
    leftRecord: StreamRecord<T1>
  ): Promise<JoinResult<T1, T2>[]> {
    const results: JoinResult<T1, T2>[] = [];
    const rightBuffer = this.rightBuffer.get(windowId)?.get(key);
    let hasMatch = false;

    if (rightBuffer) {
      for (const entry of rightBuffer.getRecords()) {
        if (this.matchesAdditionalConditions(leftRecord.value, entry.value)) {
          const pairId = this.getPairId(windowId, key, leftRecord.id, entry.id);
          if (!this.emittedPairs.has(pairId)) {
            results.push({
              type: JoinType.FULL,
              left: leftRecord.value,
              right: entry.value,
              leftTimestamp: leftRecord.eventTime.timestamp,
              rightTimestamp: entry.eventTime,
            });
            this.emittedPairs.add(pairId);
            entry.emitted = true;
            hasMatch = true;
          }
        }
      }
    }

    // Mark for potential null emission on close
    if (!hasMatch) {
      const leftBuffer = this.leftBuffer.get(windowId)?.get(key);
      if (leftBuffer) {
        for (const entry of leftBuffer.getRecords()) {
          if (entry.value === leftRecord.value) {
            entry.emitted = false; // Mark for null emission on window close
          }
        }
      }
    }

    return results;
  }

  private async fullJoinRight(
    key: string,
    windowId: string,
    rightRecord: StreamRecord<T2>
  ): Promise<JoinResult<T1, T2>[]> {
    const results: JoinResult<T1, T2>[] = [];
    const leftBuffer = this.leftBuffer.get(windowId)?.get(key);
    let hasMatch = false;

    if (leftBuffer) {
      for (const entry of leftBuffer.getRecords()) {
        if (this.matchesAdditionalConditions(entry.value, rightRecord.value)) {
          const pairId = this.getPairId(windowId, key, entry.id, rightRecord.id);
          if (!this.emittedPairs.has(pairId)) {
            results.push({
              type: JoinType.FULL,
              left: entry.value,
              right: rightRecord.value,
              leftTimestamp: entry.eventTime,
              rightTimestamp: rightRecord.eventTime.timestamp,
            });
            this.emittedPairs.add(pairId);
            entry.emitted = true;
            hasMatch = true;
          }
        }
      }
    }

    // Mark for potential null emission on close
    if (!hasMatch) {
      const rightBuffer = this.rightBuffer.get(windowId)?.get(key);
      if (rightBuffer) {
        for (const entry of rightBuffer.getRecords()) {
          if (entry.value === rightRecord.value) {
            entry.emitted = false; // Mark for null emission on window close
          }
        }
      }
    }

    return results;
  }

  /**
   * Semi join - emit left records that have matches in right
   */
  private async semiJoinLeft(
    key: string,
    windowId: string,
    leftRecord: StreamRecord<T1>
  ): Promise<JoinResult<T1, T2>[]> {
    const results: JoinResult<T1, T2>[] = [];
    const rightBuffer = this.rightBuffer.get(windowId)?.get(key);

    if (rightBuffer) {
      for (const entry of rightBuffer.getRecords()) {
        if (this.matchesAdditionalConditions(leftRecord.value, entry.value)) {
          results.push({
            type: JoinType.SEMI,
            left: leftRecord.value,
            right: null,
            leftTimestamp: leftRecord.eventTime.timestamp,
            rightTimestamp: null,
          });
          break; // Only emit once
        }
      }
    }

    return results;
  }

  private async semiJoinRight(
    key: string,
    windowId: string,
    rightRecord: StreamRecord<T2>
  ): Promise<JoinResult<T1, T2>[]> {
    // Semi join right is similar but checks left buffer
    const results: JoinResult<T1, T2>[] = [];
    const leftBuffer = this.leftBuffer.get(windowId)?.get(key);

    if (leftBuffer) {
      for (const entry of leftBuffer.getRecords()) {
        if (this.matchesAdditionalConditions(entry.value, rightRecord.value)) {
          results.push({
            type: JoinType.SEMI,
            left: null,
            right: rightRecord.value,
            leftTimestamp: null,
            rightTimestamp: rightRecord.eventTime.timestamp,
          });
          break;
        }
      }
    }

    return results;
  }

  /**
   * Anti join - emit left records that do NOT have matches in right
   */
  private async antiJoinLeft(
    key: string,
    windowId: string,
    leftRecord: StreamRecord<T1>
  ): Promise<JoinResult<T1, T2>[]> {
    const results: JoinResult<T1, T2>[] = [];
    const rightBuffer = this.rightBuffer.get(windowId)?.get(key);
    let hasMatch = false;

    if (rightBuffer) {
      for (const entry of rightBuffer.getRecords()) {
        if (this.matchesAdditionalConditions(leftRecord.value, entry.value)) {
          hasMatch = true;
          break;
        }
      }
    }

    if (!hasMatch) {
      results.push({
        type: JoinType.ANTI,
        left: leftRecord.value,
        right: null,
        leftTimestamp: leftRecord.eventTime.timestamp,
        rightTimestamp: null,
      });
    }

    return results;
  }

  private async antiJoinRight(
    key: string,
    windowId: string,
    rightRecord: StreamRecord<T2>
  ): Promise<JoinResult<T1, T2>[]> {
    const results: JoinResult<T1, T2>[] = [];
    const leftBuffer = this.leftBuffer.get(windowId)?.get(key);
    let hasMatch = false;

    if (leftBuffer) {
      for (const entry of leftBuffer.getRecords()) {
        if (this.matchesAdditionalConditions(entry.value, rightRecord.value)) {
          hasMatch = true;
          break;
        }
      }
    }

    if (!hasMatch) {
      results.push({
        type: JoinType.ANTI,
        left: null,
        right: rightRecord.value,
        leftTimestamp: null,
        rightTimestamp: rightRecord.eventTime.timestamp,
      });
    }

    return results;
  }

  /**
   * Handle window close - emit unmatched records for outer joins
   */
  handleWindowClose(windowId: string): JoinResult<T1, T2>[] {
    const results: JoinResult<T1, T2>[] = [];

    if (this.joinType === JoinType.LEFT || this.joinType === JoinType.FULL) {
      // Emit unmatched left records with null right
      for (const [key, buffer] of this.leftBuffer.entries() || []) {
        if (key.startsWith(windowId)) {
          for (const entry of buffer.getRecords()) {
            if (!entry.emitted) {
              results.push({
                type: this.joinType,
                left: entry.value,
                right: null,
                leftTimestamp: entry.eventTime,
                rightTimestamp: null,
              });
            }
          }
        }
      }
    }

    if (this.joinType === JoinType.RIGHT || this.joinType === JoinType.FULL) {
      // Emit unmatched right records with null left
      for (const [key, buffer] of this.rightBuffer.entries() || []) {
        if (key.startsWith(windowId)) {
          for (const entry of buffer.getRecords()) {
            if (!entry.emitted) {
              results.push({
                type: this.joinType,
                left: null,
                right: entry.value,
                leftTimestamp: null,
                rightTimestamp: entry.eventTime,
              });
            }
          }
        }
      }
    }

    // Clean up buffers
    this.leftBuffer.delete(windowId);
    this.rightBuffer.delete(windowId);

    return results;
  }

  /**
   * Prune windows based on watermark
   */
  pruneWindows(watermark: Watermark): void {
    const cutoff = watermark.timestamp - this.lateDataHandler.getAllowedLateness();
    
    for (const [windowId] of this.leftBuffer) {
      const windowEnd = this.parseWindowEnd(windowId);
      if (windowEnd < cutoff) {
        this.leftBuffer.delete(windowId);
        this.rightBuffer.delete(windowId);
      }
    }
  }

  /**
   * Get window ID for a timestamp
   */
  private getWindowId(timestamp: number): string {
    const start = Math.floor(timestamp / this.window.end) * this.window.end;
    const end = start + this.window.end;
    return `${start}-${end}`;
  }

  /**
   * Parse window end time from window ID
   */
  private parseWindowEnd(windowId: string): number {
    const parts = windowId.split('-');
    return parseInt(parts[1], 10);
  }

  /**
   * Add entry to left buffer
   */
  private addToLeftBuffer(windowId: string, key: string, entry: JoinBufferEntry<T1>): void {
    if (!this.leftBuffer.has(windowId)) {
      this.leftBuffer.set(windowId, new Map());
    }
    const windowBuffer = this.leftBuffer.get(windowId)!;
    if (!windowBuffer.has(key)) {
      windowBuffer.set(key, new WindowBuffer());
    }
    windowBuffer.get(key)!.add(entry);
  }

  /**
   * Add entry to right buffer
   */
  private addToRightBuffer(windowId: string, key: string, entry: JoinBufferEntry<T2>): void {
    if (!this.rightBuffer.has(windowId)) {
      this.rightBuffer.set(windowId, new Map());
    }
    const windowBuffer = this.rightBuffer.get(windowId)!;
    if (!windowBuffer.has(key)) {
      windowBuffer.set(key, new WindowBuffer());
    }
    windowBuffer.get(key)!.add(entry);
  }

  /**
   * Generate unique pair ID
   */
  private getPairId(windowId: string, key: string, leftId: string, rightId: string): string {
    return `${windowId}:${key}:${leftId}:${rightId}`;
  }

  /**
   * Check additional join conditions
   */
  private matchesAdditionalConditions(left: T1, right: T2): boolean {
    if (this.condition.leftAdditional && !this.condition.leftAdditional(left)) {
      return false;
    }
    if (this.condition.rightAdditional && !this.condition.rightAdditional(right)) {
      return false;
    }
    return true;
  }

  /**
   * Clear all buffers
   */
  clear(): void {
    this.leftBuffer.clear();
    this.rightBuffer.clear();
    this.emittedPairs.clear();
  }

  /**
   * Get buffer statistics
   */
  getStats(): JoinStats {
    let leftCount = 0;
    let rightCount = 0;
    
    for (const buffer of this.leftBuffer.values()) {
      for (const entries of buffer.values()) {
        leftCount += entries.size();
      }
    }
    
    for (const buffer of this.rightBuffer.values()) {
      for (const entries of buffer.values()) {
        rightCount += entries.size();
      }
    }

    return {
      leftBufferSize: leftCount,
      rightBufferSize: rightCount,
      emittedPairsCount: this.emittedPairs.size,
      windowCount: this.leftBuffer.size,
      droppedLateRecords: this.lateDataHandler.getDroppedCount(),
    };
  }
}

export interface JoinResult<T1, T2> {
  type: JoinType;
  left: T1 | null;
  right: T2 | null;
  leftTimestamp: number | null;
  rightTimestamp: number | null;
}

export interface JoinStats {
  leftBufferSize: number;
  rightBufferSize: number;
  emittedPairsCount: number;
  windowCount: number;
  droppedLateRecords: number;
}

/**
 * Late data handler for stream joins
 */
export class JoinLateDataHandler {
  private allowedLateness: number;
  private droppedCount: number = 0;

  constructor(allowedLatenessMs: number = 0) {
    this.allowedLateness = allowedLatenessMs;
  }

  /**
   * Check and handle late data
   */
  handleLateData(
    record: StreamRecord<unknown>,
    watermark: Watermark
  ): { action: 'ALLOW' | 'DROP'; record: StreamRecord<unknown> } {
    if (record.eventTime.timestamp < watermark.timestamp - this.allowedLateness) {
      this.droppedCount++;
      return { action: 'DROP', record };
    }
    return { action: 'ALLOW', record };
  }

  /**
   * Get allowed lateness
   */
  getAllowedLateness(): number {
    return this.allowedLateness;
  }

  /**
   * Get dropped late record count
   */
  getDroppedCount(): number {
    return this.droppedCount;
  }
}

/**
 * Interval join operator for joining records within a time interval
 */
export class IntervalJoinOperator<K, T1, T2> {
  private leftKeyExtractor: (record: T1) => K;
  private rightKeyExtractor: (record: T2) => K;
  private lowerBound: number; // ms
  private upperBound: number; // ms
  private leftBuffer: Map<K, StreamRecord<T1>[]> = new Map();
  private rightBuffer: Map<K, StreamRecord<T2>[]> = new Map();
  private emittedPairs: Set<string> = new Set();

  constructor(
    leftKeyExtractor: (record: T1) => K,
    rightKeyExtractor: (record: T2) => K,
    lowerBoundMs: number,
    upperBoundMs: number
  ) {
    this.leftKeyExtractor = leftKeyExtractor;
    this.rightKeyExtractor = rightKeyExtractor;
    this.lowerBound = lowerBoundMs;
    this.upperBound = upperBoundMs;
  }

  /**
   * Process left record
   */
  processLeft(record: StreamRecord<T1>, watermark: Watermark): IntervalJoinResult<T1, T2>[] {
    const key = this.leftKeyExtractor(record.value);
    const results: IntervalJoinResult<T1, T2>[] = [];

    // Add to buffer
    if (!this.leftBuffer.has(key)) {
      this.leftBuffer.set(key, []);
    }
    this.leftBuffer.get(key)!.push(record);

    // Find matching right records
    const rightRecords = this.rightBuffer.get(key) || [];
    for (const rightRecord of rightRecords) {
      const timeDiff = record.eventTime.timestamp - rightRecord.eventTime.timestamp;
      if (timeDiff >= this.lowerBound && timeDiff <= this.upperBound) {
        const pairId = this.getPairId(record.id, rightRecord.id);
        if (!this.emittedPairs.has(pairId)) {
          results.push({
            left: record.value,
            right: rightRecord.value,
            leftTimestamp: record.eventTime.timestamp,
            rightTimestamp: rightRecord.eventTime.timestamp,
          });
          this.emittedPairs.add(pairId);
        }
      }
    }

    // Prune old records
    this.pruneBuffer(key, watermark);

    return results;
  }

  /**
   * Process right record
   */
  processRight(record: StreamRecord<T2>, watermark: Watermark): IntervalJoinResult<T1, T2>[] {
    const key = this.rightKeyExtractor(record.value);
    const results: IntervalJoinResult<T1, T2>[] = [];

    // Add to buffer
    if (!this.rightBuffer.has(key)) {
      this.rightBuffer.set(key, []);
    }
    this.rightBuffer.get(key)!.push(record);

    // Find matching left records
    const leftRecords = this.leftBuffer.get(key) || [];
    for (const leftRecord of leftRecords) {
      const timeDiff = leftRecord.eventTime.timestamp - record.eventTime.timestamp;
      if (timeDiff >= this.lowerBound && timeDiff <= this.upperBound) {
        const pairId = this.getPairId(leftRecord.id, record.id);
        if (!this.emittedPairs.has(pairId)) {
          results.push({
            left: leftRecord.value,
            right: record.value,
            leftTimestamp: leftRecord.eventTime.timestamp,
            rightTimestamp: record.eventTime.timestamp,
          });
          this.emittedPairs.add(pairId);
        }
      }
    }

    // Prune old records
    this.pruneBuffer(key, watermark);

    return results;
  }

  /**
   * Prune records older than the upper bound
   */
  private pruneBuffer(key: K, watermark: Watermark): void {
    const cutoff = watermark.timestamp - this.upperBound;

    const leftRecords = this.leftBuffer.get(key) || [];
    this.leftBuffer.set(key, leftRecords.filter(r => r.eventTime.timestamp >= cutoff));

    const rightRecords = this.rightBuffer.get(key) || [];
    this.rightBuffer.set(key, rightRecords.filter(r => r.eventTime.timestamp >= cutoff));
  }

  /**
   * Generate unique pair ID
   */
  private getPairId(leftId: string, rightId: string): string {
    return `${leftId}:${rightId}`;
  }

  /**
   * Clear all buffers
   */
  clear(): void {
    this.leftBuffer.clear();
    this.rightBuffer.clear();
    this.emittedPairs.clear();
  }
}

export interface IntervalJoinResult<T1, T2> {
  left: T1;
  right: T2;
  leftTimestamp: number;
  rightTimestamp: number;
}

/**
 * Hash join operator for unordered stream joins
 */
export class HashJoinOperator<K, T1, T2> {
  private leftKeyExtractor: (record: T1) => K;
  private rightKeyExtractor: (record: T2) => K;
  private leftTable: Map<K, T1[]> = new Map();
  private rightTable: Map<K, T2[]> = new Map();
  private probeSide: 'left' | 'right';
  private emittedPairs: Set<string> = new Set();

  constructor(
    leftKeyExtractor: (record: T1) => K,
    rightKeyExtractor: (record: T2) => K,
    probeSide: 'left' | 'right' = 'left'
  ) {
    this.leftKeyExtractor = leftKeyExtractor;
    this.rightKeyExtractor = rightKeyExtractor;
    this.probeSide = probeSide;
  }

  /**
   * Build hash table from left stream
   */
  buildLeft(record: StreamRecord<T1>): void {
    const key = this.leftKeyExtractor(record.value);
    if (!this.leftTable.has(key)) {
      this.leftTable.set(key, []);
    }
    this.leftTable.get(key)!.push(record.value);
  }

  /**
   * Build hash table from right stream
   */
  buildRight(record: StreamRecord<T2>): void {
    const key = this.rightKeyExtractor(record.value);
    if (!this.rightTable.has(key)) {
      this.rightTable.set(key, []);
    }
    this.rightTable.get(key)!.push(record.value);
  }

  /**
   * Probe with left record
   */
  probeLeft(record: StreamRecord<T1>): HashJoinResult<T1, T2>[] {
    const key = this.leftKeyExtractor(record.value);
    const results: HashJoinResult<T1, T2>[] = [];
    const rightMatches = this.rightTable.get(key) || [];

    for (const rightValue of rightMatches) {
      const pairId = `${key}:${JSON.stringify(record.value)}:${JSON.stringify(rightValue)}`;
      if (!this.emittedPairs.has(pairId)) {
        results.push({
          left: record.value,
          right: rightValue,
        });
        this.emittedPairs.add(pairId);
      }
    }

    return results;
  }

  /**
   * Probe with right record
   */
  probeRight(record: StreamRecord<T2>): HashJoinResult<T1, T2>[] {
    const key = this.rightKeyExtractor(record.value);
    const results: HashJoinResult<T1, T2>[] = [];
    const leftMatches = this.leftTable.get(key) || [];

    for (const leftValue of leftMatches) {
      const pairId = `${key}:${JSON.stringify(leftValue)}:${JSON.stringify(record.value)}`;
      if (!this.emittedPairs.has(pairId)) {
        results.push({
          left: leftValue,
          right: record.value,
        });
        this.emittedPairs.add(pairId);
      }
    }

    return results;
  }

  /**
   * Clear hash tables
   */
  clear(): void {
    this.leftTable.clear();
    this.rightTable.clear();
    this.emittedPairs.clear();
  }

  /**
   * Get table sizes
   */
  getStats(): { leftTableSize: number; rightTableSize: number; emittedPairs: number } {
    let leftSize = 0;
    let rightSize = 0;
    
    for (const records of this.leftTable.values()) {
      leftSize += records.length;
    }
    for (const records of this.rightTable.values()) {
      rightSize += records.length;
    }

    return {
      leftTableSize: leftSize,
      rightTableSize: rightSize,
      emittedPairs: this.emittedPairs.size,
    };
  }
}

export interface HashJoinResult<T1, T2> {
  left: T1;
  right: T2;
}
