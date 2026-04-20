/**
 * Ethereal - Distributed Stream Processing with Exactly-Once Semantics
 * Checkpoint Coordinator - Manages distributed checkpoints using Chandy-Lamport
 */

import {
  CheckpointCoordinator as ICheckpointCoordinator,
  CheckpointInfo,
  CheckpointStatus,
  CheckpointSummary,
  CheckpointMessage,
  CheckpointMessageType,
  OperatorSnapshot,
  SnapshotMarker,
  MarkerType,
  StreamRecord,
  RecordId,
  RecordId as RecordIdType,
} from '../types';
import { v4 as uuidv4 } from 'uuid';

/**
 * Checkpoint coordinator manages the distributed checkpoint process
 * using the Chandy-Lamport algorithm for consistent snapshots
 */
export class CheckpointCoordinator implements ICheckpointCoordinator {
  private checkpointId: string | null = null;
  private checkpointTimestamp: number = 0;
  private checkpointInterval: number;
  private checkpointTimeout: number;
  private minPauseBetweenCheckpoints: number;
  private maxConcurrentCheckpoints: number;
  
  private pendingCheckpoints: Map<string, CheckpointInfo> = new Map();
  private completedCheckpoints: Map<string, CheckpointInfo> = new Map();
  private operators: Map<string, CheckpointableOperator> = new Map();
  private checkpointLock: boolean = false;
  private lastCheckpointCompletion: number = 0;
  
  private channelManager: ChannelManager;
  private listeners: CheckpointListener[] = [];

  constructor(
    checkpointIntervalMs: number = 60000,
    checkpointTimeoutMs: number = 300000,
    minPauseBetweenCheckpointsMs: number = 10000,
    maxConcurrentCheckpoints: number = 1
  ) {
    this.checkpointInterval = checkpointIntervalMs;
    this.checkpointTimeout = checkpointTimeoutMs;
    this.minPauseBetweenCheckpoints = minPauseBetweenCheckpointsMs;
    this.maxConcurrentCheckpoints = maxConcurrentCheckpoints;
    this.channelManager = new ChannelManager();
  }

  /**
   * Register an operator for checkpointing
   */
  registerOperator(operatorId: string, operator: CheckpointableOperator): void {
    this.operators.set(operatorId, operator);
  }

  /**
   * Unregister an operator
   */
  unregisterOperator(operatorId: string): void {
    this.operators.delete(operatorId);
  }

  /**
   * Start a new checkpoint
   */
  async startCheckpoint(checkpointId: string, triggerTimestamp: number): Promise<void> {
    // Check if we can start a new checkpoint
    if (this.checkpointLock) {
      console.log(`Checkpoint ${this.checkpointId} is still in progress, skipping`);
      return;
    }

    if (this.pendingCheckpoints.size >= this.maxConcurrentCheckpoints) {
      console.log('Max concurrent checkpoints reached, skipping');
      return;
    }

    const timeSinceLastCheckpoint = Date.now() - this.lastCheckpointCompletion;
    if (timeSinceLastCheckpoint < this.minPauseBetweenCheckpoints) {
      console.log('Min pause between checkpoints not reached, skipping');
      return;
    }

    this.checkpointLock = true;
    this.checkpointId = checkpointId;
    this.checkpointTimestamp = triggerTimestamp;

    // Create checkpoint info
    const checkpointInfo: CheckpointInfo = {
      checkpointId,
      timestamp: Date.now(),
      triggeredTimestamp: triggerTimestamp,
      acknowledgedOperators: new Set(),
      totalOperators: this.operators.size,
      status: CheckpointStatus.INITIATED,
      summary: {
        stateSize: 0,
        endToEndDuration: 0,
        alignmentDuration: 0,
        processedRecords: 0,
        acknowledgedRecords: 0,
      },
    };

    this.pendingCheckpoints.set(checkpointId, checkpointInfo);
    this.notifyListeners({ type: 'checkpoint-started', checkpointId });

    // Send snapshot start markers to all operators
    await this.sendSnapshotMarkers(checkpointId, MarkerType.SNAPSHOT_START);

    checkpointInfo.status = CheckpointStatus.IN_PROGRESS;
  }

  /**
   * Send snapshot markers to all operators
   */
  private async sendSnapshotMarkers(checkpointId: string, markerType: MarkerType): Promise<void> {
    const marker: SnapshotMarker = {
      snapshotId: checkpointId,
      type: markerType,
      timestamp: Date.now(),
      source: 'checkpoint-coordinator',
      operatorId: '',
    };

    for (const [operatorId, operator] of this.operators) {
      marker.operatorId = operatorId;
      await operator.receiveSnapshotMarker(marker);
    }
  }

  /**
   * Acknowledge a checkpoint from an operator
   */
  async acknowledgeCheckpoint(
    operatorId: string,
    checkpointId: string,
    snapshot: OperatorSnapshot
  ): Promise<void> {
    const checkpointInfo = this.pendingCheckpoints.get(checkpointId);
    if (!checkpointInfo) {
      console.warn(`Unknown checkpoint ${checkpointId} from operator ${operatorId}`);
      return;
    }

    if (checkpointInfo.acknowledgedOperators.has(operatorId)) {
      console.warn(`Duplicate ack from operator ${operatorId} for checkpoint ${checkpointId}`);
      return;
    }

    checkpointInfo.acknowledgedOperators.add(operatorId);
    checkpointInfo.summary.stateSize += snapshot.metadata.size;

    this.notifyListeners({
      type: 'operator-ack',
      checkpointId,
      operatorId,
      acknowledgedCount: checkpointInfo.acknowledgedOperators.size,
      totalOperators: checkpointInfo.totalOperators,
    });

    // Check if all operators have acknowledged
    if (checkpointInfo.acknowledgedOperators.size === checkpointInfo.totalOperators) {
      await this.completeCheckpoint(checkpointId);
    }
  }

  /**
   * Complete a successful checkpoint
   */
  private async completeCheckpoint(checkpointId: string): Promise<void> {
    const checkpointInfo = this.pendingCheckpoints.get(checkpointId);
    if (!checkpointInfo) return;

    checkpointInfo.status = CheckpointStatus.COMPLETED;
    checkpointInfo.summary.endToEndDuration = Date.now() - checkpointInfo.timestamp;

    // Move to completed checkpoints (keep last N)
    this.completedCheckpoints.set(checkpointId, checkpointInfo);
    this.cleanupOldCheckpoints();

    // Send completion markers
    await this.sendSnapshotMarkers(checkpointId, MarkerType.SNAPSHOT_COMPLETE);

    this.checkpointLock = false;
    this.lastCheckpointCompletion = Date.now();

    this.notifyListeners({
      type: 'checkpoint-completed',
      checkpointId,
      summary: checkpointInfo.summary,
    });
  }

  /**
   * Abort a failed checkpoint
   */
  async abortCheckpoint(checkpointId: string, reason: string): Promise<void> {
    const checkpointInfo = this.pendingCheckpoints.get(checkpointId);
    if (!checkpointInfo) return;

    checkpointInfo.status = CheckpointStatus.FAILED;
    
    // Send abort markers
    await this.sendSnapshotMarkers(checkpointId, MarkerType.SNAPSHOT_ABORT);

    this.pendingCheckpoints.delete(checkpointId);
    this.checkpointLock = false;

    this.notifyListeners({
      type: 'checkpoint-failed',
      checkpointId,
      reason,
    });
  }

  /**
   * Get the latest completed checkpoint
   */
  async getLatestCompletedCheckpoint(): Promise<CheckpointInfo | null> {
    let latest: CheckpointInfo | null = null;
    for (const checkpoint of this.completedCheckpoints.values()) {
      if (!latest || checkpoint.timestamp > latest.timestamp) {
        latest = checkpoint;
      }
    }
    return latest;
  }

  /**
   * Restore state from a checkpoint
   */
  async restoreFromCheckpoint(checkpointId: string): Promise<void> {
    const checkpointInfo = this.completedCheckpoints.get(checkpointId);
    if (!checkpointInfo) {
      throw new Error(`Checkpoint ${checkpointId} not found`);
    }

    checkpointInfo.status = CheckpointStatus.RESTORED;
    this.notifyListeners({ type: 'restore-started', checkpointId });

    // Request snapshots from all operators
    for (const [operatorId, operator] of this.operators) {
      await operator.prepareRestore(checkpointId);
    }

    this.notifyListeners({ type: 'restore-completed', checkpointId });
  }

  /**
   * Get checkpoint statistics
   */
  getCheckpointStats(): CheckpointStats {
    return {
      pendingCount: this.pendingCheckpoints.size,
      completedCount: this.completedCheckpoints.size,
      lastCheckpointId: this.lastCheckpointCompletion > 0 
        ? Array.from(this.completedCheckpoints.keys()).pop() 
        : null,
      lastCheckpointDuration: this.lastCheckpointCompletion > 0
        ? Array.from(this.completedCheckpoints.values()).pop()?.summary.endToEndDuration ?? 0
        : 0,
      isLocked: this.checkpointLock,
    };
  }

  /**
   * Cleanup old checkpoints
   */
  private cleanupOldCheckpoints(): void {
    const maxCheckpoints = 10;
    if (this.completedCheckpoints.size > maxCheckpoints) {
      const sorted = Array.from(this.completedCheckpoints.entries())
        .sort((a, b) => a[1].timestamp - b[1].timestamp);
      
      const toDelete = sorted.slice(0, sorted.length - maxCheckpoints);
      for (const [id] of toDelete) {
        this.completedCheckpoints.delete(id);
      }
    }
  }

  /**
   * Add a checkpoint listener
   */
  addListener(listener: CheckpointListener): void {
    this.listeners.push(listener);
  }

  /**
   * Remove a checkpoint listener
   */
  removeListener(listener: CheckpointListener): void {
    const idx = this.listeners.indexOf(listener);
    if (idx >= 0) {
      this.listeners.splice(idx, 1);
    }
  }

  /**
   * Notify all listeners of checkpoint events
   */
  private notifyListeners(event: CheckpointEvent): void {
    for (const listener of this.listeners) {
      listener.onCheckpointEvent(event);
    }
  }

  /**
   * Trigger a periodic checkpoint
   */
  startPeriodicCheckpoints(): void {
    setInterval(async () => {
      if (!this.checkpointLock) {
        await this.startCheckpoint(uuidv4(), Date.now());
      }
    }, this.checkpointInterval);
  }
}

export interface CheckpointStats {
  pendingCount: number;
  completedCount: number;
  lastCheckpointId: string | null;
  lastCheckpointDuration: number;
  isLocked: boolean;
}

export interface CheckpointableOperator {
  operatorId: string;
  receiveSnapshotMarker(marker: SnapshotMarker): Promise<void>;
  snapshot(snapshotId: string): Promise<OperatorSnapshot>;
  prepareRestore(checkpointId: string): Promise<void>;
}

export type CheckpointListener = {
  onCheckpointEvent(event: CheckpointEvent): void;
};

export type CheckpointEvent =
  | { type: 'checkpoint-started'; checkpointId: string }
  | { type: 'checkpoint-completed'; checkpointId: string; summary: CheckpointSummary }
  | { type: 'checkpoint-failed'; checkpointId: string; reason: string }
  | { type: 'operator-ack'; checkpointId: string; operatorId: string; acknowledgedCount: number; totalOperators: number }
  | { type: 'restore-started'; checkpointId: string }
  | { type: 'restore-completed'; checkpointId: string };

/**
 * Channel manager for tracking in-flight records between operators
 * Used by Chandy-Lamport algorithm
 */
export class ChannelManager {
  private channels: Map<string, ChannelState> = new Map();
  private inFlightRecords: Map<string, StreamRecord[]> = new Map();

  /**
   * Register a channel between two operators
   */
  registerChannel(channelId: string, sourceId: string, targetId: string): void {
    this.channels.set(channelId, {
      channelId,
      sourceId,
      targetId,
      pendingRecords: [],
      lastSnapshotOffset: -1,
    });
    this.inFlightRecords.set(channelId, []);
  }

  /**
   * Record a sent record on a channel
   */
  recordSent(channelId: string, record: StreamRecord): void {
    const inFlight = this.inFlightRecords.get(channelId);
    if (inFlight) {
      inFlight.push(record);
    }
  }

  /**
   * Record an acknowledged record on a channel
   */
  recordAcknowledged(channelId: string, recordId: RecordIdType): void {
    const inFlight = this.inFlightRecords.get(channelId);
    if (inFlight) {
      const idx = inFlight.findIndex(r => r.id === recordId);
      if (idx >= 0) {
        inFlight.splice(idx, 1);
      }
    }
  }

  /**
   * Get pending records for a channel
   */
  getPendingRecords(channelId: string): StreamRecord[] {
    return this.inFlightRecords.get(channelId) || [];
  }

  /**
   * Snapshot channel state for checkpoint
   */
  snapshotChannel(channelId: string): ChannelSnapshot {
    const channel = this.channels.get(channelId);
    const inFlight = this.inFlightRecords.get(channelId) || [];
    
    if (channel) {
      channel.lastSnapshotOffset = inFlight.length;
    }

    return {
      channelId,
      partnerId: channel?.targetId || '',
      pendingRecords: [...inFlight],
      lastAckedOffset: channel?.lastSnapshotOffset || -1,
    };
  }

  /**
   * Clear in-flight records after snapshot
   */
  clearInFlight(channelId: string): void {
    const channel = this.channels.get(channelId);
    if (channel) {
      channel.lastSnapshotOffset = this.inFlightRecords.get(channelId)?.length || 0;
    }
  }
}

export interface ChannelState {
  channelId: string;
  sourceId: string;
  targetId: string;
  pendingRecords: StreamRecord[];
  lastSnapshotOffset: number;
}

export interface ChannelSnapshot {
  channelId: string;
  partnerId: string;
  pendingRecords: StreamRecord[];
  lastAckedOffset: number;
}

/**
 * Two-phase commit coordinator for exactly-once transactions
 */
export class TwoPhaseCommitCoordinator {
  private transactions: Map<string, TwoPhaseCommitTransaction> = new Map();
  private listeners: TwoPhaseCommitListener[] = [];
  private timeoutMs: number;

  constructor(timeoutMs: number = 60000) {
    this.timeoutMs = timeoutMs;
    this.startTimeoutChecker();
  }

  /**
   * Begin a new transaction
   */
  beginTransaction(transactionId: string): void {
    this.transactions.set(transactionId, {
      transactionId,
      status: 'PENDING',
      startTime: Date.now(),
      preCommitData: new Map(),
    });
  }

  /**
   * Pre-commit a transaction (phase 1)
   */
  async preCommit(transactionId: string, preCommitData: unknown): Promise<void> {
    const transaction = this.transactions.get(transactionId);
    if (!transaction) {
      throw new Error(`Transaction ${transactionId} not found`);
    }

    transaction.status = 'PREPARING';
    transaction.preCommitData.set('data', preCommitData);
    transaction.prepareTime = Date.now();

    // Notify all participants to prepare
    for (const listener of this.listeners) {
      await listener.onPrepare(transactionId, preCommitData);
    }

    transaction.status = 'PREPARED';
  }

  /**
   * Commit a transaction (phase 2)
   */
  async commit(transactionId: string): Promise<void> {
    const transaction = this.transactions.get(transactionId);
    if (!transaction) {
      throw new Error(`Transaction ${transactionId} not found`);
    }

    if (transaction.status !== 'PREPARED') {
      throw new Error(`Transaction ${transactionId} not in PREPARED state`);
    }

    transaction.status = 'COMMITTING';
    transaction.commitTime = Date.now();

    for (const listener of this.listeners) {
      await listener.onCommit(transactionId);
    }

    transaction.status = 'COMMITTED';
    this.cleanupTransaction(transactionId);
  }

  /**
   * Abort a transaction
   */
  async abort(transactionId: string): Promise<void> {
    const transaction = this.transactions.get(transactionId);
    if (!transaction) {
      return; // Already cleaned up or never existed
    }

    transaction.status = 'ABORTING';

    for (const listener of this.listeners) {
      await listener.onAbort(transactionId);
    }

    transaction.status = 'ABORTED';
    this.cleanupTransaction(transactionId);
  }

  /**
   * Get transaction status
   */
  getTransactionStatus(transactionId: string): string | null {
    return this.transactions.get(transactionId)?.status || null;
  }

  /**
   * Add a listener for transaction events
   */
  addListener(listener: TwoPhaseCommitListener): void {
    this.listeners.push(listener);
  }

  /**
   * Check for timed out transactions
   */
  private startTimeoutChecker(): void {
    setInterval(() => {
      const now = Date.now();
      for (const [id, tx] of this.transactions) {
        if (now - tx.startTime > this.timeoutMs && 
            (tx.status === 'PENDING' || tx.status === 'PREPARING')) {
          this.abort(id).catch(console.error);
        }
      }
    }, 10000);
  }

  /**
   * Cleanup completed/aborted transactions
   */
  private cleanupTransaction(transactionId: string): void {
    setTimeout(() => {
      this.transactions.delete(transactionId);
    }, 60000);
  }
}

export interface TwoPhaseCommitTransaction {
  transactionId: string;
  status: 'PENDING' | 'PREPARING' | 'PREPARED' | 'COMMITTING' | 'COMMITTED' | 'ABORTING' | 'ABORTED';
  startTime: number;
  prepareTime?: number;
  commitTime?: number;
  preCommitData: Map<string, unknown>;
}

export interface TwoPhaseCommitListener {
  onPrepare(transactionId: string, data: unknown): Promise<void>;
  onCommit(transactionId: string): Promise<void>;
  onAbort(transactionId: string): Promise<void>;
}

/**
 * Idempotent producer for exactly-once message delivery
 */
export class IdempotentProducer {
  private producerId: string;
  private sequenceNumbers: Map<string, number> = new Map();
  private acknowledgedOffsets: Map<string, number> = new Map();
  private pendingMessages: Map<string, PendingMessage> = new Map();
  private checkpointInterval: number;
  private listeners: IdempotentProducerListener[] = [];

  constructor(producerId: string, checkpointIntervalMs: number = 30000) {
    this.producerId = producerId;
    this.checkpointInterval = checkpointIntervalMs;
  }

  /**
   * Send a message idempotently
   */
  async send(
    destination: string,
    sequenceNumber: number,
    payload: unknown
  ): Promise<SendResult> {
    const key = `${destination}:${sequenceNumber}`;
    
    // Check if already acknowledged
    const lastSeq = this.sequenceNumbers.get(destination) || 0;
    if (sequenceNumber <= lastSeq) {
      return { status: 'DUPLICATE', alreadyAcknowledged: true };
    }

    // Check if pending
    if (this.pendingMessages.has(key)) {
      return { status: 'PENDING', alreadyAcknowledged: false };
    }

    // Add to pending
    this.pendingMessages.set(key, {
      destination,
      sequenceNumber,
      payload,
      sendTime: Date.now(),
      retries: 0,
    });

    // Notify listeners to send
    for (const listener of this.listeners) {
      await listener.onSend(destination, sequenceNumber, payload);
    }

    return { status: 'SENT', alreadyAcknowledged: false };
  }

  /**
   * Acknowledge a message
   */
  acknowledge(destination: string, sequenceNumber: number): void {
    const key = `${destination}:${sequenceNumber}`;
    this.pendingMessages.delete(key);
    
    const currentSeq = this.sequenceNumbers.get(destination) || 0;
    if (sequenceNumber > currentSeq) {
      this.sequenceNumbers.set(destination, sequenceNumber);
    }
  }

  /**
   * Mark a message as failed
   */
  markFailed(destination: string, sequenceNumber: number, retry: boolean): void {
    const key = `${destination}:${sequenceNumber}`;
    const message = this.pendingMessages.get(key);
    
    if (message) {
      if (retry && message.retries < 3) {
        message.retries++;
      } else {
        this.pendingMessages.delete(key);
        for (const listener of this.listeners) {
          listener.onFailed(destination, sequenceNumber);
        }
      }
    }
  }

  /**
   * Add a listener
   */
  addListener(listener: IdempotentProducerListener): void {
    this.listeners.push(listener);
  }

  /**
   * Checkpoint producer state
   */
  checkpoint(): Uint8Array {
    const data = {
      producerId: this.producerId,
      sequenceNumbers: Array.from(this.sequenceNumbers.entries()),
      acknowledgedOffsets: Array.from(this.acknowledgedOffsets.entries()),
    };
    return new TextEncoder().encode(JSON.stringify(data));
  }

  /**
   * Restore from checkpoint
   */
  restore(bytes: Uint8Array): void {
    const decoder = new TextDecoder();
    const data = JSON.parse(decoder.decode(bytes));
    this.producerId = data.producerId;
    this.sequenceNumbers = new Map(data.sequenceNumbers);
    this.acknowledgedOffsets = new Map(data.acknowledgedOffsets);
  }
}

export interface PendingMessage {
  destination: string;
  sequenceNumber: number;
  payload: unknown;
  sendTime: number;
  retries: number;
}

export interface SendResult {
  status: 'SENT' | 'PENDING' | 'DUPLICATE';
  alreadyAcknowledged: boolean;
}

export interface IdempotentProducerListener {
  onSend(destination: string, sequenceNumber: number, payload: unknown): Promise<void>;
  onFailed(destination: string, sequenceNumber: number): void;
}
