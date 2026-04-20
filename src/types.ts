/**
 * Ethereal - Distributed Stream Processing with Exactly-Once Semantics
 * Core Type Definitions
 */

import { v4 as uuidv4 } from 'uuid';

// ============================================================================
// Core Stream Types
// ============================================================================

/** Unique identifier for records */
export type RecordId = string & { readonly brand: unique symbol };
export const RecordId = {
  create: (): RecordId => uuidv4() as RecordId,
};

/** Timestamp with event time semantics */
export interface EventTime {
  timestamp: number;
  source: string;
  sequence: number;
}

/** Processing time marker */
export interface ProcessingTime {
  wallClock: number;
  operatorId: string;
}

/** Stream record with full lineage */
export interface StreamRecord<T = unknown> {
  id: RecordId;
  value: T;
  eventTime: EventTime;
  processingTime: number;
  watermark?: Watermark;
  origin: string;
  partition: number;
  offset: number;
  headers: Record<string, string>;
}

/** Watermark for event time progress tracking */
export interface Watermark {
  timestamp: number;
  source: string;
  isIdle: boolean;
}

/** Stream partition information */
export interface StreamPartition {
  id: number;
  startOffset: number;
  endOffset: number;
  latestOffset: number;
  watermark: Watermark;
  isActive: boolean;
}

/** Stream source configuration */
export interface StreamSource<T = unknown> {
  name: string;
  partitions: StreamPartition[];
  parallelism: number;
  properties: Record<string, string>;
}

// ============================================================================
// Exactly-Once Delivery Types
// ============================================================================

/** Transaction state for exactly-once processing */
export interface TransactionState {
  transactionId: string;
  status: TransactionStatus;
  startOffset: number;
  endOffset: number;
  checkpointId: string;
  preparedAt?: number;
  committedAt?: number;
  abortedAt?: number;
}

export enum TransactionStatus {
  PENDING = 'PENDING',
  PREPARED = 'PREPARED',
  COMMITTED = 'COMMITTED',
  ABORTED = 'ABORTED',
}

/** Record acknowledgment tracking */
export interface Acknowledgment {
  recordId: RecordId;
  producerId: string;
  status: AcknowledgmentStatus;
  timestamp: number;
  retries: number;
}

export enum AcknowledgmentStatus {
  PENDING = 'PENDING',
  ACKNOWLEDGED = 'ACKNOWLEDGED',
  FAILED = 'FAILED',
  DUPLICATE = 'DUPLICATE',
}

/** Idempotent producer state */
export interface IdempotentProducerState {
  producerId: string;
  sequenceNumbers: Map<string, number>;
  acknowledgedOffsets: Map<number, number>;
  lastCheckpoint: string;
}

// ============================================================================
// Checkpoint and Snapshot Types
// ============================================================================

/** Distributed snapshot marker (Chandy-Lamport) */
export interface SnapshotMarker {
  snapshotId: string;
  type: MarkerType;
  timestamp: number;
  source: string;
  operatorId: string;
}

export enum MarkerType {
  SNAPSHOT_START = 'SNAPSHOT_START',
  SNAPSHOT_DATA = 'SNAPSHOT_DATA',
  SNAPSHOT_COMPLETE = 'SNAPSHOT_COMPLETE',
  SNAPSHOT_ABORT = 'SNAPSHOT_ABORT',
}

/** Operator state snapshot */
export interface OperatorSnapshot {
  operatorId: string;
  snapshotId: string;
  state: Map<string, Uint8Array>;
  inputChannels: ChannelSnapshot[];
  outputChannels: ChannelSnapshot[];
  watermark: Watermark;
  metadata: SnapshotMetadata;
}

export interface ChannelSnapshot {
  channelId: string;
  partnerId: string;
  pendingRecords: StreamRecord[];
  lastAckedOffset: number;
}

export interface SnapshotMetadata {
  timestamp: number;
  version: string;
  checksum: string;
  size: number;
  operatorType: string;
}

/** Checkpoint coordinator message */
export interface CheckpointMessage {
  checkpointId: string;
  operatorId: string;
  type: CheckpointMessageType;
  payload?: unknown;
}

export enum CheckpointMessageType {
  TRIGGER_CHECKPOINT = 'TRIGGER_CHECKPOINT',
  SNAPSHOT_REQUEST = 'SNAPSHOT_REQUEST',
  SNAPSHOT_RESPONSE = 'SNAPSHOT_RESPONSE',
  SNAPSHOT_ACK = 'SNAPSHOT_ACK',
  CHECKPOINT_COMPLETE = 'CHECKPOINT_COMPLETE',
  CHECKPOINT_FAILED = 'CHECKPOINT_FAILED',
  CHECKPOINT_RESTORE = 'CHECKPOINT_RESTORE',
}

// ============================================================================
// Window Types
// ============================================================================

/** Window assignment function */
export type WindowAssigner<T> = (record: StreamRecord<T>) => Window[];

/** Window trigger function */
export type WindowTrigger = (context: TriggerContext) => TriggerResult;

export interface TriggerContext {
  window: Window;
  watermark: Watermark;
  processingTime: number;
  lateDataArrivals: number;
}

export interface TriggerResult {
  fire: boolean;
  purge: boolean;
}

/** Base window interface */
export interface Window {
  id: string;
  start: number;
  end: number;
  type: WindowType;
}

export enum WindowType {
  TUMBLING = 'TUMBLING',
  SLIDING = 'SLIDING',
  SESSION = 'SESSION',
  GLOBAL = 'GLOBAL',
  COUNT = 'COUNT',
}

export interface TumblingWindow extends Window {
  type: WindowType.TUMBLING;
}

export interface SlidingWindow extends Window {
  type: WindowType.SLIDING;
  slideInterval: number;
}

export interface SessionWindow extends Window {
  type: WindowType.SESSION;
  gap: number;
  maxGap: number;
}

export interface CountWindow extends Window {
  type: WindowType.COUNT;
  count: number;
}

/** Window watermark strategy */
export enum WatermarkStrategy {
  STRICT = 'STRICT',
  PERMISSIVE = 'PERMISSIVE',
  ALLOWED_LATENESS = 'ALLOWED_LATENESS',
}

export interface WindowResult<W extends Window, R> {
  window: W;
  result: R;
  isLate: boolean;
  lateDataDiscarded: number;
}

// ============================================================================
// Join Types
// ============================================================================

/** Join type enumeration */
export enum JoinType {
  INNER = 'INNER',
  LEFT = 'LEFT',
  RIGHT = 'RIGHT',
  FULL = 'FULL',
  SEMI = 'SEMI',
  ANTI = 'ANTI',
}

/** Join condition */
export interface JoinCondition<T1, T2> {
  leftKey: (record: T1) => string;
  rightKey: (record: T2) => string;
  leftAdditional?: (record: T1) => boolean;
  rightAdditional?: (record: T2) => boolean;
}

/** Stream join state */
export interface StreamJoinState<K, V1, V2> {
  leftBuffer: Map<K, JoinBufferEntry<V1>>;
  rightBuffer: Map<K, JoinBufferEntry<V2>>;
  emittedPairs: Set<string>;
}

/** Join buffer entry with TTL */
export interface JoinBufferEntry<T> {
  value: T;
  eventTime: number;
  watermark: Watermark;
  emitted: boolean;
}

// ============================================================================
// Stateful Processing Types
// ============================================================================

/** Keyed state descriptor */
export interface ValueStateDescriptor<T> {
  type: 'value';
  name: string;
  defaultValue?: T;
}

export interface ListStateDescriptor<T> {
  type: 'list';
  name: string;
}

export interface MapStateDescriptor<K, V> {
  type: 'map';
  name: string;
}

export interface AggregatingStateDescriptor<S, T, R> {
  type: 'aggregating';
  name: string;
  aggregator: Aggregator<S, T, R>;
  initialValue: S;
}

export type StateDescriptor<T, S = unknown> =
  | ValueStateDescriptor<T>
  | ListStateDescriptor<T>
  | MapStateDescriptor<string, unknown>
  | AggregatingStateDescriptor<S, T, S>;

/** State backend interface */
export interface StateBackend {
  get<K, V>(namespace: string, key: K): Promise<V | undefined>;
  put<K, V>(namespace: string, key: K, value: V): Promise<void>;
  remove<K>(namespace: string, key: K): Promise<void>;
  iterate(namespace: string): AsyncIterable<[string, unknown]>;
  checkpoint(checkpointId: string): Promise<Uint8Array>;
  restore(checkpointId: string, data: Uint8Array): Promise<void>;
  clear(namespace: string): Promise<void>;
}

/** Aggregator interface for stateful operations */
export interface Aggregator<S, T, R> {
  createAccumulator(): S;
  add(record: T, accumulator: S): S;
  getResult(accumulator: S): R;
  merge(accumulator1: S, accumulator2: S): S;
}

// ============================================================================
// Flow Control and Backpressure Types
// ============================================================================

/** Channel metrics */
export interface ChannelMetrics {
  channelId: string;
  pendingRecords: number;
  throughput: number;
  latency: number;
  utilization: number;
  watermark: Watermark;
}

/** Backpressure configuration */
export interface BackpressureConfig {
  lowWatermark: number;
  highWatermark: number;
  strategy: BackpressureStrategy;
  recoveryTimeout: number;
}

export enum BackpressureStrategy {
  BLOCKING = 'BLOCKING',
  DROPPING = 'DROPPING',
  SPILLING = 'SPILLING',
  ADAPTIVE = 'ADAPTIVE',
}

/** Flow control signal */
export interface FlowControlSignal {
  type: FlowControlType;
  channelId: string;
  value: number;
  timestamp: number;
}

export enum FlowControlType {
  CREDIT_AVAILABLE = 'CREDIT_AVAILABLE',
  CREDIT_REQUEST = 'CREDIT_REQUEST',
  PAUSE = 'PAUSE',
  RESUME = 'RESUME',
  THROTTLE = 'THROTTLE',
}

// ============================================================================
// Operator Types
// ============================================================================

/** Stream operator interface */
export interface StreamOperator<I, O> {
  readonly operatorId: string;
  readonly parallelism: number;
  readonly description: string;
  
  open(context: OperatorContext): Promise<void>;
  process(record: StreamRecord<I>, context: ProcessingContext): Promise<void>;
  processWatermark(watermark: Watermark, context: ProcessingContext): Promise<void>;
  snapshot(snapshotId: string): Promise<OperatorSnapshot>;
  restore(snapshot: OperatorSnapshot): Promise<void>;
  close(): Promise<void>;
}

/** Operator lifecycle context */
export interface OperatorContext {
  getStateBackend(): StateBackend;
  getCheckpointCoordinator(): CheckpointCoordinator;
  getMetricGroup(): MetricGroup;
  getRuntimeContext(): RuntimeContext;
}

/** Record processing context */
export interface ProcessingContext {
  currentWatermark: Watermark;
  currentEventTime: number;
  currentProcessingTime: number;
  output: OutputCollector<O>;
  sideOutput<T>(tag: OutputTag<T>): void;
}

/** Output collector for emitting records */
export interface OutputCollector<T> {
  collect(record: StreamRecord<T>, timestamp?: number): void;
  collectWithTimestamp(record: T, timestamp: number): void;
  emitBatch(records: StreamRecord<T>[]): void;
}

/** Output tag for side outputs */
export interface OutputTag<T> {
  id: string;
  type: 'main' | 'side';
}

// ============================================================================
// Graph and Topology Types
// ============================================================================

/** Stream graph node */
export interface StreamNode {
  id: string;
  operator: StreamOperator<unknown, unknown>;
  parallelism: number;
  inputEdges: StreamEdge[];
  outputEdges: StreamEdge[];
  partitioner: Partitioner<unknown>;
  uid: string;
  name: string;
  chainedOperators: StreamNode[];
}

/** Stream graph edge */
export interface StreamEdge {
  id: string;
  sourceId: string;
  targetId: string;
  sourceOutputTag?: string;
  targetInputTag?: string;
  partitioner: Partitioner<unknown>;
  shuffleMode: ShuffleMode;
}

/** Shuffle mode for data distribution */
export enum ShuffleMode {
  FORWARD = 'FORWARD',
  REBALANCE = 'REBALANCE',
  HASH = 'HASH',
  BROADCAST = 'BROADCAST',
  KEY_BY = 'KEY_BY',
  GLOBAL = 'GLOBAL',
  PASS_THROUGH = 'PASS_THROUGH',
}

/** Partitioner interface */
export interface Partitioner<T> {
  partition(record: StreamRecord<T>, numPartitions: number): number;
}

/** Stream execution environment */
export interface StreamExecutionEnvironment {
  addSource<T>(source: SourceFunction<T>): DataStreamSource<T>;
  addSink<T>(sink: SinkFunction<T>): void;
  execute(name?: string): Promise<JobExecutionResult>;
  getStreamGraph(): StreamGraph;
}

/** Data stream source */
export interface DataStreamSource<T> {
  uid(uid: string): DataStreamSource<T>;
  name(name: string): DataStreamSource<T>;
  setParallelism(parallelism: number): DataStreamSource<T>;
  assignTimestamps(extractor: TimestampExtractor<T>): DataStreamSource<T>;
  partition(type: ShuffleMode): DataStreamSource<T>;
  keyBy<K>(keySelector: (record: T) => K): KeyedDataStream<T, K>;
}

/** Keyed data stream */
export interface KeyedDataStream<T, K> {
  map<R>(mapper: (record: T) => R): KeyedDataStream<R, K>;
  filter(predicate: (record: T) => boolean): KeyedDataStream<T, K>;
  flatMap<R>(flatMapper: (record: T) => R[]): KeyedDataStream<R, K>;
  keyBy<K2>(keySelector: (record: T) => K2): KeyedDataStream<T, K2>;
  window(assigner: WindowAssigner<T>): WindowedDataStream<T>;
  reduce(reducer: (a: T, b: T) => T): DataStream<T>;
  aggregate<A, R>(aggregator: Aggregator<A, T, R>): DataStream<R>;
  process(processFunction: ProcessFunction<T, R>): DataStream<R>;
  sideOutputLateData<T2>(outputTag: OutputTag<T2>): KeyedDataStream<T, K>;
}

/** Unkeyed data stream */
export interface DataStream<T> {
  map<R>(mapper: (record: T) => R): DataStream<R>;
  filter(predicate: (record: T) => boolean): DataStream<T>;
  flatMap<R>(flatMapper: (record: T) => R[]): DataStream<R>;
  window(assigner: WindowAssigner<T>): WindowedDataStream<T>;
  reduce(reducer: (a: T, b: T) => T): DataStream<T>;
  aggregate<A, R>(aggregator: Aggregator<A, T, R>): DataStream<R>;
  process(processFunction: ProcessFunction<T, R>): DataStream<R>;
  union(...streams: DataStream<T>[]): DataStream<T>;
  connect<T2>(other: DataStream<T2>): ConnectedStreams<T, T2>;
  name(name: string): DataStream<T>;
  uid(uid: string): DataStream<T>;
  setParallelism(parallelism: number): DataStream<T>;
  disableChaining(): DataStream<T>;
  startNewChain(): DataStream<T>;
  shuffle(mode: ShuffleMode): DataStream<T>;
  print(): DataStream<T>;
  writeAsText(path: string): DataStream<T>;
}

/** Connected streams for co-processing */
export interface ConnectedStreams<T1, T2> {
  map<R>(mapper: (record1: T1, record2: T2) => R): DataStream<R>;
  flatMap<R>(flatMapper: (record1: T1, record2: T2) => R[]): DataStream<R>;
  keyBy<K>(keySelector1: (r: T1) => K, keySelector2: (r: T2) => K): KeyedConnectedStreams<T1, T2, K>;
  process(coProcessFunction: CoProcessFunction<T1, T2>): void;
}

/** Keyed connected streams */
export interface KeyedConnectedStreams<T1, T2, K> {
  flatMap<R>(flatMapper: (r1: T1, r2: T2) => R[]): DataStream<R>;
  process(coProcessFunction: CoProcessFunction<T1, T2>): void;
}

/** Windowed data stream */
export interface WindowedDataStream<T> {
  aggregate<R>(aggregator: Aggregator<unknown, T, R>): DataStream<R>;
  aggregate<R>(
    aggregator: Aggregator<unknown, T, R>,
    windowFunction: WindowFunction<T, R>
  ): DataStream<R>;
  reduce<R>(reducer: (a: T, b: T) => R): DataStream<R>;
  process(windowFunction: WindowFunction<T, T>): DataStream<T>;
  allowedLateness(lateness: number): WindowedDataStream<T>;
  sideOutputLateData<T2>(outputTag: OutputTag<T2>): DataStream<T2>;
}

/** Window function interface */
export interface WindowFunction<T, R> {
  apply(
    window: Window,
    records: Iterable<StreamRecord<T>>,
    context: WindowContext
  ): R | Iterable<R>;
}

/** Window processing context */
export interface WindowContext {
  watermark: Watermark;
  currentProcessingTime: number;
  lateDataCount: number;
  output: OutputCollector<R>;
}

// ============================================================================
// Source and Sink Functions
// ============================================================================

/** Source function interface */
export interface SourceFunction<T> {
  run(ctx: SourceContext<T>): void;
  cancel(): void;
}

export interface SourceContext<T> {
  collect(record: T): void;
  collectWithTimestamp(record: T, timestamp: number): void;
  output(): OutputTag<T>;
  getCurrentWatermark(): Watermark;
  getCheckpointLock(): unknown;
  markAsTemporarilyIdle(): void;
  restartWithDelay(reason: string): void;
}

/** Sink function interface */
export interface SinkFunction<T> {
  invoke(record: T, context: SinkContext): Promise<void>;
  commit(transaction: TransactionState): Promise<void>;
  abort(transaction: TransactionState): Promise<void>;
}

export interface SinkContext {
  getCurrentWatermark(): Watermark;
  getCheckpointLock(): unknown;
}

/** Timestamp extractor for event time */
export interface TimestampExtractor<T> {
  extractTimestamp(record: T, previousElementTimestamp: number): number;
}

// ============================================================================
// Process Functions
// ============================================================================

/** Process function for keyed streams */
export interface ProcessFunction<T, R> {
  processElement(record: T, context: ProcessFunctionContext): R | Iterable<R>;
  onTimer(timestamp: number, context: TimerContext): R | Iterable<R>;
}

/** Process function context */
export interface ProcessFunctionContext {
  currentKey(): string;
  timestamp(): number;
  watermark(): Watermark;
  processingTime(): number;
  timerService(): TimerService;
  output(): OutputCollector<R>;
  sideOutput<T>(tag: OutputTag<T>): void;
}

/** Timer service for scheduling callbacks */
export interface TimerService {
  registerProcessingTimeTimer(timestamp: number): void;
  registerEventTimeTimer(timestamp: number): void;
  deleteProcessingTimeTimer(timestamp: number): void;
  deleteEventTimeTimer(timestamp: number): void;
  currentProcessingTime(): number;
  currentWatermark(): number;
}

/** Timer context */
export interface TimerContext {
  currentKey(): string;
  timestamp(): number;
  timerService(): TimerService;
  output(): OutputCollector<R>;
}

/** Co-process function for connected streams */
export interface CoProcessFunction<T1, T2> {
  processElement1(record: T1, context: CoProcessFunctionContext<T1, T2>): void;
  processElement2(record: T2, context: CoProcessFunctionContext<T1, T2>): void;
  onTimer(timestamp: number, context: CoTimerContext<T1, T2>): void;
}

/** Co-process function context */
export interface CoProcessFunctionContext<T1, T2> {
  currentKey(): string;
  timestamp(): number;
  output(): OutputCollector<unknown>;
  collect1(record: T1): void;
  collect2(record: T2): void;
}

/** Co-timer context */
export interface CoTimerContext<T1, T2> {
  currentKey(): string;
  timestamp(): number;
  collect1(record: T1): void;
  collect2(record: T2): void;
}

// ============================================================================
// Checkpoint Coordinator Types
// ============================================================================

/** Checkpoint coordinator interface */
export interface CheckpointCoordinator {
  startCheckpoint(checkpointId: string, triggerTimestamp: number): Promise<void>;
  acknowledgeCheckpoint(
    operatorId: string,
    checkpointId: string,
    snapshot: OperatorSnapshot
  ): Promise<void>;
  abortCheckpoint(checkpointId: string, reason: string): Promise<void>;
  getLatestCompletedCheckpoint(): Promise<CheckpointInfo | null>;
  restoreFromCheckpoint(checkpointId: string): Promise<void>;
}

/** Checkpoint information */
export interface CheckpointInfo {
  checkpointId: string;
  timestamp: number;
  triggeredTimestamp: number;
  acknowledgedOperators: Set<string>;
  totalOperators: number;
  status: CheckpointStatus;
  summary: CheckpointSummary;
}

export enum CheckpointStatus {
  INITIATED = 'INITIATED',
  IN_PROGRESS = 'IN_PROGRESS',
  COMPLETED = 'COMPLETED',
  FAILED = 'FAILED',
  RESTORED = 'RESTORED',
}

export interface CheckpointSummary {
  stateSize: number;
  endToEndDuration: number;
  alignmentDuration: number;
  processedRecords: number;
  acknowledgedRecords: number;
}

// ============================================================================
// Metrics Types
// ============================================================================

/** Metric group for reporting metrics */
export interface MetricGroup {
  addMetric(name: string, metric: Metric): void;
  getMetrics(): Map<string, Metric>;
  counter(name: string): Counter;
  gauge<T>(name: string, gauge: Gauge<T>): void;
  histogram(name: string, histogram: Histogram): void;
  meter(name: string): Meter;
}

/** Base metric interface */
export interface Metric {
  getName(): string;
  getDescription(): string;
}

/** Counter metric */
export interface Counter extends Metric {
  increment(value?: number): void;
  getCount(): number;
  reset(): void;
}

/** Gauge metric */
export interface Gauge<T> {
  getValue(): T;
}

/** Histogram metric */
export interface Histogram extends Metric {
  update(value: number): void;
  getCount(): number;
  getMean(): number;
  getStdDev(): number;
  getQuantile(quantile: number): number;
}

/** Meter metric */
export interface Meter extends Metric {
  markEvent(value?: number): void;
  getRate(): number;
  getCount(): number;
}

// ============================================================================
// Runtime Types
// ============================================================================

/** Runtime context */
export interface RuntimeContext {
  getTaskName(): string;
  getTaskNameWithSubtasks(): string;
  getNumberOfParallelSubtasks(): number;
  getIndexOfThisSubtask(): number;
  getAttemptNumber(): number;
  getJobId(): string;
  getTaskId(): string;
  getJobConfiguration(): JobConfiguration;
}

/** Job configuration */
export interface JobConfiguration {
  checkpointInterval: number;
  checkpointTimeout: number;
  minPauseBetweenCheckpoints: number;
  maxConcurrentCheckpoints: number;
  checkpointRetention: CheckpointRetention;
  stateBackend: string;
  parallelism: number;
  maxParallelism: number;
}

export enum CheckpointRetention {
  RETAIN_ON_CANCELLATION = 'RETAIN_ON_CANCELLATION',
  RETAIN_ON_FAILURE = 'RETAIN_ON_FAILURE',
  DELETE_ON_CANCELLATION = 'DELETE_ON_CANCELLATION',
}

/** Job execution result */
export interface JobExecutionResult {
  jobId: string;
  status: JobStatus;
  startTime: number;
  endTime?: number;
  accumulatorResults: Map<string, unknown>;
  netRuntime: number;
}

export enum JobStatus {
  INITIALIZING = 'INITIALIZING',
  RUNNING = 'RUNNING',
  FAILING = 'FAILING',
  FAILED = 'FAILED',
  CANCELLING = 'CANCELLING',
  CANCELED = 'CANCELED',
  SUSPENDING = 'SUSPING',
  SUSPENDED = 'SUSPENDED',
  FINISHED = 'FINISHED',
  RESTARTING = 'RESTARTING',
}

/** Stream graph */
export interface StreamGraph {
  addOperator(id: string, operator: StreamOperator<unknown, unknown>): void;
  addEdge(sourceId: string, targetId: string, sourceTag?: string, targetTag?: string): void;
  getSources(): StreamNode[];
  getSinks(): StreamNode[];
  getAllNodes(): StreamNode[];
  getAllEdges(): StreamEdge[];
}

// ============================================================================
// Auto-Scaling Types
// ============================================================================

/** Scaling policy */
export interface ScalingPolicy {
  type: ScalingPolicyType;
  targetUtilization: number;
  minParallelism: number;
  maxParallelism: number;
  scaleUpThreshold: number;
  scaleDownThreshold: number;
  scaleUpCooldown: number;
  scaleDownCooldown: number;
}

export enum ScalingPolicyType {
  FIXED = 'FIXED',
  THROUGHPUT = 'THROUGHPUT',
  LAG = 'LAG',
  LATENCY = 'LATENCY',
  CUSTOM = 'CUSTOM',
}

/** Scaling action */
export interface ScalingAction {
  type: ScalingActionType;
  operatorId: string;
  currentParallelism: number;
  targetParallelism: number;
  reason: string;
  timestamp: number;
}

export enum ScalingActionType {
  SCALE_UP = 'SCALE_UP',
  SCALE_DOWN = 'SCALE_DOWN',
  RESCALE = 'RESCALE',
  REBALANCE = 'REBALANCE',
}

/** Auto-scaler interface */
export interface AutoScaler {
  evaluate(): Promise<ScalingAction[]>;
  execute(action: ScalingAction): Promise<void>;
  getStatus(): ScalingStatus;
}

export interface ScalingStatus {
  currentParallelism: Map<string, number>;
  targetParallelism: Map<string, number>;
  lastScaleTime: Map<string, number>;
  pendingActions: ScalingAction[];
  utilization: Map<string, number>;
}
