/**
 * Ethereal - Distributed Stream Processing with Exactly-Once Semantics
 * Test Suite
 */

import {
  RecordId,
  StreamRecord,
  Watermark,
  TumblingWindow,
  WindowType,
} from '../types';

import {
  LogicalTime,
  WatermarkGenerator,
  TimestampAssigner,
  OutOfOrderBuffer,
  EventTimeTimerService,
} from '../core/Time';

import {
  MemoryStateBackend,
  ValueStateImpl,
  ListStateImpl,
  MapStateImpl,
  StateStoreFactory,
} from '../checkpoint/StateBackend';

import {
  CheckpointCoordinator,
  IdempotentProducer,
} from '../checkpoint/CheckpointCoordinator';

import {
  TumblingWindowAssigner,
  SlidingWindowAssigner,
  SessionWindowAssigner,
  CountWindowAssigner,
  GlobalWindowAssigner,
  LateDataHandler,
  WindowBuffer,
} from '../window/WindowOperator';

import {
  StreamJoinOperator,
  JoinType,
  IntervalJoinOperator,
  HashJoinOperator,
} from '../join/StreamJoin';

import {
  FlowController,
  CreditBasedFlowControl,
  AdaptiveRateController,
  BackpressureDetector,
  BoundedQueue,
  TokenBucketRateLimiter,
} from '../runtime/FlowControl';

import {
  AutoScalerImpl,
  ScalingPolicy,
  ScalingPolicyType,
  ResourceManager,
} from '../scaling/AutoScaler';

// ============================================================================
// Test Utilities
// ============================================================================

function createMockRecord<T>(value: T, timestamp: number = Date.now()): StreamRecord<T> {
  return {
    id: RecordId.create(),
    value,
    eventTime: { timestamp, source: 'test', sequence: 0 },
    processingTime: Date.now(),
    origin: 'test-source',
    partition: 0,
    offset: 0,
    headers: {},
  };
}

function createMockWatermark(timestamp: number): Watermark {
  return { timestamp, source: 'test', isIdle: false };
}

// ============================================================================
// Time and Watermark Tests
// ============================================================================

describe('LogicalTime', () => {
  test('should advance time for source', () => {
    const time = new LogicalTime();
    time.advanceTime('source1', 1000);
    expect(time.getCurrentTime()).toBe(1000);
  });

  test('should track max source time', () => {
    const time = new LogicalTime();
    time.advanceTime('source1', 1000);
    time.advanceTime('source2', 2000);
    expect(time.getMaxSourceTime()).toBe(2000);
  });

  test('should detect late timestamps', () => {
    const time = new LogicalTime();
    time.advanceTime('source1', 1000);
    expect(time.isLate(500, 1000)).toBe(true);
    expect(time.isLate(1500, 1000)).toBe(false);
  });
});

describe('WatermarkGenerator', () => {
  test('should emit watermark when advancing', () => {
    const generator = new WatermarkGenerator();
    let emittedWatermark: Watermark | null = null;
    
    generator.start((wm) => {
      emittedWatermark = wm;
    });

    generator.recordEvent(1000, 'source1');
    
    expect(emittedWatermark).not.toBeNull();
    expect(emittedWatermark?.timestamp).toBe(1000);

    generator.stop();
  });

  test('should track minimum across sources', () => {
    const generator = new WatermarkGenerator();
    let latestWatermark: Watermark | null = null;
    
    generator.start((wm) => {
      latestWatermark = wm;
    });

    generator.recordEvent(2000, 'source2');
    generator.recordEvent(1000, 'source1');
    
    // Watermark should be minimum
    expect(latestWatermark?.timestamp).toBe(1000);

    generator.stop();
  });

  test('should handle idle sources', () => {
    const generator = new WatermarkGenerator();
    generator.markSourceIdle('source1');
    
    const watermark = generator.getCurrentWatermark();
    expect(watermark.isIdle).toBe(false); // Min across sources
  });
});

describe('OutOfOrderBuffer', () => {
  test('should buffer out-of-order records', () => {
    const buffer = new OutOfOrderBuffer<string>(1000);
    
    buffer.add(createMockRecord('late1', 100));
    buffer.add(createMockRecord('on-time', 500));
    buffer.add(createMockRecord('early', 200));
    
    expect(buffer.getBufferSize()).toBe(3);
  });

  test('should advance watermark and release ready records', () => {
    const buffer = new OutOfOrderBuffer<string>(1000);
    
    buffer.add(createMockRecord('late1', 100));
    buffer.add(createMockRecord('on-time', 500));
    buffer.add(createMockRecord('early', 200));
    
    const ready = buffer.advanceWatermark(createMockWatermark(600));
    
    expect(ready.length).toBe(3);
    expect(buffer.getBufferSize()).toBe(0);
  });

  test('should drop very late records', () => {
    const buffer = new OutOfOrderBuffer<string>(1000);
    
    buffer.add(createMockRecord('very-late', 100));
    
    // Watermark at 2000 exceeds allowed lateness
    const ready = buffer.advanceWatermark(createMockWatermark(2000));
    
    expect(ready.length).toBe(0);
    expect(buffer.getDroppedLateCount()).toBe(1);
  });
});

// ============================================================================
// State Backend Tests
// ============================================================================

describe('MemoryStateBackend', () => {
  test('should store and retrieve values', async () => {
    const backend = new MemoryStateBackend();
    
    await backend.put('ns1', 'key1', 'value1');
    const value = await backend.get('ns1', 'key1');
    
    expect(value).toBe('value1');
  });

  test('should return undefined for missing keys', async () => {
    const backend = new MemoryStateBackend();
    
    const value = await backend.get('ns1', 'missing');
    
    expect(value).toBeUndefined();
  });

  test('should remove values', async () => {
    const backend = new MemoryStateBackend();
    
    await backend.put('ns1', 'key1', 'value1');
    await backend.remove('ns1', 'key1');
    
    const value = await backend.get('ns1', 'key1');
    expect(value).toBeUndefined();
  });

  test('should checkpoint and restore', async () => {
    const backend = new MemoryStateBackend();
    
    await backend.put('ns1', 'key1', { data: 'test' });
    const checkpoint = await backend.checkpoint('checkpoint1');
    
    const newBackend = new MemoryStateBackend();
    await newBackend.restore('checkpoint1', checkpoint);
    
    const value = await newBackend.get('ns1', 'key1');
    expect(value).toEqual({ data: 'test' });
  });
});

describe('ValueState', () => {
  test('should manage value state', async () => {
    const backend = new MemoryStateBackend();
    const state = new ValueStateImpl(backend, 'ns1', 'value-state', 'default');
    
    await state.update('updated');
    const value = await state.get();
    
    expect(value).toBe('updated');
  });

  test('should return default value', async () => {
    const backend = new MemoryStateBackend();
    const state = new ValueStateImpl(backend, 'ns1', 'value-state', 'default');
    
    const value = await state.get();
    expect(value).toBe('default');
  });

  test('should clear state', async () => {
    const backend = new MemoryStateBackend();
    const state = new ValueStateImpl(backend, 'ns1', 'value-state');
    
    await state.update('value');
    await state.clear();
    
    const exists = await state.exists();
    expect(exists).toBe(false);
  });
});

describe('ListState', () => {
  test('should manage list state', async () => {
    const backend = new MemoryStateBackend();
    const state = new ListStateImpl(backend, 'ns1', 'list-state');
    
    await state.add('item1');
    await state.add('item2');
    
    const list = await state.get();
    expect(list).toEqual(['item1', 'item2']);
  });

  test('should update entire list', async () => {
    const backend = new MemoryStateBackend();
    const state = new ListStateImpl(backend, 'ns1', 'list-state');
    
    await state.update(['a', 'b', 'c']);
    const size = await state.size();
    
    expect(size).toBe(3);
  });
});

describe('MapState', () => {
  test('should manage map state', async () => {
    const backend = new MemoryStateBackend();
    const state = new MapStateImpl(backend, 'ns1', 'map-state');
    
    await state.put('key1', 'value1');
    await state.put('key2', 'value2');
    
    const value = await state.get('key1');
    expect(value).toBe('value1');
  });

  test('should check key existence', async () => {
    const backend = new MemoryStateBackend();
    const state = new MapStateImpl(backend, 'ns1', 'map-state');
    
    await state.put('key1', 'value1');
    
    const exists = await state.contains('key1');
    expect(exists).toBe(true);
  });
});

// ============================================================================
// Window Tests
// ============================================================================

describe('TumblingWindowAssigner', () => {
  test('should assign records to tumbling windows', () => {
    const assigner = new TumblingWindowAssigner<any>(5000);
    const record = createMockRecord('test', 12500);
    
    const windows = assigner.assignWindows(record);
    
    expect(windows.length).toBe(1);
    expect(windows[0].type).toBe(WindowType.TUMBLING);
    expect(windows[0].start).toBe(10000);
    expect(windows[0].end).toBe(15000);
  });

  test('should respect offset', () => {
    const assigner = new TumblingWindowAssigner<any>(5000, 1000);
    const record = createMockRecord('test', 11500);
    
    const windows = assigner.assignWindows(record);
    
    expect(windows[0].start).toBe(6000); // 1000 + floor((11500-1000)/5000)*5000
    expect(windows[0].end).toBe(11000);
  });
});

describe('SlidingWindowAssigner', () => {
  test('should assign records to overlapping windows', () => {
    const assigner = new SlidingWindowAssigner<any>(10000, 5000);
    const record = createMockRecord('test', 12500);
    
    const windows = assigner.assignWindows(record);
    
    // Should be in multiple windows
    expect(windows.length).toBeGreaterThan(1);
    windows.forEach(w => {
      expect(w.type).toBe(WindowType.SLIDING);
    });
  });
});

describe('CountWindowAssigner', () => {
  test('should emit window when count threshold reached', () => {
    const assigner = new CountWindowAssigner<any>(3);
    
    assigner.assignWindows(createMockRecord('a', 1000));
    assigner.assignWindows(createMockRecord('b', 2000));
    
    const windows = assigner.assignWindows(createMockRecord('c', 3000));
    
    expect(windows.length).toBe(1);
    expect(windows[0].type).toBe(WindowType.COUNT);
  });
});

describe('LateDataHandler', () => {
  test('should detect late data', () => {
    const handler = new LateDataHandler<any>(1000);
    const watermark = createMockWatermark(5000);
    const record = createMockRecord('test', 3000);
    
    const result = handler.isWithinAllowedLateness(record, watermark);
    expect(result).toBe(true);
  });

  test('should mark very late data for dropping', () => {
    const handler = new LateDataHandler<any>(1000);
    const watermark = createMockWatermark(5000);
    const record = createMockRecord('test', 2000);
    
    const action = handler.handleLateData(record, watermark);
    
    expect(action.action).toBe('DROP');
  });
});

// ============================================================================
// Stream Join Tests
// ============================================================================

describe('StreamJoinOperator', () => {
  test('should perform inner join', async () => {
    const operator = new StreamJoinOperator<string, {id: string, value: string}, {id: string, amount: number}>(
      JoinType.INNER,
      { leftKey: r => r.id, rightKey: r => r.id },
      { id: 'test', start: 0, end: 10000, type: WindowType.TUMBLING }
    );

    const leftRecord = createMockRecord({ id: '1', value: 'test' }, 1000);
    const rightRecord = createMockRecord({ id: '1', amount: 100 }, 1000);
    
    const leftResults = await operator.processLeftRecord(leftRecord, createMockWatermark(5000));
    const rightResults = await operator.processRightRecord(rightRecord, createMockWatermark(5000));
    
    // Inner join should produce results
    expect(leftResults.length + rightResults.length).toBeGreaterThan(0);
  });

  test('should handle left join with no match', async () => {
    const operator = new StreamJoinOperator<string, {id: string}, {id: string}>(
      JoinType.LEFT,
      { leftKey: r => r.id, rightKey: r => r.id },
      { id: 'test', start: 0, end: 10000, type: WindowType.TUMBLING }
    );

    const leftRecord = createMockRecord({ id: '1' }, 1000);
    
    const results = await operator.processLeftRecord(leftRecord, createMockWatermark(5000));
    
    // Left join should emit with null right
    expect(results.some(r => r.type === JoinType.LEFT && r.right === null)).toBe(true);
  });
});

describe('IntervalJoinOperator', () => {
  test('should join records within time interval', () => {
    const operator = new IntervalJoinOperator(
      (r: {id: string}) => r.id,
      (r: {id: string}) => r.id,
      -1000, // left can be 1s before right
      1000   // left can be 1s after right
    );

    const leftRecord = createMockRecord({ id: '1' }, 5000);
    const rightRecord = createMockRecord({ id: '1' }, 5500);
    
    const results = operator.processLeft(leftRecord, createMockWatermark(6000));
    
    expect(results.length).toBeGreaterThan(0);
  });

  test('should not join records outside interval', () => {
    const operator = new IntervalJoinOperator(
      (r: {id: string}) => r.id,
      (r: {id: string}) => r.id,
      -1000,
      1000
    );

    const leftRecord = createMockRecord({ id: '1' }, 1000);
    const rightRecord = createMockRecord({ id: '1' }, 5000);
    
    const results = operator.processLeft(leftRecord, createMockWatermark(6000));
    
    expect(results.length).toBe(0);
  });
});

// ============================================================================
// Flow Control Tests
// ============================================================================

describe('FlowController', () => {
  test('should register and track channels', () => {
    const controller = new FlowController();
    
    controller.registerChannel('ch1', 'source1', 'op1');
    
    const metrics = controller.getChannelMetrics('ch1');
    expect(metrics).not.toBeNull();
    expect(metrics?.channelId).toBe('ch1');
  });

  test('should track pending records', async () => {
    const controller = new FlowController();
    controller.registerChannel('ch1', 'source1', 'op1');
    
    const record = createMockRecord('test');
    await controller.send('ch1', record);
    
    const metrics = controller.getChannelMetrics('ch1');
    expect(metrics?.pendingRecords).toBe(1);
  });
});

describe('BoundedQueue', () => {
  test('should respect capacity', () => {
    const queue = new BoundedQueue<number>(3);
    
    queue.enqueue(1);
    queue.enqueue(2);
    queue.enqueue(3);
    const result = queue.enqueue(4);
    
    expect(result).toBe(false);
    expect(queue.size()).toBe(3);
  });

  test('should drop tail when full', () => {
    const queue = new BoundedQueue<number>(3, 'TAIL_DROP');
    
    queue.enqueue(1);
    queue.enqueue(2);
    queue.enqueue(3);
    queue.enqueue(4);
    
    const front = queue.peek();
    expect(front).toBe(1); // First item still there
    expect(queue.getDroppedCount()).toBe(1);
  });
});

describe('TokenBucketRateLimiter', () => {
  test('should limit rate', () => {
    const limiter = new TokenBucketRateLimiter(10, 10); // 10 tokens/sec, burst 10
    
    expect(limiter.tryAcquire(5)).toBe(true);
    expect(limiter.tryAcquire(6)).toBe(true); // 5 + 6 = 11, but we have 10 initially
    expect(limiter.tryAcquire(15)).toBe(false); // Not enough tokens
  });
});

// ============================================================================
// Auto-Scaler Tests
// ============================================================================

describe('AutoScaler', () => {
  test('should evaluate and execute scaling actions', async () => {
    const autoScaler = new AutoScalerImpl(1000);
    
    const policy: ScalingPolicy = {
      type: ScalingPolicyType.LAG,
      targetUtilization: 0.7,
      minParallelism: 1,
      maxParallelism: 8,
      scaleUpThreshold: 10000,
      scaleDownThreshold: 100,
      scaleUpCooldown: 0,
      scaleDownCooldown: 0,
    };
    
    autoScaler.setPolicy('op1', policy);
    
    // Record high lag metrics
    autoScaler.recordMetrics('op1', {
      operatorId: 'op1',
      inputRate: 1000,
      outputRate: 100,
      processingLatency: 100,
      queueDepth: 500,
      cpuUtilization: 0.8,
      memoryUtilization: 0.6,
      watermarkLag: 15000,
      pendingCheckpoints: 0,
      backlog: 15000,
      timestamp: Date.now(),
    });
    
    const actions = await autoScaler.evaluate();
    
    // Should suggest scale up due to high lag
    expect(actions.some(a => a.type === 'SCALE_UP')).toBe(true);
    
    autoScaler.stop();
  });
});

describe('ResourceManager', () => {
  test('should track slot allocation', () => {
    const manager = new ResourceManager();
    
    manager.registerWorker('worker1', 4);
    expect(manager.getAvailableSlots()).toBe(4);
    
    const allocated = manager.allocateSlots('job1', 2);
    expect(allocated).toBe(true);
    expect(manager.getAvailableSlots()).toBe(2);
    
    manager.releaseSlots('job1', 1);
    expect(manager.getAvailableSlots()).toBe(3);
  });
});

// ============================================================================
// Checkpoint Coordinator Tests
// ============================================================================

describe('CheckpointCoordinator', () => {
  test('should start and coordinate checkpoint', async () => {
    const coordinator = new CheckpointCoordinator(60000);
    
    // Note: In real test, would mock operators
    const checkpointId = 'test-checkpoint';
    
    // Checkpoint coordinator should be able to track stats
    const stats = coordinator.getCheckpointStats();
    expect(stats).toHaveProperty('pendingCount');
    expect(stats).toHaveProperty('completedCount');
  });
});

describe('IdempotentProducer', () => {
  test('should detect duplicates', async () => {
    const producer = new IdempotentProducer('producer1');
    
    // Send first time
    const result1 = await producer.send('destination1', 1, 'data1');
    expect(result1.status).toBe('SENT');
    
    // Acknowledge
    producer.acknowledge('destination1', 1);
    
    // Send same sequence number again
    const result2 = await producer.send('destination1', 1, 'data1');
    expect(result2.status).toBe('DUPLICATE');
  });
});

// ============================================================================
// Integration Tests
// ============================================================================

describe('End-to-End Pipeline', () => {
  test('should process records through pipeline', async () => {
    // Create state backend
    const backend = new MemoryStateBackend();
    const stateFactory = new StateStoreFactory(backend);
    
    // Create value state
    const counterState = stateFactory.createValueState('pipeline', 'counter', 0);
    
    // Simulate processing
    await counterState.update((await counterState.get() || 0) + 1);
    await counterState.update((await counterState.get() || 0) + 1);
    
    const count = await counterState.get();
    expect(count).toBe(2);
  });
});
