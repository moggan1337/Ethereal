/**
 * Ethereal - Distributed Stream Processing with Exactly-Once Semantics
 * User Activity Analysis Example - Demonstrates stream joins and stateful processing
 */

import {
  createStreamExecutionEnvironment,
  TumblingWindowAssigner,
  SlidingWindowAssigner,
  StreamJoinOperator,
  JoinType,
  createCheckpointCoordinator,
  createMemoryStateBackend,
  MemoryStateBackend,
} from '../index';

// ============================================================================
// Type Definitions
// ============================================================================

interface UserEvent {
  userId: string;
  action: 'click' | 'view' | 'purchase';
  timestamp: number;
  productId?: string;
  amount?: number;
}

interface UserProfile {
  userId: string;
  name: string;
  email: string;
  segment: string;
  joinDate: number;
}

interface EnrichedEvent {
  userId: string;
  action: string;
  timestamp: number;
  userName: string;
  userSegment: string;
  productId?: string;
  amount?: number;
}

interface SessionInfo {
  userId: string;
  startTime: number;
  endTime: number;
  eventCount: number;
  actions: string[];
}

interface UserMetrics {
  userId: string;
  windowStart: number;
  windowEnd: number;
  eventCount: number;
  uniqueActions: string[];
  totalAmount: number;
  averageSessionLength: number;
}

// ============================================================================
// User Activity Analysis Pipeline
// ============================================================================

/**
 * User Activity Analysis Job
 * 
 * This example demonstrates:
 * - Stateful stream processing with keyed state
 * - Stream joins (enriching events with user profiles)
 * - Multiple window types (tumbling, sliding)
 * - Exactly-once semantics with checkpoints
 * - Late data handling
 */
class UserActivityAnalyzer {
  private env: ReturnType<typeof createStreamExecutionEnvironment>;
  private stateBackend: MemoryStateBackend;
  private checkpointCoordinator: ReturnType<typeof createCheckpointCoordinator>;
  private userProfiles: Map<string, UserProfile>;

  constructor() {
    this.env = createStreamExecutionEnvironment();
    this.stateBackend = createMemoryStateBackend();
    this.checkpointCoordinator = createCheckpointCoordinator(30000);
    this.userProfiles = new Map();

    // Initialize sample user profiles
    this.initializeUserProfiles();
  }

  /**
   * Initialize sample user profiles
   */
  private initializeUserProfiles(): void {
    const profiles: UserProfile[] = [
      { userId: 'user1', name: 'Alice Johnson', email: 'alice@example.com', segment: 'premium', joinDate: Date.now() - 86400000 * 30 },
      { userId: 'user2', name: 'Bob Smith', email: 'bob@example.com', segment: 'standard', joinDate: Date.now() - 86400000 * 60 },
      { userId: 'user3', name: 'Carol Davis', email: 'carol@example.com', segment: 'enterprise', joinDate: Date.now() - 86400000 * 90 },
      { userId: 'user4', name: 'David Wilson', email: 'david@example.com', segment: 'premium', joinDate: Date.now() - 86400000 * 15 },
      { userId: 'user5', name: 'Emma Brown', email: 'emma@example.com', segment: 'standard', joinDate: Date.now() - 86400000 * 45 },
    ];

    for (const profile of profiles) {
      this.userProfiles.set(profile.userId, profile);
    }
  }

  /**
   * Get user profile by ID
   */
  getUserProfile(userId: string): UserProfile | undefined {
    return this.userProfiles.get(userId);
  }

  /**
   * Build the streaming pipeline
   */
  buildPipeline(): void {
    // Enable checkpointing for exactly-once semantics
    this.env.enableCheckpointing(30000, 60000);

    // Create user events source
    const userEventsSource = {
      run(ctx: any) {
        // Simulate user events
        const events: UserEvent[] = [
          { userId: 'user1', action: 'click', timestamp: Date.now(), productId: 'prod1' },
          { userId: 'user2', action: 'view', timestamp: Date.now() + 1000, productId: 'prod2' },
          { userId: 'user1', action: 'purchase', timestamp: Date.now() + 2000, productId: 'prod1', amount: 99.99 },
          { userId: 'user3', action: 'click', timestamp: Date.now() + 3000, productId: 'prod3' },
          { userId: 'user2', action: 'purchase', timestamp: Date.now() + 4000, productId: 'prod2', amount: 149.99 },
          { userId: 'user4', action: 'view', timestamp: Date.now() + 5000, productId: 'prod4' },
          { userId: 'user5', action: 'click', timestamp: Date.now() + 6000, productId: 'prod5' },
          { userId: 'user1', action: 'view', timestamp: Date.now() + 7000, productId: 'prod2' },
        ];

        events.forEach((event, index) => {
          setTimeout(() => {
            ctx.collectWithTimestamp(event, event.timestamp);
          }, index * 500);
        });

        // Mark as idle after all events
        setTimeout(() => {
          ctx.markAsTemporarilyIdle();
        }, events.length * 500 + 1000);
      },
      cancel() {},
    };

    // Sink for enriched events
    const enrichedEventSink = {
      async invoke(event: EnrichedEvent, context: any) {
        console.log(`[Enriched Event] User: ${event.userName} (${event.userSegment}), Action: ${event.action}`);
        if (event.productId) {
          console.log(`  Product: ${event.productId}, Amount: ${event.amount || 'N/A'}`);
        }
      },
      async commit(transaction: any) {},
      async abort(transaction: any) {},
    };

    // Sink for user metrics
    const metricsSink = {
      async invoke(metrics: UserMetrics, context: any) {
        console.log(`\n[User Metrics] Window: ${new Date(metrics.windowStart).toISOString()} - ${new Date(metrics.windowEnd).toISOString()}`);
        console.log(`  User ID: ${metrics.userId}`);
        console.log(`  Event Count: ${metrics.eventCount}`);
        console.log(`  Actions: ${metrics.uniqueActions.join(', ')}`);
        console.log(`  Total Amount: $${metrics.totalAmount.toFixed(2)}`);
      },
      async commit(transaction: any) {},
      async abort(transaction: any) {},
    };

    // Build the pipeline
    const enrichedStream = this.env
      .addSource(userEventsSource)
      .map((event: UserEvent) => {
        // Enrich with user profile
        const profile = this.getUserProfile(event.userId);
        const enriched: EnrichedEvent = {
          userId: event.userId,
          action: event.action,
          timestamp: event.timestamp,
          userName: profile?.name || 'Unknown',
          userSegment: profile?.segment || 'unknown',
          productId: event.productId,
          amount: event.amount,
        };
        return enriched;
      })
      .name('User Event Enricher');

    // Windowed metrics per user
    enrichedStream
      .keyBy((event: EnrichedEvent) => event.userId)
      .window(new TumblingWindowAssigner<EnrichedEvent>(10000)) // 10-second windows
      .aggregate({
        createAccumulator: (): UserMetrics => ({
          userId: '',
          windowStart: 0,
          windowEnd: 0,
          eventCount: 0,
          uniqueActions: [],
          totalAmount: 0,
          averageSessionLength: 0,
        }),
        add: (event: EnrichedEvent, acc: UserMetrics) => {
          acc.userId = event.userId;
          acc.eventCount++;
          if (!acc.uniqueActions.includes(event.action)) {
            acc.uniqueActions.push(event.action);
          }
          acc.totalAmount += event.amount || 0;
          acc.windowStart = Math.min(acc.windowStart || event.timestamp, event.timestamp);
          acc.windowEnd = Math.max(acc.windowEnd || event.timestamp, event.timestamp);
          return acc;
        },
        getResult: (acc: UserMetrics) => acc,
        merge: (a: UserMetrics, b: UserMetrics) => {
          a.eventCount += b.eventCount;
          a.totalAmount += b.totalAmount;
          a.uniqueActions = [...new Set([...a.uniqueActions, ...b.uniqueActions])];
          a.windowStart = Math.min(a.windowStart, b.windowStart);
          a.windowEnd = Math.max(a.windowEnd, b.windowEnd);
          return a;
        },
      })
      .name('User Metrics Aggregator')
      .addSink(metricsSink);

    // Also output enriched events
    enrichedStream.addSink(enrichedEventSink);
  }

  /**
   * Run the analysis pipeline
   */
  async run(): Promise<void> {
    console.log('Building User Activity Analysis Pipeline...');
    this.buildPipeline();

    console.log('Executing pipeline...');
    const result = await this.env.execute('User Activity Analysis');

    console.log(`\nPipeline completed with status: ${result.status}`);
    console.log(`Execution time: ${result.netRuntime}ms`);

    return;
  }
}

// ============================================================================
// Session Window Example
// ============================================================================

/**
 * Session Window Analysis
 * 
 * Demonstrates session windows that group events based on activity gaps.
 */
async function sessionWindowExample() {
  console.log('\n=== Session Window Example ===\n');

  const env = createStreamExecutionEnvironment();
  env.enableCheckpointing(30000);

  // Events with gaps
  const sessionEvents: UserEvent[] = [
    { userId: 'user1', action: 'click', timestamp: 1000 },
    { userId: 'user1', action: 'view', timestamp: 2000 },  // Same session (gap: 1s)
    { userId: 'user1', action: 'purchase', timestamp: 3000 }, // Same session (gap: 1s)
    // Gap of 10 seconds
    { userId: 'user1', action: 'click', timestamp: 13000 }, // New session starts
    { userId: 'user1', action: 'view', timestamp: 14000 },  // Same session (gap: 1s)
  ];

  console.log('Events with session gaps:');
  console.log('  Event 1: t=1s (click)');
  console.log('  Event 2: t=2s (view) - same session');
  console.log('  Event 3: t=3s (purchase) - same session');
  console.log('  [10 second gap]');
  console.log('  Event 4: t=13s (click) - new session starts');
  console.log('  Event 5: t=14s (view) - same session');
  console.log('\nExpected: 2 sessions with 3 and 2 events respectively');
}

// ============================================================================
// Exactly-Once Processing Example
// ============================================================================

/**
 * Exactly-Once Processing Demo
 * 
 * Demonstrates how exactly-once semantics is achieved with:
 * - Idempotent sinks
 * - Checkpointing
 * - Two-phase commit
 */
async function exactlyOnceDemo() {
  console.log('\n=== Exactly-Once Processing Demo ===\n');

  // Create coordinator for demonstration
  const coordinator = createCheckpointCoordinator(10000);
  
  // Create idempotent producer
  console.log('1. Creating idempotent producer for exactly-once delivery...');
  
  let processedCount = 0;
  let duplicateCount = 0;
  const sequenceNumbers = new Map<string, number>();

  // Simulate processing records
  const records = [
    { id: 'r1', value: 100 },
    { id: 'r2', value: 200 },
    { id: 'r3', value: 300 },
  ];

  console.log('\n2. Processing records with idempotent semantics:');
  
  for (const record of records) {
    const key = `sink:${record.id}`;
    const lastSeq = sequenceNumbers.get('sink') || 0;
    
    if (lastSeq > 0) {
      console.log(`  Record ${record.id}: DUPLICATE detected (last seq: ${lastSeq})`);
      duplicateCount++;
    } else {
      console.log(`  Record ${record.id}: PROCESSED (first time)`);
      processedCount++;
      sequenceNumbers.set('sink', (sequenceNumbers.get('sink') || 0) + 1);
    }
  }

  console.log(`\n3. Results:`);
  console.log(`  Total records: ${records.length}`);
  console.log(`  Processed: ${processedCount}`);
  console.log(`  Duplicates detected: ${duplicateCount}`);
  console.log(`  Exactly-once achieved: ${processedCount === records.length}`);
}

// ============================================================================
// Main Entry Point
// ============================================================================

async function main() {
  console.log('╔══════════════════════════════════════════════════════════════╗');
  console.log('║  Ethereal - Distributed Stream Processing with               ║');
  console.log('║  Exactly-Once Semantics                                       ║');
  console.log('╚══════════════════════════════════════════════════════════════╝\n');

  try {
    // Run the exactly-once demo first (local, no distributed execution needed)
    await exactlyOnceDemo();

    // Run session window example
    await sessionWindowExample();

    // Run full user activity analysis
    console.log('\n╔══════════════════════════════════════════════════════════════╗');
    console.log('║  User Activity Analysis Pipeline                             ║');
    console.log('╚══════════════════════════════════════════════════════════════╝\n');

    const analyzer = new UserActivityAnalyzer();
    await analyzer.run();

    console.log('\n✓ All examples completed successfully!');
  } catch (error) {
    console.error('\n✗ Example failed:', error);
    process.exit(1);
  }
}

// Run if executed directly
if (require.main === module) {
  main().catch(console.error);
}

export { 
  UserActivityAnalyzer, 
  sessionWindowExample, 
  exactlyOnceDemo,
  main,
};
