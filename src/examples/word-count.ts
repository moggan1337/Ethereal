/**
 * Ethereal - Distributed Stream Processing with Exactly-Once Semantics
 * Word Count Example - Demonstrates basic streaming operations
 */

import {
  createStreamExecutionEnvironment,
  TumblingWindowAssigner,
  StreamRecord,
  RecordId,
} from '../index';

// Define a simple word with timestamp
interface Word {
  text: string;
  timestamp: number;
}

/**
 * Word Count Job
 * 
 * This example demonstrates:
 * - Creating a streaming environment
 * - Defining sources and sinks
 * - Using windowed aggregations
 * - Event time processing with watermarks
 */
async function wordCountExample() {
  console.log('Starting Word Count Example...');

  // Create execution environment
  const env = createStreamExecutionEnvironment();
  
  // Enable checkpointing for exactly-once semantics
  env.enableCheckpointing(10000); // Checkpoint every 10 seconds

  // Create a data source (simulated)
  const words = [
    'hello', 'world', 'hello', 'flink', 'kafka', 
    'streaming', 'exactly-once', 'distributed', 'fault-tolerant'
  ];

  // Create source that emits words
  const wordSource = {
    run(ctx: any) {
      let index = 0;
      const interval = setInterval(() => {
        if (index < words.length) {
          const word: Word = {
            text: words[index],
            timestamp: Date.now(),
          };
          ctx.collectWithTimestamp(word, word.timestamp);
          index++;
        } else {
          clearInterval(interval);
          ctx.markAsTemporarilyIdle();
        }
      }, 100);
    },
    cancel() {
      // Cancellation logic
    },
  };

  // Create sink for word counts
  const countSink = {
    async invoke(record: { word: string; count: number }, context: any) {
      console.log(`Word: "${record.word}" - Count: ${record.count}`);
    },
    async commit(transaction: any) {
      console.log('Transaction committed');
    },
    async abort(transaction: any) {
      console.log('Transaction aborted');
    },
  };

  // Build the streaming pipeline
  env
    .addSource(wordSource)
    .map((word: Word) => ({ text: word.text, timestamp: word.timestamp }))
    .filter((word: Word) => word.text.length > 0)
    .keyBy((word: Word) => word.text)
    .window(new TumblingWindowAssigner<Word>(5000)) // 5-second tumbling windows
    .aggregate(
      {
        createAccumulator: () => ({ word: '', count: 0 }),
        add: (word: Word, acc: { word: string; count: number }) => {
          acc.word = word.text;
          acc.count++;
          return acc;
        },
        getResult: (acc: { word: string; count: number }) => acc,
        merge: (a: { word: string; count: number }, b: { word: string; count: number }) => {
          a.count += b.count;
          return a;
        },
      }
    )
    .addSink(countSink);

  // Execute the job
  const result = await env.execute('Word Count Job');
  
  console.log(`Job finished with status: ${result.status}`);
  console.log(`Execution time: ${result.netRuntime}ms`);

  return result;
}

// Run the example
if (require.main === module) {
  wordCountExample()
    .then(result => {
      console.log('Word count completed:', result);
      process.exit(0);
    })
    .catch(error => {
      console.error('Word count failed:', error);
      process.exit(1);
    });
}

export { wordCountExample };
