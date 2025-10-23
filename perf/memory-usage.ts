/**
 * Performance comparison: Memory usage
 * Compares memory efficiency of Strop vs Highland.js
 */

import { Stream } from '../src/core/stream';
import highland from 'highland';

interface MemoryResult {
  name: string;
  stropMemory: number;
  highlandMemory: number;
  difference: number;
}

function getMemoryUsage(): number {
  if (global.gc) {
    global.gc();
  }
  return process.memoryUsage().heapUsed / 1024 / 1024; // MB
}

async function benchmarkMemory(
  name: string,
  stropFn: () => Promise<any>,
  highlandFn: () => Promise<any>
): Promise<MemoryResult> {
  // Force garbage collection if available
  if (global.gc) {
    global.gc();
  }

  // Measure Strop
  const stropBefore = getMemoryUsage();
  await stropFn();
  const stropAfter = getMemoryUsage();
  const stropMemory = stropAfter - stropBefore;

  // Allow GC
  await new Promise(resolve => setTimeout(resolve, 100));
  if (global.gc) {
    global.gc();
  }

  // Measure Highland
  const highlandBefore = getMemoryUsage();
  await highlandFn();
  const highlandAfter = getMemoryUsage();
  const highlandMemory = highlandAfter - highlandBefore;

  return {
    name,
    stropMemory,
    highlandMemory,
    difference: highlandMemory - stropMemory
  };
}

async function runMemoryBenchmarks() {
  console.log('💾 Running Memory Usage Benchmarks\n');
  console.log('Comparing Strop vs Highland.js memory efficiency\n');

  if (!global.gc) {
    console.log('⚠️  Run with --expose-gc flag for accurate memory measurements\n');
  }

  console.log('='.repeat(70));

  const results: MemoryResult[] = [];

  // Benchmark 1: Large array processing
  results.push(await benchmarkMemory(
    'Large array (100k items)',
    async () => {
      const data = Array.from({ length: 100000 }, (_, i) => i);
      const result = await Stream.fromArray(data)
        .map(x => x * 2)
        .filter(x => x % 2 === 0)
        .toArray();
      return result;
    },
    async () => {
      const data = Array.from({ length: 100000 }, (_, i) => i);
      return new Promise((resolve) => {
        highland(data)
          .map(x => x * 2)
          .filter(x => x % 2 === 0)
          .toArray((arr) => resolve(arr));
      });
    }
  ));

  // Benchmark 2: Many small batches
  results.push(await benchmarkMemory(
    'Many batches (10k items, batch 10)',
    async () => {
      const data = Array.from({ length: 10000 }, (_, i) => i);
      const result = await Stream.fromArray(data)
        .batch(10)
        .toArray();
      return result;
    },
    async () => {
      const data = Array.from({ length: 10000 }, (_, i) => i);
      return new Promise((resolve) => {
        highland(data)
          .batch(10)
          .toArray((arr) => resolve(arr));
      });
    }
  ));

  // Benchmark 3: FlatMap with nested streams
  results.push(await benchmarkMemory(
    'FlatMap nested (1k items)',
    async () => {
      const data = Array.from({ length: 1000 }, (_, i) => i);
      const result = await Stream.fromArray(data)
        .flatMap(x => Stream.fromArray(Array.from({ length: 10 }, (_, i) => x + i)))
        .toArray();
      return result;
    },
    async () => {
      const data = Array.from({ length: 1000 }, (_, i) => i);
      return new Promise((resolve) => {
        highland(data)
          .flatMap(x => highland(Array.from({ length: 10 }, (_, i) => x + i)))
          .toArray((arr) => resolve(arr));
      });
    }
  ));

  // Benchmark 4: Object processing
  results.push(await benchmarkMemory(
    'Object processing (50k objects)',
    async () => {
      const data = Array.from({ length: 50000 }, (_, i) => ({
        id: i,
        name: `item-${i}`,
        value: i * 2
      }));
      const result = await Stream.fromArray(data)
        .filter(x => x.value % 2 === 0)
        .map(x => ({ ...x, processed: true }))
        .toArray();
      return result;
    },
    async () => {
      const data = Array.from({ length: 50000 }, (_, i) => ({
        id: i,
        name: `item-${i}`,
        value: i * 2
      }));
      return new Promise((resolve) => {
        highland(data)
          .filter(x => x.value % 2 === 0)
          .map(x => ({ ...x, processed: true }))
          .toArray((arr) => resolve(arr));
      });
    }
  ));

  // Print results
  console.log('\n📊 Results:\n');
  console.log('Benchmark'.padEnd(35), 'Strop (MB)'.padEnd(15), 'Highland (MB)'.padEnd(15), 'Difference');
  console.log('-'.repeat(70));

  for (const result of results) {
    const diffStr = result.difference > 0
      ? `+${result.difference.toFixed(2)} MB`
      : `${result.difference.toFixed(2)} MB`;

    console.log(
      result.name.padEnd(35),
      result.stropMemory.toFixed(2).padEnd(15),
      result.highlandMemory.toFixed(2).padEnd(15),
      diffStr
    );
  }

  // Calculate totals
  const totalStrop = results.reduce((sum, r) => sum + r.stropMemory, 0);
  const totalHighland = results.reduce((sum, r) => sum + r.highlandMemory, 0);
  const totalDiff = totalHighland - totalStrop;

  console.log('\n' + '='.repeat(70));
  console.log('Total'.padEnd(35), totalStrop.toFixed(2).padEnd(15), totalHighland.toFixed(2).padEnd(15));
  console.log(`\nStrop uses ${totalDiff > 0 ? totalDiff.toFixed(2) : Math.abs(totalDiff).toFixed(2)} MB ${totalDiff > 0 ? 'less' : 'more'} memory`);
}

export { runMemoryBenchmarks };

// Run if called directly
const isMain = import.meta.url === `file://${process.argv[1]}`;
if (isMain) {
  runMemoryBenchmarks().catch(console.error);
}
