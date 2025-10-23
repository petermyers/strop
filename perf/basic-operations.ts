/**
 * Performance comparison: Basic stream operations
 * Compares Strop vs Highland.js for common operations
 */

import { Stream } from '../src/core/stream';
import highland from 'highland';

interface BenchmarkResult {
  name: string;
  stropTime: number;
  highlandTime: number;
  speedup: number;
}

async function benchmark(
  name: string,
  stropFn: () => Promise<any>,
  highlandFn: () => Promise<any>,
  iterations: number = 3
): Promise<BenchmarkResult> {
  // Warmup
  await stropFn();
  await highlandFn();

  // Benchmark Strop
  const stropTimes: number[] = [];
  for (let i = 0; i < iterations; i++) {
    const start = performance.now();
    await stropFn();
    stropTimes.push(performance.now() - start);
  }

  // Benchmark Highland
  const highlandTimes: number[] = [];
  for (let i = 0; i < iterations; i++) {
    const start = performance.now();
    await highlandFn();
    highlandTimes.push(performance.now() - start);
  }

  const stropAvg = stropTimes.reduce((a, b) => a + b, 0) / iterations;
  const highlandAvg = highlandTimes.reduce((a, b) => a + b, 0) / iterations;
  const speedup = highlandAvg / stropAvg;

  return {
    name,
    stropTime: stropAvg,
    highlandTime: highlandAvg,
    speedup
  };
}

async function runBenchmarks() {
  console.log('🏃 Running Performance Benchmarks\n');
  console.log('Comparing Strop vs Highland.js\n');
  console.log('=' .repeat(70));

  const results: BenchmarkResult[] = [];

  // Benchmark 1: Map operation
  results.push(await benchmark(
    'Map (10k items)',
    async () => {
      const data = Array.from({ length: 10000 }, (_, i) => i);
      const result = await Stream.fromArray(data)
        .map(x => x * 2)
        .toArray();
      return result;
    },
    async () => {
      const data = Array.from({ length: 10000 }, (_, i) => i);
      return new Promise((resolve) => {
        highland(data)
          .map(x => x * 2)
          .toArray((arr) => resolve(arr));
      });
    }
  ));

  // Benchmark 2: Filter operation
  results.push(await benchmark(
    'Filter (10k items)',
    async () => {
      const data = Array.from({ length: 10000 }, (_, i) => i);
      const result = await Stream.fromArray(data)
        .filter(x => x % 2 === 0)
        .toArray();
      return result;
    },
    async () => {
      const data = Array.from({ length: 10000 }, (_, i) => i);
      return new Promise((resolve) => {
        highland(data)
          .filter(x => x % 2 === 0)
          .toArray((arr) => resolve(arr));
      });
    }
  ));

  // Benchmark 3: Map + Filter chain
  results.push(await benchmark(
    'Map + Filter chain (10k items)',
    async () => {
      const data = Array.from({ length: 10000 }, (_, i) => i);
      const result = await Stream.fromArray(data)
        .map(x => x * 2)
        .filter(x => x % 3 === 0)
        .toArray();
      return result;
    },
    async () => {
      const data = Array.from({ length: 10000 }, (_, i) => i);
      return new Promise((resolve) => {
        highland(data)
          .map(x => x * 2)
          .filter(x => x % 3 === 0)
          .toArray((arr) => resolve(arr));
      });
    }
  ));

  // Benchmark 4: Batch operation
  results.push(await benchmark(
    'Batch (10k items, size 100)',
    async () => {
      const data = Array.from({ length: 10000 }, (_, i) => i);
      const result = await Stream.fromArray(data)
        .batch(100)
        .toArray();
      return result;
    },
    async () => {
      const data = Array.from({ length: 10000 }, (_, i) => i);
      return new Promise((resolve) => {
        highland(data)
          .batch(100)
          .toArray((arr) => resolve(arr));
      });
    }
  ));

  // Benchmark 5: Take operation
  results.push(await benchmark(
    'Take (10k items, take 100)',
    async () => {
      const data = Array.from({ length: 10000 }, (_, i) => i);
      const result = await Stream.fromArray(data)
        .take(100)
        .toArray();
      return result;
    },
    async () => {
      const data = Array.from({ length: 10000 }, (_, i) => i);
      return new Promise((resolve) => {
        highland(data)
          .take(100)
          .toArray((arr) => resolve(arr));
      });
    }
  ));

  // Benchmark 6: Reduce operation
  results.push(await benchmark(
    'Reduce (10k items)',
    async () => {
      const data = Array.from({ length: 10000 }, (_, i) => i);
      const result = await Stream.fromArray(data)
        .reduce(0, (acc, x) => acc + x);
      return result;
    },
    async () => {
      const data = Array.from({ length: 10000 }, (_, i) => i);
      return new Promise((resolve) => {
        highland(data)
          .reduce(0, (acc, x) => acc + x)
          .toArray((arr) => resolve(arr[0]));
      });
    }
  ));

  // Benchmark 7: FlatMap operation
  results.push(await benchmark(
    'FlatMap (1k items)',
    async () => {
      const data = Array.from({ length: 1000 }, (_, i) => i);
      const result = await Stream.fromArray(data)
        .flatMap(x => Stream.fromArray([x, x * 2]))
        .toArray();
      return result;
    },
    async () => {
      const data = Array.from({ length: 1000 }, (_, i) => i);
      return new Promise((resolve) => {
        highland(data)
          .flatMap(x => highland([x, x * 2]))
          .toArray((arr) => resolve(arr));
      });
    }
  ));

  // Benchmark 8: Complex chain
  results.push(await benchmark(
    'Complex chain (10k items)',
    async () => {
      const data = Array.from({ length: 10000 }, (_, i) => i);
      const result = await Stream.fromArray(data)
        .map(x => x * 2)
        .filter(x => x % 2 === 0)
        .map(x => x + 1)
        .filter(x => x > 100)
        .take(50)
        .toArray();
      return result;
    },
    async () => {
      const data = Array.from({ length: 10000 }, (_, i) => i);
      return new Promise((resolve) => {
        highland(data)
          .map(x => x * 2)
          .filter(x => x % 2 === 0)
          .map(x => x + 1)
          .filter(x => x > 100)
          .take(50)
          .toArray((arr) => resolve(arr));
      });
    }
  ));

  // Print results
  console.log('\n📊 Results:\n');
  console.log('Benchmark'.padEnd(35), 'Strop (ms)'.padEnd(15), 'Highland (ms)'.padEnd(15), 'Speedup');
  console.log('-'.repeat(70));

  for (const result of results) {
    const speedupStr = result.speedup >= 1
      ? `${result.speedup.toFixed(2)}x faster`
      : `${(1/result.speedup).toFixed(2)}x slower`;

    console.log(
      result.name.padEnd(35),
      result.stropTime.toFixed(2).padEnd(15),
      result.highlandTime.toFixed(2).padEnd(15),
      speedupStr
    );
  }

  // Calculate averages
  const avgSpeedup = results.reduce((sum, r) => sum + r.speedup, 0) / results.length;
  console.log('\n' + '='.repeat(70));
  console.log(`Average speedup: ${avgSpeedup.toFixed(2)}x`);

  const fasterCount = results.filter(r => r.speedup >= 1).length;
  console.log(`Strop faster in ${fasterCount}/${results.length} benchmarks`);
}

export { runBenchmarks };

// Run if called directly
const isMain = import.meta.url === `file://${process.argv[1]}`;
if (isMain) {
  runBenchmarks().catch(console.error);
}
