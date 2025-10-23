/**
 * Run all performance benchmarks
 */

import { runBenchmarks } from './basic-operations';
import { runMemoryBenchmarks } from './memory-usage';

async function runAll() {
  console.log('\n🚀 Strop Performance Suite\n');
  console.log('Running all performance benchmarks...\n');

  try {
    // Run basic operations benchmarks
    await runBenchmarks();

    console.log('\n\n');

    // Run memory benchmarks
    await runMemoryBenchmarks();

    console.log('\n\n✅ All benchmarks completed!\n');
  } catch (error) {
    console.error('❌ Error running benchmarks:', error);
    process.exit(1);
  }
}

runAll();
