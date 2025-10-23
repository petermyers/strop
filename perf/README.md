# Performance Benchmarks

This directory contains performance comparison benchmarks between Strop and Highland.js.

## Running Benchmarks

### Basic Operations
Compares speed of common stream operations:

```bash
npx tsx perf/basic-operations.ts
```

### Memory Usage
Compares memory efficiency:

```bash
# For accurate memory measurements, run with --expose-gc
node --expose-gc --loader tsx perf/memory-usage.ts
```

### All Benchmarks
Run all performance tests:

```bash
npx tsx perf/run-all.ts
```

## Benchmark Categories

### Basic Operations (`basic-operations.ts`)
- Map operation
- Filter operation
- Map + Filter chain
- Batch operation
- Take operation
- Reduce operation
- FlatMap operation
- Complex operation chains

### Memory Usage (`memory-usage.ts`)
- Large array processing
- Many small batches
- FlatMap with nested streams
- Object processing

## Interpreting Results

### Speed (basic-operations)
- **Speedup > 1.0x**: Strop is faster
- **Speedup < 1.0x**: Highland is faster
- Values show relative performance (e.g., 2.0x = twice as fast)

### Memory (memory-usage)
- **Negative difference**: Strop uses less memory
- **Positive difference**: Strop uses more memory
- Values are in megabytes (MB)

## Notes

- Benchmarks run multiple iterations to reduce variance
- Memory benchmarks include warmup runs
- For accurate memory measurements, run Node.js with `--expose-gc` flag
- Results may vary based on hardware and Node.js version
- These are micro-benchmarks and may not reflect real-world usage patterns
