# Advanced Topics

Advanced patterns and techniques for working with Strop.

## Table of Contents

- [Custom Stream Sources](#custom-stream-sources)
- [Stream Composition Patterns](#stream-composition-patterns)
- [Memory Management](#memory-management)
- [Performance Optimization](#performance-optimization)
- [Type System Deep Dive](#type-system-deep-dive)
- [Integration Patterns](#integration-patterns)

## Custom Stream Sources

### Creating Custom Generators

You can create custom stream sources using the `GeneratorFn` type:

```typescript
import { Stream, StreamValue } from 'strop';

// Infinite counter
const counter = new Stream<number>((push, next) => {
  let count = 0;
  const interval = setInterval(() => {
    push({ type: 'value', value: count++ });
  }, 100);

  // Cleanup function
  return () => clearInterval(interval);
});

// Use with take to limit
const first10 = await counter.take(10).toArray();
```

### Event-Based Streams

Convert event emitters to streams:

```typescript
import { EventEmitter } from 'events';

function fromEvents<T>(
  emitter: EventEmitter,
  eventName: string
): Stream<T> {
  return new Stream<T>((push, next) => {
    const handler = (data: T) => {
      push({ type: 'value', value: data });
    };

    const errorHandler = (error: Error) => {
      push({ type: 'error', error });
    };

    const endHandler = () => {
      push({ type: 'nil' });
    };

    emitter.on(eventName, handler);
    emitter.on('error', errorHandler);
    emitter.on('end', endHandler);

    // Cleanup
    return () => {
      emitter.off(eventName, handler);
      emitter.off('error', errorHandler);
      emitter.off('end', endHandler);
    };
  });
}

// Usage
const events = fromEvents<string>(myEmitter, 'data');
```

### Polling Stream

Create a stream that polls a resource:

```typescript
function createPollingStream<T>(
  pollFn: () => Promise<T>,
  intervalMs: number
): Stream<T> {
  return new Stream<T>((push, next) => {
    let stopped = false;

    const poll = async () => {
      while (!stopped) {
        try {
          const result = await pollFn();
          push({ type: 'value', value: result });
        } catch (error) {
          push({ type: 'error', error: error as Error });
        }
        await new Promise(resolve => setTimeout(resolve, intervalMs));
      }
    };

    poll();

    return () => {
      stopped = true;
    };
  });
}

// Usage
const temperature = createPollingStream(
  () => fetch('/api/temperature').then(r => r.json()),
  5000 // Poll every 5 seconds
);
```

## Stream Composition Patterns

### Reusable Transforms

Create reusable stream transformations:

```typescript
// Define reusable transforms
const transforms = {
  doubleNumbers: <E>(s: Stream<number, E>) => s.map(x => x * 2),

  filterPositive: <E>(s: Stream<number, E>) => s.filter(x => x > 0),

  batchBy100: <T, E>(s: Stream<T, E>) => s.batch(100),

  logValues: <T, E>(s: Stream<T, E>) =>
    s.map(x => {
      console.log('Value:', x);
      return x;
    })
};

// Compose them
const processed = new Stream([1, -2, 3, -4, 5])
  .through(transforms.filterPositive)
  .through(transforms.doubleNumbers)
  .through(transforms.logValues);
```

### Higher-Order Stream Functions

Functions that return stream transformers:

```typescript
// Parameterized transform
function filterByThreshold<T>(
  threshold: number,
  getValue: (item: T) => number
) {
  return (stream: Stream<T>) =>
    stream.filter(item => getValue(item) > threshold);
}

// Conditional transform
function transformIf<T, R>(
  condition: (value: T) => boolean,
  transform: (value: T) => R,
  otherwise: (value: T) => R
) {
  return (stream: Stream<T>) =>
    stream.map(value =>
      condition(value) ? transform(value) : otherwise(value)
    );
}

// Usage
interface Product {
  name: string;
  price: number;
}

const expensiveProducts = new Stream(products)
  .through(filterByThreshold(100, p => p.price))
  .through(
    transformIf(
      p => p.price > 1000,
      p => ({ ...p, shipping: 'free' }),
      p => ({ ...p, shipping: 'standard' })
    )
  );
```

### Stream Multiplexing

Split a stream into multiple based on criteria:

```typescript
function multiplex<T, K extends string>(
  stream: Stream<T>,
  classifier: (value: T) => K
): Map<K, Stream<T>> {
  const channels = new Map<K, T[]>();

  // Collect all values by channel
  stream.each(value => {
    const key = classifier(value);
    if (!channels.has(key)) {
      channels.set(key, []);
    }
    channels.get(key)!.push(value);
  });

  // Convert to streams
  const result = new Map<K, Stream<T>>();
  channels.forEach((values, key) => {
    result.set(key, new Stream(values));
  });

  return result;
}

// Usage
interface LogEntry {
  level: 'info' | 'warn' | 'error';
  message: string;
}

const logs = new Stream<LogEntry>([...]);
const byLevel = multiplex(logs, log => log.level);

const errors = byLevel.get('error');
const warnings = byLevel.get('warn');
```

## Memory Management

### Backpressure Handling

Control memory usage with backpressure:

```typescript
class BackpressureStream<T> {
  private buffer: T[] = [];
  private maxBufferSize = 1000;

  async process(
    source: Stream<T>,
    processor: (value: T) => Promise<void>
  ) {
    await source.each(async value => {
      // Wait if buffer is full
      while (this.buffer.length >= this.maxBufferSize) {
        await new Promise(resolve => setTimeout(resolve, 10));
      }

      this.buffer.push(value);

      // Process asynchronously
      processor(value).then(() => {
        const index = this.buffer.indexOf(value);
        if (index > -1) {
          this.buffer.splice(index, 1);
        }
      });
    });
  }
}
```

### Streaming Large Datasets

Process large datasets without loading everything into memory:

```typescript
async function processLargeFile(filename: string) {
  const stream = createReadStream(filename);
  const rl = createInterface({ input: stream });

  let processed = 0;

  await new Stream<string>((push, next) => {
    rl.on('line', line => push({ type: 'value', value: line }));
    rl.on('close', () => push({ type: 'nil' }));
  })
    .batch(1000) // Process in chunks
    .each(async batch => {
      // Process batch
      await processBatch(batch);
      processed += batch.length;
      console.log(`Processed ${processed} lines`);
    });
}
```

### Resource Cleanup

Ensure proper cleanup of resources:

```typescript
class ManagedStream<T> {
  private cleanup?: () => void;

  constructor(
    private source: Stream<T>,
    cleanup: () => void
  ) {
    this.cleanup = cleanup;
  }

  async consume<R>(
    fn: (stream: Stream<T>) => Promise<R>
  ): Promise<R> {
    try {
      return await fn(this.source);
    } finally {
      this.cleanup?.();
    }
  }
}

// Usage
const managed = new ManagedStream(
  stream,
  () => {
    console.log('Cleaning up resources');
    // Close connections, files, etc.
  }
);

await managed.consume(async s => {
  return s.toArray();
});
// Cleanup happens automatically
```

## Performance Optimization

### Lazy Evaluation

Streams are lazy - they only compute when consumed:

```typescript
// This doesn't execute yet
const expensive = new Stream([1, 2, 3, 4, 5])
  .map(x => {
    console.log('Computing:', x);
    return expensiveOperation(x);
  })
  .filter(x => x > 100);

// Only when consumed do operations execute
const result = await expensive.take(2).toArray();
// Only computes until 2 values are found
```

### Batching for Performance

Batch operations to reduce overhead:

```typescript
async function batchInsert<T>(
  items: T[],
  insertFn: (batch: T[]) => Promise<void>
) {
  await new Stream(items)
    .batch(100) // Insert 100 at a time
    .each(async batch => {
      await insertFn(batch);
    });
}
```

### Parallel Processing

Use parallel processing for I/O-bound operations:

```typescript
async function parallelFetch(urls: string[], concurrency = 5) {
  const requests = new Stream(urls)
    .map(url => new Stream(fetch(url).then(r => r.json())));

  return requests.parallel(concurrency).toArray();
}
```

### Memoization

Cache expensive computations:

```typescript
function createMemoizedStream<T, R>(
  fn: (value: T) => R
) {
  const cache = new Map<T, R>();

  return (stream: Stream<T>) =>
    stream.map(value => {
      if (!cache.has(value)) {
        cache.set(value, fn(value));
      }
      return cache.get(value)!;
    });
}

const fibonacci = createMemoizedStream((n: number): number => {
  if (n <= 1) return n;
  return fibonacci(new Stream([n - 1])) + fibonacci(new Stream([n - 2]));
});
```

## Type System Deep Dive

### Generic Constraints

Use TypeScript generics effectively:

```typescript
// Constrain to objects with specific properties
function pluckMultiple<T extends Record<string, any>, K extends keyof T>(
  stream: Stream<T>,
  keys: K[]
): Stream<Pick<T, K>> {
  return stream.map(obj =>
    keys.reduce((acc, key) => {
      acc[key] = obj[key];
      return acc;
    }, {} as Pick<T, K>)
  );
}

// Usage with type safety
interface User {
  id: number;
  name: string;
  email: string;
  age: number;
}

const users = new Stream<User>([...]);
const nameAndEmail = pluckMultiple(users, ['name', 'email']);
// Type: Stream<{ name: string; email: string }>
```

### Conditional Types

Create flexible type-safe transformations:

```typescript
type Nullable<T> = T | null | undefined;

function compactType<T>(
  stream: Stream<Nullable<T>>
): Stream<NonNullable<T>> {
  return stream.filter((x): x is NonNullable<T> => x != null);
}

// Type is properly narrowed
const numbers: Stream<number | null> = new Stream([1, null, 2, null, 3]);
const clean: Stream<number> = compactType(numbers);
```

### Type Guards

Use type guards with streams:

```typescript
interface Dog {
  type: 'dog';
  bark(): void;
}

interface Cat {
  type: 'cat';
  meow(): void;
}

type Animal = Dog | Cat;

function isDog(animal: Animal): animal is Dog {
  return animal.type === 'dog';
}

const dogs = new Stream<Animal>(animals)
  .filter(isDog); // Type: Stream<Dog>

await dogs.each(dog => dog.bark()); // Type-safe!
```

## Integration Patterns

### Integration with RxJS

Convert between Strop streams and RxJS observables:

```typescript
import { Observable, from } from 'rxjs';

function streamToObservable<T>(stream: Stream<T>): Observable<T> {
  return new Observable(subscriber => {
    stream.each(value => {
      subscriber.next(value);
    }).then(
      () => subscriber.complete(),
      error => subscriber.error(error)
    );
  });
}

function observableToStream<T>(observable: Observable<T>): Stream<T> {
  return new Stream<T>((push, next) => {
    const subscription = observable.subscribe({
      next: value => push({ type: 'value', value }),
      error: error => {
        push({ type: 'error', error });
        push({ type: 'nil' });
      },
      complete: () => push({ type: 'nil' })
    });

    return () => subscription.unsubscribe();
  });
}
```

### Integration with Express

Use streams in Express routes:

```typescript
import express from 'express';
import { Stream } from 'strop';

const app = express();

app.get('/stream', async (req, res) => {
  const stream = new Stream([1, 2, 3, 4, 5])
    .map(x => `data: ${x}\n\n`);

  res.setHeader('Content-Type', 'text/event-stream');
  res.setHeader('Cache-Control', 'no-cache');

  await stream.each(data => {
    res.write(data);
  });

  res.end();
});
```

### Integration with Database ORMs

Stream database results:

```typescript
// With Prisma
async function streamUsers(prisma: PrismaClient) {
  const users = await prisma.user.findMany();

  return new Stream(users)
    .batch(100)
    .each(async batch => {
      await processBatch(batch);
    });
}

// With TypeORM
async function streamFromQuery<T>(
  queryBuilder: SelectQueryBuilder<T>
) {
  const results = await queryBuilder.getMany();
  return new Stream(results);
}
```

### Testing Streams

Test stream behavior:

```typescript
import { describe, it, expect } from 'vitest';

describe('Stream operations', () => {
  it('should transform values', async () => {
    const result = await new Stream([1, 2, 3])
      .map(x => x * 2)
      .toArray();

    expect(result.ok).toBe(true);
    if (result.ok) {
      expect(result.value).toEqual([2, 4, 6]);
    }
  });

  it('should handle errors', async () => {
    const result = await new Stream([1, 2, 3])
      .map(x => {
        if (x === 2) throw new Error('test');
        return x;
      })
      .toArray();

    expect(result.ok).toBe(false);
  });
});
```

## Best Practices

1. **Use lazy evaluation**: Don't consume streams until necessary
2. **Handle errors explicitly**: Use Result types and `.errors()`
3. **Batch when possible**: Reduce overhead with `.batch()`
4. **Control concurrency**: Use `.parallel(n)` for I/O operations
5. **Clean up resources**: Implement cleanup functions in custom generators
6. **Type your streams**: Leverage TypeScript's type system
7. **Test edge cases**: Test empty streams, errors, and edge conditions
8. **Profile performance**: Measure before optimizing
9. **Document complex pipelines**: Comment non-obvious transformations
10. **Compose transforms**: Create reusable transformation functions
