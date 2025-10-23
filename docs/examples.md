# Examples

Real-world examples of using Strop in various scenarios.

## Table of Contents

- [Data Processing](#data-processing)
- [API Integration](#api-integration)
- [File Processing](#file-processing)
- [Data Transformation Pipelines](#data-transformation-pipelines)
- [Error Handling Patterns](#error-handling-patterns)
- [Concurrency Control](#concurrency-control)

## Data Processing

### Processing CSV Data

```typescript
import { Stream } from 'strop';

interface CSVRow {
  name: string;
  age: number;
  city: string;
}

async function processCSV(rows: string[]) {
  const result = await new Stream(rows)
    .drop(1) // Skip header
    .map(row => row.split(','))
    .map(([name, age, city]) => ({
      name,
      age: parseInt(age),
      city
    }))
    .filter(row => row.age >= 18)
    .batch(100) // Process in batches of 100
    .toArray();

  return result;
}
```

### Aggregating Data

```typescript
interface Sale {
  product: string;
  amount: number;
  date: string;
}

async function aggregateSales(sales: Sale[]) {
  const totalByProduct = await new Stream(sales)
    .reduce(
      new Map<string, number>(),
      (acc, sale) => {
        const current = acc.get(sale.product) || 0;
        acc.set(sale.product, current + sale.amount);
        return acc;
      }
    );

  return totalByProduct;
}
```

### Deduplication

```typescript
async function deduplicateIds(ids: number[]) {
  const seen = new Set<number>();

  const result = await new Stream(ids)
    .filter(id => {
      if (seen.has(id)) return false;
      seen.add(id);
      return true;
    })
    .toArray();

  return result;
}
```

## API Integration

### Fetching Paginated Data

```typescript
import { Stream } from 'strop';

interface User {
  id: number;
  name: string;
  email: string;
}

async function fetchAllUsers(apiUrl: string) {
  const pageSize = 100;
  let page = 1;
  let hasMore = true;

  const users = new Stream<User>((push, next) => {
    const fetchPage = async () => {
      if (!hasMore) {
        push({ type: 'nil' });
        return;
      }

      try {
        const response = await fetch(
          `${apiUrl}/users?page=${page}&size=${pageSize}`
        );
        const data = await response.json();

        if (data.users.length === 0) {
          hasMore = false;
          push({ type: 'nil' });
          return;
        }

        data.users.forEach((user: User) => {
          push({ type: 'value', value: user });
        });

        page++;
        setTimeout(fetchPage, 100); // Rate limiting
      } catch (error) {
        push({ type: 'error', error: error as Error });
      }
    };

    fetchPage();
  });

  return users.toArray();
}
```

### Parallel API Requests with Rate Limiting

```typescript
async function fetchUserDetails(userIds: number[]) {
  const CONCURRENCY = 5;

  const requests = new Stream(userIds)
    .map(id => new Stream(
      fetch(`/api/users/${id}`).then(r => r.json())
    ));

  const users = requests.parallel(CONCURRENCY);

  return users.toArray();
}
```

### Retry Logic

```typescript
async function fetchWithRetry<T>(
  url: string,
  maxRetries = 3
): Promise<T> {
  const attempts = new Stream(Array.from({ length: maxRetries }, (_, i) => i))
    .flatMap(attempt => {
      return new Stream<T>(
        fetch(url)
          .then(r => r.json())
          .catch(error => {
            if (attempt < maxRetries - 1) {
              console.log(`Retry ${attempt + 1}/${maxRetries}`);
              throw error;
            }
            throw error;
          })
      );
    })
    .errors((error, push) => {
      // Swallow intermediate errors, only fail on last
      if (error.message.includes('Failed to fetch')) {
        // Continue to next attempt
        return;
      }
      push({ type: 'error', error });
    });

  const result = await attempts.toPromise();
  if (!result.ok) throw result.error;
  return result.value!;
}
```

## File Processing

### Reading Files Line by Line

```typescript
import { Stream } from 'strop';
import { createReadStream } from 'fs';
import { createInterface } from 'readline';

async function processLogFile(filename: string) {
  const fileStream = createReadStream(filename);
  const rl = createInterface({
    input: fileStream,
    crlfDelay: Infinity
  });

  const lines = new Stream<string>((push, next) => {
    rl.on('line', (line) => {
      push({ type: 'value', value: line });
    });

    rl.on('close', () => {
      push({ type: 'nil' });
    });

    rl.on('error', (error) => {
      push({ type: 'error', error });
      push({ type: 'nil' });
    });
  });

  const errors = await lines
    .filter(line => line.includes('ERROR'))
    .map(line => {
      const match = line.match(/\[(.*?)\] ERROR: (.*)/);
      return match ? {
        timestamp: match[1],
        message: match[2]
      } : null;
    })
    .compact()
    .toArray();

  return errors;
}
```

### Processing Multiple Files

```typescript
import { Stream } from 'strop';
import { readFile } from 'fs/promises';

async function processMultipleFiles(filenames: string[]) {
  const results = await new Stream(filenames)
    .flatMap(filename =>
      new Stream(readFile(filename, 'utf8'))
    )
    .map(content => JSON.parse(content))
    .toArray();

  return results;
}
```

## Data Transformation Pipelines

### ETL Pipeline

```typescript
import { pipeline, stream } from 'strop';

interface RawData {
  timestamp: string;
  value: string;
}

interface ProcessedData {
  date: Date;
  value: number;
  valid: boolean;
}

const validateAndTransform = pipeline<RawData, ProcessedData>(
  // Extract
  s => s.filter(d => d.timestamp && d.value),

  // Transform
  s => s.map(d => ({
    date: new Date(d.timestamp),
    value: parseFloat(d.value),
    valid: true
  })),

  // Validate
  s => s.map(d => ({
    ...d,
    valid: !isNaN(d.value) && d.value >= 0
  })),

  // Filter invalid
  s => s.filter(d => d.valid)
);

async function processData(rawData: RawData[]) {
  return validateAndTransform(stream(rawData)).toArray();
}
```

### Data Enrichment

```typescript
interface Order {
  id: number;
  userId: number;
  amount: number;
}

interface EnrichedOrder extends Order {
  userName: string;
  userEmail: string;
}

async function enrichOrders(orders: Order[]) {
  const userCache = new Map<number, any>();

  const enriched = await new Stream(orders)
    .flatMap(async order => {
      let user = userCache.get(order.userId);

      if (!user) {
        const response = await fetch(`/api/users/${order.userId}`);
        user = await response.json();
        userCache.set(order.userId, user);
      }

      return new Stream([{
        ...order,
        userName: user.name,
        userEmail: user.email
      }]);
    })
    .toArray();

  return enriched;
}
```

## Error Handling Patterns

### Graceful Degradation

```typescript
interface DataPoint {
  value: number;
  source: string;
}

async function fetchFromMultipleSources(sources: string[]) {
  const results = await new Stream(sources)
    .flatMap(source =>
      new Stream<DataPoint>(
        fetch(source).then(r => r.json())
      ).errors((error, push) => {
        console.warn(`Failed to fetch from ${source}:`, error);
        // Continue without this source
        push({ type: 'nil' });
      })
    )
    .toArray();

  return results;
}
```

### Error Recovery with Defaults

```typescript
async function fetchConfigWithDefaults() {
  const defaultConfig = {
    apiUrl: 'http://localhost:3000',
    timeout: 5000,
    retries: 3
  };

  const config = await new Stream(['/api/config'])
    .flatMap(url =>
      new Stream(fetch(url).then(r => r.json()))
    )
    .errors((error, push) => {
      console.warn('Using default config:', error.message);
      push({ type: 'value', value: defaultConfig });
    })
    .toPromise();

  return config.ok ? config.value : defaultConfig;
}
```

### Collecting Errors

```typescript
interface ProcessResult<T> {
  successes: T[];
  errors: Error[];
}

async function processWithErrorCollection<T, R>(
  items: T[],
  processor: (item: T) => R
): Promise<ProcessResult<R>> {
  const successes: R[] = [];
  const errors: Error[] = [];

  await new Stream(items)
    .map(item => {
      try {
        return processor(item);
      } catch (error) {
        throw error;
      }
    })
    .errors((error, push) => {
      errors.push(error as Error);
      // Don't push anything, just collect error
    })
    .each(result => {
      successes.push(result);
    });

  return { successes, errors };
}
```

## Concurrency Control

### Batch Processing with Concurrency

```typescript
async function processBatchWithConcurrency<T, R>(
  items: T[],
  batchSize: number,
  concurrency: number,
  processor: (batch: T[]) => Promise<R[]>
): Promise<R[]> {
  const batches = new Stream(items)
    .batch(batchSize)
    .map(batch => new Stream(processor(batch)));

  const results = await batches
    .parallel(concurrency)
    .toArray();

  if (!results.ok) {
    throw results.error;
  }

  return results.value.flat();
}

// Usage
const processed = await processBatchWithConcurrency(
  largeDataset,
  100,  // Process 100 items at a time
  5,    // Run 5 batches concurrently
  async (batch) => {
    return batch.map(item => processItem(item));
  }
);
```

### Rate-Limited API Calls

```typescript
class RateLimiter {
  private queue: Array<() => void> = [];
  private activeCount = 0;

  constructor(
    private maxConcurrent: number,
    private delayMs: number
  ) {}

  async throttle<T>(fn: () => Promise<T>): Promise<T> {
    while (this.activeCount >= this.maxConcurrent) {
      await new Promise(resolve => this.queue.push(resolve));
    }

    this.activeCount++;

    try {
      const result = await fn();
      await new Promise(resolve => setTimeout(resolve, this.delayMs));
      return result;
    } finally {
      this.activeCount--;
      const next = this.queue.shift();
      if (next) next();
    }
  }
}

async function fetchWithRateLimit(urls: string[]) {
  const limiter = new RateLimiter(5, 200); // 5 concurrent, 200ms delay

  const results = await new Stream(urls)
    .flatMap(url =>
      new Stream(
        limiter.throttle(() =>
          fetch(url).then(r => r.json())
        )
      )
    )
    .toArray();

  return results;
}
```

### Chunked File Upload

```typescript
async function uploadFileInChunks(
  file: File,
  chunkSize: number = 1024 * 1024 // 1MB
) {
  const chunks: Blob[] = [];
  for (let i = 0; i < file.size; i += chunkSize) {
    chunks.push(file.slice(i, i + chunkSize));
  }

  const uploadProgress = await new Stream(chunks)
    .map((chunk, index) => ({
      chunk,
      index,
      total: chunks.length
    }))
    .flatMap(({ chunk, index, total }) =>
      new Stream(
        fetch('/upload', {
          method: 'POST',
          body: chunk,
          headers: {
            'Content-Range': `bytes ${index * chunkSize}-${(index + 1) * chunkSize - 1}/${file.size}`
          }
        }).then(r => r.json())
      )
    )
    .scan(0, (uploaded, _) => uploaded + 1)
    .each(uploaded => {
      console.log(`Progress: ${uploaded}/${chunks.length}`);
    });

  return uploadProgress;
}
```

## Performance Optimization

### Memoization

```typescript
function memoize<T, R>(
  fn: (arg: T) => R
): (arg: T) => R {
  const cache = new Map<T, R>();

  return (arg: T) => {
    if (cache.has(arg)) {
      return cache.get(arg)!;
    }
    const result = fn(arg);
    cache.set(arg, result);
    return result;
  };
}

const expensiveOperation = memoize((x: number) => {
  // Expensive computation
  return x * x;
});

const results = await new Stream([1, 2, 3, 2, 1, 3])
  .map(expensiveOperation)
  .toArray();
// Only computes 1, 2, 3 once each
```
