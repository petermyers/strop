# API Reference

Complete API documentation for Strop.

## Table of Contents

- [Stream Class](#stream-class)
  - [Static Constructors](#static-constructors)
  - [Transformation Methods](#transformation-methods)
  - [Selection Methods](#selection-methods)
  - [Combination Methods](#combination-methods)
  - [Consumption Methods](#consumption-methods)
  - [Error Handling](#error-handling)
  - [Utility Methods](#utility-methods)
- [Utility Functions](#utility-functions)
- [Types](#types)

## Stream Class

### Static Constructors

#### `new Stream<T, E>(source?)`

Creates a new stream from various sources.

**Parameters:**
- `source` (optional): Can be:
  - `T[]` - Array of values
  - `Promise<T>` - Promise that resolves to a value
  - `AsyncIterable<T>` - Async iterable
  - `GeneratorFn<T, E>` - Generator function
  - `NodeJS.ReadableStream` - Node.js readable stream
  - `undefined` - Creates a writable stream

**Returns:** `Stream<T, E>`

**Examples:**

```typescript
// From array
const s1 = new Stream([1, 2, 3]);

// From promise
const s2 = new Stream(Promise.resolve(42));

// From async iterable
const s3 = new Stream((async function*() {
  yield 1;
  yield 2;
})());

// Writable stream
const s4 = new Stream();
```

#### `Stream.of<T, E>(value: T): Stream<T, E>`

Creates a stream containing a single value.

**Example:**

```typescript
const stream = Stream.of(42);
const result = await stream.toArray();
// { ok: true, value: [42] }
```

#### `Stream.empty<T, E>(): Stream<T, E>`

Creates an empty stream.

**Example:**

```typescript
const stream = Stream.empty();
const result = await stream.toArray();
// { ok: true, value: [] }
```

#### `Stream.fromError<T, E>(error: E): Stream<T, E>`

Creates a stream that immediately emits an error.

**Example:**

```typescript
const stream = Stream.fromError(new Error('Failed'));
const result = await stream.toArray();
// { ok: false, error: Error('Failed') }
```

---

### Transformation Methods

#### `.map<R>(fn: (value: T) => R): Stream<R, E>`

Transforms each value in the stream.

**Parameters:**
- `fn`: Function to transform each value

**Returns:** New stream with transformed values

**Example:**

```typescript
const doubled = new Stream([1, 2, 3]).map(x => x * 2);
// Stream of [2, 4, 6]
```

#### `.filter(fn: (value: T) => boolean): Stream<T, E>`

Keeps only values that match the predicate.

**Parameters:**
- `fn`: Predicate function

**Returns:** New stream with filtered values

**Example:**

```typescript
const evens = new Stream([1, 2, 3, 4]).filter(x => x % 2 === 0);
// Stream of [2, 4]
```

#### `.flatMap<R>(fn: (value: T) => Stream<R, E>): Stream<R, E>`

Maps each value to a stream and flattens the result.

**Parameters:**
- `fn`: Function that returns a stream for each value

**Returns:** Flattened stream

**Example:**

```typescript
const expanded = new Stream([1, 2])
  .flatMap(x => new Stream([x, x * 10]));
// Stream of [1, 10, 2, 20]
```

#### `.scan<R>(initial: R, fn: (acc: R, value: T) => R): Stream<R, E>`

Like reduce, but emits intermediate accumulated values.

**Parameters:**
- `initial`: Initial accumulator value
- `fn`: Accumulator function

**Returns:** Stream of accumulated values

**Example:**

```typescript
const sums = new Stream([1, 2, 3, 4]).scan(0, (acc, x) => acc + x);
// Stream of [1, 3, 6, 10]
```

---

### Selection Methods

#### `.take(n: number): Stream<T, E>`

Takes the first `n` values from the stream.

**Parameters:**
- `n`: Number of values to take

**Returns:** Stream with at most `n` values

**Example:**

```typescript
const first3 = new Stream([1, 2, 3, 4, 5]).take(3);
// Stream of [1, 2, 3]
```

#### `.drop(n: number): Stream<T, E>`

Skips the first `n` values from the stream.

**Parameters:**
- `n`: Number of values to skip

**Returns:** Stream without first `n` values

**Example:**

```typescript
const rest = new Stream([1, 2, 3, 4, 5]).drop(2);
// Stream of [3, 4, 5]
```

#### `.batch(n: number): Stream<T[], E>`

Groups values into batches of size `n`.

**Parameters:**
- `n`: Batch size

**Returns:** Stream of arrays

**Example:**

```typescript
const batches = new Stream([1, 2, 3, 4, 5]).batch(2);
// Stream of [[1, 2], [3, 4], [5]]
```

#### `.pluck<K extends keyof T>(key: K): Stream<T[K], E>`

Extracts a property from each object in the stream.

**Parameters:**
- `key`: Property key to extract

**Returns:** Stream of property values

**Example:**

```typescript
const names = new Stream([
  { name: 'Alice', age: 30 },
  { name: 'Bob', age: 25 }
]).pluck('name');
// Stream of ['Alice', 'Bob']
```

#### `.where(props: Partial<T>): Stream<T, E>`

Filters objects by matching properties.

**Parameters:**
- `props`: Properties that must match

**Returns:** Filtered stream

**Example:**

```typescript
const adults = new Stream([
  { name: 'Alice', age: 30 },
  { name: 'Bob', age: 17 }
]).where({ age: 30 });
// Stream of [{ name: 'Alice', age: 30 }]
```

#### `.compact(): Stream<NonNullable<T>, E>`

Removes falsy values (null, undefined, false, 0, '', NaN).

**Returns:** Stream without falsy values

**Example:**

```typescript
const clean = new Stream([1, null, 2, undefined, 3]).compact();
// Stream of [1, 2, 3]
```

#### `.group<K extends string | number>(keyOrFn): Stream<Record<K, T[]>, E>`

Groups values by a property name or function result. Emits a single object containing arrays of grouped values.

**Parameters:**
- `keyOrFn`: Either a property name (string) or a function that returns a grouping key
  - If string: property name to group by
  - If function: `(value: T) => K` - function that returns the group key

**Returns:** Stream containing a single grouped object where keys are group identifiers and values are arrays of items

**Type Constraints:**
- Group keys must be strings or numbers
- When using property names, the type system ensures the property exists on T

**Example:**

```typescript
// Group by property name
const data = [
  { category: 'fruit', name: 'apple' },
  { category: 'veggie', name: 'carrot' },
  { category: 'fruit', name: 'banana' },
  { category: 'veggie', name: 'broccoli' }
];

const result = await new Stream(data).group('category').toArray();
// {
//   ok: true,
//   value: [{
//     fruit: [
//       { category: 'fruit', name: 'apple' },
//       { category: 'fruit', name: 'banana' }
//     ],
//     veggie: [
//       { category: 'veggie', name: 'carrot' },
//       { category: 'veggie', name: 'broccoli' }
//     ]
//   }]
// }

// Group by function
const numbers = [1, 2, 3, 4, 5, 6, 7, 8, 9, 10];
const result = await new Stream(numbers)
  .group(n => n % 3)
  .toArray();
// {
//   ok: true,
//   value: [{
//     0: [3, 6, 9],
//     1: [1, 4, 7, 10],
//     2: [2, 5, 8]
//   }]
// }

// Group by computed property
interface User {
  name: string;
  age: number;
}

const users: User[] = [
  { name: 'Alice', age: 25 },
  { name: 'Bob', age: 30 },
  { name: 'Charlie', age: 25 },
  { name: 'David', age: 30 }
];

const byAgeGroup = await new Stream(users)
  .group(user => user.age < 30 ? 'young' : 'mature')
  .toArray();
// Groups users into 'young' and 'mature' categories
```

#### `.throttle(maxValues: number, timeWindowMs: number): Stream<T, E>`

Limits the rate of values passing through the stream using a sliding window algorithm. Values that exceed the rate limit are delayed (not dropped), allowing backpressure to build.

**Parameters:**
- `maxValues`: Maximum number of values allowed per time window
- `timeWindowMs`: Time window duration in milliseconds

**Returns:** Stream with rate-limited values

**Behavior:**
- Values are allowed through immediately if the count within the current time window is below `maxValues`
- Excess values are delayed (not dropped) until the rate limit allows them through
- Uses a sliding window, so old timestamps expire as time passes
- Backpressure builds when values arrive faster than the rate limit
- Non-value stream events (errors, nil) always pass through immediately

**Example:**

```typescript
// Allow max 2 values per 100ms
const throttled = new Stream([1, 2, 3, 4, 5])
  .throttle(2, 100);

const result = await throttled.toArray();
// { ok: true, value: [1, 2, 3, 4, 5] }
// Values 1-2 pass immediately
// Values 3-5 are delayed to maintain rate limit
// Total time: ~200ms

// Useful for rate-limiting API calls
const userIds = [1, 2, 3, 4, 5, 6, 7, 8, 9, 10];
await Stream.fromArray(userIds)
  .throttle(5, 1000) // Max 5 requests per second
  .flatMap(id => Stream.fromPromise(fetchUser(id)))
  .each(user => console.log(user));
// Ensures API rate limits are respected
```

---

### Combination Methods

#### `.concat(other: Stream<T, E>): Stream<T, E>`

Appends another stream to the end of this stream.

**Parameters:**
- `other`: Stream to append

**Returns:** Combined stream

**Example:**

```typescript
const combined = new Stream([1, 2]).concat(new Stream([3, 4]));
// Stream of [1, 2, 3, 4]
```

#### `.flatten<R>(this: Stream<Stream<R, E>, E>): Stream<R, E>`

Flattens a stream of streams into a single stream.

**Returns:** Flattened stream

**Example:**

```typescript
const nested = new Stream([
  Stream.of(1),
  Stream.of(2),
  Stream.of(3)
]);
const flat = nested.flatten();
// Stream of [1, 2, 3]
```

#### `.series(this: Stream<Stream<T, E>, E>): Stream<T, E>`

Processes streams sequentially, one at a time.

**Returns:** Stream with values from all sub-streams

**Example:**

```typescript
const streams = new Stream([
  new Stream([1, 2]),
  new Stream([3, 4])
]);
const sequential = streams.series();
// Stream of [1, 2, 3, 4] (processed sequentially)
```

#### `.parallel(this: Stream<Stream<T, E>, E>, n: number): Stream<T, E>`

Processes up to `n` streams concurrently.

**Parameters:**
- `n`: Maximum number of concurrent streams

**Returns:** Stream with values from all sub-streams

**Example:**

```typescript
const streams = new Stream([
  new Stream([1, 2]),
  new Stream([3, 4]),
  new Stream([5, 6])
]);
const concurrent = streams.parallel(2);
// Processes 2 streams at a time
```

#### `.merge(this: Stream<Stream<T, E>, E>): Stream<T, E>`

Merges multiple streams, processing all concurrently.

**Returns:** Merged stream

---

### Consumption Methods

#### `.toArray(): Promise<Result<T[], E>>`

Collects all values into an array.

**Returns:** Promise of Result containing array

**Example:**

```typescript
const result = await new Stream([1, 2, 3]).toArray();
// { ok: true, value: [1, 2, 3] }
```

#### `.toPromise(): Promise<Result<T | undefined, E>>`

Gets the first and only value as a promise. Errors if stream has multiple values.

**Returns:** Promise of Result containing single value

**Example:**

```typescript
const result = await Stream.of(42).toPromise();
// { ok: true, value: 42 }
```

#### `.each(fn: (value: T) => void | Promise<void>): Promise<void>`

Iterates over each value. Throws on error.

**Parameters:**
- `fn`: Function to call for each value

**Returns:** Promise that resolves when complete

**Example:**

```typescript
await new Stream([1, 2, 3]).each(x => {
  console.log(x);
});
```

#### `.reduce<R>(initial: R, fn: (acc: R, value: T) => R): Promise<Result<R, E>>`

Reduces stream to a single value.

**Parameters:**
- `initial`: Initial accumulator value
- `fn`: Reducer function

**Returns:** Promise of Result containing reduced value

**Example:**

```typescript
const sum = await new Stream([1, 2, 3, 4])
  .reduce(0, (acc, x) => acc + x);
// { ok: true, value: 10 }
```

---

### Error Handling

#### `.errors(handler: (error: E, push: PushFn) => void): Stream<T, E>`

Handles errors in the stream, allowing recovery.

**Parameters:**
- `handler`: Function to handle errors
  - `error`: The error that occurred
  - `push`: Function to push replacement values

**Returns:** Stream with error handling

**Example:**

```typescript
const recovered = new Stream([1, 2, 3])
  .map(x => {
    if (x === 2) throw new Error('Bad value');
    return x * 2;
  })
  .errors((error, push) => {
    console.error('Caught:', error);
    push({ type: 'value', value: 0 });
  });
// Stream of [2, 0, 6]
```

---

### Utility Methods

#### `.through<R>(transform: (s: Stream<T, E>) => Stream<R, E>): Stream<R, E>`

Pipes the stream through a transform function.

**Parameters:**
- `transform`: Function that transforms the stream

**Returns:** Transformed stream

**Example:**

```typescript
const double = (s: Stream<number>) => s.map(x => x * 2);
const doubled = new Stream([1, 2, 3]).through(double);
// Stream of [2, 4, 6]
```

#### `.fork(): Stream<T, E>`

Creates a new stream that shares the same source.

**Returns:** Forked stream

---

## Utility Functions

### `stream<T, E>(source?)`

Helper function to create a stream. Equivalent to `new Stream(source)`.

**Example:**

```typescript
import { stream } from 'strop';

const s = stream([1, 2, 3]);
```

### `wrapCallback<TArgs, TResult>(fn)`

Wraps a Node.js-style callback function to return a stream.

**Parameters:**
- `fn`: Node-style function with callback as last parameter

**Returns:** Function that returns a stream

**Example:**

```typescript
import { wrapCallback } from 'strop';
import fs from 'fs';

const readFile = wrapCallback(fs.readFile);
const content = await readFile('file.txt', 'utf8').toPromise();
```

### `pipeline<T, R>(...transforms)`

Composes stream transformations into a single reusable function.

**Parameters:**
- `transforms`: Array of transform functions

**Returns:** Combined transform function

**Example:**

```typescript
import { pipeline, stream } from 'strop';

const transform = pipeline<number, number>(
  s => s.map(x => x * 2),
  s => s.filter(x => x > 5),
  s => s.take(3)
);

const result = await transform(stream([1, 2, 3, 4, 5])).toArray();
```

---

## Types

### `Result<T, E>`

Represents success or failure.

```typescript
type Result<T, E> =
  | { ok: true; value: T }
  | { ok: false; error: E };
```

### `StreamValue<T, E>`

Internal stream value representation.

```typescript
type StreamValue<T, E> =
  | { type: 'value'; value: T }
  | { type: 'error'; error: E }
  | { type: 'nil' };
```

### `GeneratorFn<T, E>`

Function type for creating custom stream generators.

```typescript
type GeneratorFn<T, E> = (
  push: (value: StreamValue<T, E>) => void,
  next: (source?: Stream<T, E>) => void
) => void | (() => void);
```

### `ConsumerFn<T, E, R>`

Function type for stream consumption.

```typescript
type ConsumerFn<T, E, R> = (
  value: StreamValue<T, E>,
  push: (value: StreamValue<R, E>) => void,
  next: () => void
) => void;
```
