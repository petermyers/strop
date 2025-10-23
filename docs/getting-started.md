# Getting Started with Strop

This guide will help you get up and running with Strop, a modern TypeScript stream library.

## Installation

Install Strop using your preferred package manager:

```bash
npm install strop
# or
yarn add strop
# or
pnpm add strop
```

## Basic Concepts

### What is a Stream?

A Stream is a lazy, composable sequence of values. Unlike arrays, streams:

- **Lazy**: Values are only computed when needed
- **Composable**: Easy to chain operations together
- **Memory efficient**: Can handle infinite or very large datasets
- **Async-ready**: Works seamlessly with promises and async operations

### Creating Streams

There are several ways to create streams:

#### From Arrays

```typescript
import { Stream } from 'strop';

const stream = new Stream([1, 2, 3, 4, 5]);
```

#### From Single Values

```typescript
const single = Stream.of(42);
```

#### From Promises

```typescript
const fromPromise = new Stream(fetch('/api/data').then(r => r.json()));
```

#### Empty Streams

```typescript
const empty = Stream.empty();
```

#### Error Streams

```typescript
const error = Stream.fromError(new Error('Something went wrong'));
```

## Your First Stream

Let's create a simple stream that doubles numbers:

```typescript
import { Stream } from 'strop';

async function main() {
  const numbers = new Stream([1, 2, 3, 4, 5]);

  const doubled = numbers.map(x => x * 2);

  const result = await doubled.toArray();

  if (result.ok) {
    console.log(result.value); // [2, 4, 6, 8, 10]
  }
}

main();
```

## Understanding Results

Strop uses `Result` types instead of throwing exceptions. Every consumption method returns:

```typescript
type Result<T, E> =
  | { ok: true; value: T }
  | { ok: false; error: E };
```

This makes error handling explicit and type-safe:

```typescript
const result = await stream.toArray();

if (result.ok) {
  // TypeScript knows result.value is available
  console.log(result.value);
} else {
  // TypeScript knows result.error is available
  console.error(result.error);
}
```

## Common Operations

### Transforming Values

Use `map` to transform each value:

```typescript
const numbers = new Stream([1, 2, 3]);
const squared = numbers.map(x => x * x);

const result = await squared.toArray();
// { ok: true, value: [1, 4, 9] }
```

### Filtering Values

Use `filter` to keep only certain values:

```typescript
const numbers = new Stream([1, 2, 3, 4, 5, 6]);
const evens = numbers.filter(x => x % 2 === 0);

const result = await evens.toArray();
// { ok: true, value: [2, 4, 6] }
```

### Chaining Operations

Operations can be chained together:

```typescript
const result = await new Stream([1, 2, 3, 4, 5, 6, 7, 8])
  .filter(x => x % 2 === 0)  // Keep evens
  .map(x => x * x)            // Square them
  .take(3)                     // Take first 3
  .toArray();

// { ok: true, value: [4, 16, 36] }
```

### Consuming Streams

There are several ways to consume stream values:

#### To Array

Collect all values into an array:

```typescript
const result = await stream.toArray();
```

#### To Promise (Single Value)

Get a single value as a promise:

```typescript
const result = await Stream.of(42).toPromise();
// { ok: true, value: 42 }
```

#### Each (Iterate)

Process each value:

```typescript
await stream.each(value => {
  console.log(value);
});
```

#### Reduce

Reduce to a single value:

```typescript
const sum = await new Stream([1, 2, 3, 4, 5])
  .reduce(0, (acc, x) => acc + x);

// { ok: true, value: 15 }
```

## Error Handling

### Catching Errors in Transformations

Errors in `map` or `filter` are automatically caught:

```typescript
const stream = new Stream([1, 2, 3])
  .map(x => {
    if (x === 2) throw new Error('Invalid');
    return x * 2;
  });

const result = await stream.toArray();
// { ok: false, error: Error('Invalid') }
```

### Recovering from Errors

Use `.errors()` to handle and recover from errors:

```typescript
const stream = new Stream([1, 2, 3])
  .map(x => {
    if (x === 2) throw new Error('Invalid');
    return x * 2;
  })
  .errors((error, push) => {
    console.log('Recovered from:', error.message);
    push({ type: 'value', value: 0 }); // Use default value
  });

const result = await stream.toArray();
// { ok: true, value: [2, 0, 6] }
```

## Working with Async

Streams work great with async operations:

```typescript
async function fetchUser(id: number) {
  const response = await fetch(`/api/users/${id}`);
  return response.json();
}

const userIds = new Stream([1, 2, 3, 4, 5]);

// Use flatMap for async operations
const users = userIds.flatMap(id =>
  new Stream(fetchUser(id))
);

await users.each(user => {
  console.log(user.name);
});
```

## Next Steps

Now that you understand the basics, explore:

- [API Reference](./api-reference.md) - Complete API documentation
- [Examples](./examples.md) - More real-world examples
- [Advanced Topics](./advanced-topics.md) - Advanced patterns and techniques

## Quick Reference

| Operation | Purpose | Example |
|-----------|---------|---------|
| `map(fn)` | Transform values | `.map(x => x * 2)` |
| `filter(fn)` | Keep matching values | `.filter(x => x > 0)` |
| `flatMap(fn)` | Map and flatten | `.flatMap(x => Stream.of(x))` |
| `take(n)` | Take first n values | `.take(10)` |
| `drop(n)` | Skip first n values | `.drop(5)` |
| `batch(n)` | Group into batches | `.batch(100)` |
| `toArray()` | Collect to array | `await .toArray()` |
| `each(fn)` | Iterate values | `await .each(console.log)` |
| `reduce(init, fn)` | Reduce to single value | `await .reduce(0, (a,b) => a+b)` |
