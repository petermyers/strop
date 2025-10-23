import { Result, Ok, Err, StreamValue, GeneratorFn, ConsumerFn } from "./types";

export class Stream<T, E = Error> implements AsyncIterable<Result<T, E>> {
  private source: AsyncIterableIterator<StreamValue<T, E>>;
  // These fields are placeholders for future functionality (backpressure, consumers, etc.)
  // @ts-expect-error - Reserved for future use
  private _destroyed = false;
  // @ts-expect-error - Reserved for future use
  private _paused = true;
  // @ts-expect-error - Reserved for future use
  private _consumers: Array<(value: StreamValue<T, E>) => void> = [];
  // @ts-expect-error - Reserved for future use
  private _buffer: StreamValue<T, E>[] = [];

  constructor(source?: 
    | T[] 
    | GeneratorFn<T, E>
    | AsyncIterable<T>
    | Promise<T>
    | NodeJS.ReadableStream
  ) {
    if (!source) {
      // Empty stream that can be written to
      this.source = this.createWritableSource();
    } else if (Array.isArray(source)) {
      this.source = this.fromArray(source);
    } else if (typeof source === 'function') {
      this.source = this.fromGenerator(source);
    } else if (this.isAsyncIterable(source)) {
      this.source = this.fromAsyncIterable(source);
    } else if (this.isPromise(source)) {
      this.source = this.fromPromise(source);
    } else if (this.isReadableStream(source)) {
      this.source = this.fromNodeStream(source);
    } else {
      throw new Error('Unsupported source type');
    }
  }

  // ============================================================================
  // Static Constructors
  // ============================================================================

  static of<T, E = Error>(value: T): Stream<T, E> {
    return new Stream([value]);
  }

  static fromArray<T, E = Error>(array: T[]): Stream<T, E> {
    return new Stream(array);
  }

  static fromPromise<T, E = Error>(promise: Promise<T>): Stream<T, E> {
    return new Stream(promise);
  }

  static fromAsyncIterable<T, E = Error>(iterable: AsyncIterable<T>): Stream<T, E> {
    return new Stream(iterable);
  }

  static fromGenerator<T, E = Error>(generator: GeneratorFn<T, E>): Stream<T, E> {
    return new Stream(generator);
  }

  static fromNodeStream<T = string | Buffer, E = Error>(nodeStream: NodeJS.ReadableStream): Stream<T, E> {
    return new Stream(nodeStream) as unknown as Stream<T, E>;
  }

  static fromError<T, E = Error>(error: E): Stream<T, E> {
    return new Stream<T, E>((push, _next) => {
      push({ type: 'error', error });
      push({ type: 'nil' });
    });
  }

  static empty<T, E = Error>(): Stream<T, E> {
    return new Stream<T, E>([]);
  }

  /**
   * Private helper to create a stream from an async iterable of StreamValues
   * This is used internally when we need to create streams that yield StreamValue objects directly
   */
  private static fromStreamValues<T, E>(
    source: AsyncIterable<StreamValue<T, E>>
  ): Stream<T, E> {
    const stream = Object.create(Stream.prototype) as Stream<T, E>;
    stream._destroyed = false;
    stream._paused = true;
    stream._consumers = [];
    stream._buffer = [];
    // Wrap the source to ensure it's a proper AsyncIterableIterator
    const iterator = source[Symbol.asyncIterator]();
    stream.source = {
      next: (value?: any) => iterator.next(value),
      return: (value?: any) => iterator.return?.(value) ?? Promise.resolve({ done: true as const, value: undefined }),
      throw: (e?: any) => iterator.throw?.(e) ?? Promise.reject(e),
      [Symbol.asyncIterator]() {
        return this;
      }
    } as AsyncIterableIterator<StreamValue<T, E>>;
    return stream;
  }

  // ============================================================================
  // Core Stream Operations
  // ============================================================================

  /**
   * Transform stream values
   */
  map<R>(fn: (value: T) => R): Stream<R, E> {
    return this.consume((value, push, next) => {
      if (value.type === 'value') {
        try {
          push({ type: 'value', value: fn(value.value) });
        } catch (error) {
          push({ type: 'error', error: error as E });
        }
      } else {
        push(value as any);
      }
      next();
    });
  }

  /**
   * Filter stream values
   */
  filter(fn: (value: T) => boolean): Stream<T, E> {
    return this.consume((value, push, next) => {
      if (value.type === 'value') {
        try {
          if (fn(value.value)) {
            push(value);
          }
        } catch (error) {
          push({ type: 'error', error: error as E });
        }
      } else {
        push(value);
      }
      next();
    });
  }

  /**
   * FlatMap - map and flatten
   */
  flatMap<R>(fn: (value: T) => Stream<R, E>): Stream<R, E> {
    return this.map(fn).flatten();
  }

  /**
   * Flatten nested streams
   */
  flatten<R>(this: Stream<Stream<R, E>, E>): Stream<R, E> {
    const self = this;
    return Stream.fromStreamValues<R, E>(async function* () {
      for await (const result of self) {
        if (result.ok) {
          const innerStream = result.value;
          for await (const innerResult of innerStream) {
            if (innerResult.ok) {
              yield { type: 'value', value: innerResult.value };
            } else {
              yield { type: 'error', error: innerResult.error };
            }
          }
        } else {
          yield { type: 'error', error: result.error };
        }
      }
    }());
  }

  /**
   * Core consume operation - basis for all transforms
   */
  consume<R>(fn: ConsumerFn<T, E, R>): Stream<R, E> {
    const self = this;
    return Stream.fromStreamValues<R, E>(async function* () {
      const pushQueue: StreamValue<R, E>[] = [];

      const push = (value: StreamValue<R, E>) => {
        pushQueue.push(value);
      };

      for await (const result of self) {
        const value: StreamValue<T, E> = result.ok
          ? { type: 'value', value: result.value }
          : { type: 'error', error: result.error };

        await new Promise<void>((resolve) => {
          fn(value, push, resolve);
        });

        // Yield all pushed values
        for (const v of pushQueue) {
          yield v;
        }
        pushQueue.length = 0;
      }

      // Call consumer with 'nil' to allow cleanup/flushing
      await new Promise<void>((resolve) => {
        fn({ type: 'nil' }, push, resolve);
      });

      // Yield any final values that were pushed
      for (const v of pushQueue) {
        if (v.type !== 'nil') {
          yield v;
        }
      }
      pushQueue.length = 0;

      // Signal end of stream
      yield { type: 'nil' };
    }());
  }

  /**
   * Take first n values
   */
  take(n: number): Stream<T, E> {
    let count = 0;
    return this.consume((value, push, next) => {
      if (value.type === 'value' && count < n) {
        push(value);
        count++;
        if (count >= n) {
          push({ type: 'nil' });
          next(); // Must call next to resolve the promise
          return;
        }
      } else if (value.type !== 'value') {
        push(value);
      }
      next();
    });
  }

  /**
   * Drop first n values
   */
  drop(n: number): Stream<T, E> {
    let count = 0;
    return this.consume((value, push, next) => {
      if (value.type === 'value') {
        if (count >= n) {
          push(value);
        }
        count++;
      } else {
        push(value);
      }
      next();
    });
  }

  /**
   * Batch values into arrays of size n
   */
  batch(n: number): Stream<T[], E> {
    let batch: T[] = [];
    return this.consume((value, push, next) => {
      if (value.type === 'value') {
        batch.push(value.value);
        if (batch.length >= n) {
          push({ type: 'value', value: [...batch] });
          batch = [];
        }
      } else if (value.type === 'nil') {
        if (batch.length > 0) {
          push({ type: 'value', value: batch });
        }
        push(value);
      } else {
        push(value);
      }
      next();
    });
  }

  /**
   * Reduce stream to single value
   */
  async reduce<R>(initial: R, fn: (acc: R, value: T) => R): Promise<Result<R, E>> {
    let acc = initial;
    
    for await (const result of this) {
      if (!result.ok) {
        return Err(result.error);
      }
      try {
        acc = fn(acc, result.value);
      } catch (error) {
        return Err(error as E);
      }
    }
    
    return Ok(acc);
  }

  /**
   * Scan - like reduce but emits intermediate values
   */
  scan<R>(initial: R, fn: (acc: R, value: T) => R): Stream<R, E> {
    let acc = initial;
    return this.map(value => {
      acc = fn(acc, value);
      return acc;
    });
  }

  /**
   * Filter to only values matching properties
   */
  where(props: Partial<T>): Stream<T, E> {
    return this.filter(value => {
      return Object.entries(props).every(([key, val]) => 
        (value as any)[key] === val
      );
    });
  }

  /**
   * Pluck a property from objects
   */
  pluck<K extends keyof T>(key: K): Stream<T[K], E> {
    return this.map(value => value[key]);
  }

  /**
   * Remove falsy values
   */
  compact(): Stream<NonNullable<T>, E> {
    return this.filter(value => !!value) as Stream<NonNullable<T>, E>;
  }

  /**
   * Group values by a key or function
   * Returns a stream that emits a single object containing grouped arrays
   */
  group<K extends string | number>(
    keyOrFn: ((value: T) => K) | (T extends Record<string, any> ? keyof T : never)
  ): Stream<Record<K, T[]>, E> {
    const groups: Record<K, T[]> = {} as Record<K, T[]>;

    return this.consume((value, push, next) => {
      if (value.type === 'value') {
        // Determine the group key
        let key: K;
        if (typeof keyOrFn === 'function') {
          key = keyOrFn(value.value);
        } else {
          key = (value.value as any)[keyOrFn] as K;
        }

        // Initialize the group if it doesn't exist
        if (!groups[key]) {
          groups[key] = [];
        }

        // Add the value to its group
        groups[key].push(value.value);
      } else if (value.type === 'nil') {
        // Emit the grouped object when stream ends
        push({ type: 'value', value: groups });
        push(value);
      } else {
        push(value);
      }
      next();
    });
  }

  /**
   * Debounce - wait for quiet period
   */
  debounce(ms: number): Stream<T, E> {
    let timeoutId: NodeJS.Timeout | null = null;
    let lastValue: T | null = null;

    return this.consume((value, push, next) => {
      if (value.type === 'value') {
        lastValue = value.value;
        if (timeoutId) clearTimeout(timeoutId);
        
        timeoutId = setTimeout(() => {
          if (lastValue !== null) {
            push({ type: 'value', value: lastValue });
          }
        }, ms);
      } else if (value.type === 'nil') {
        if (timeoutId) clearTimeout(timeoutId);
        if (lastValue !== null) {
          push({ type: 'value', value: lastValue });
        }
        push(value);
      } else {
        push(value);
      }
      next();
    });
  }

  /**
   * Throttle - limit rate of values to maxValues per timeWindowMs
   * Values are delayed (not dropped) to maintain the rate limit
   * @param maxValues Maximum number of values to allow through per time window
   * @param timeWindowMs Time window in milliseconds
   */
  throttle(maxValues: number, timeWindowMs: number): Stream<T, E> {
    const timestamps: number[] = [];

    return this.consume((value, push, next) => {
      if (value.type === 'value') {
        const now = Date.now();

        // Remove timestamps outside the current window
        while (timestamps.length > 0 && timestamps[0]! <= now - timeWindowMs) {
          timestamps.shift();
        }

        // Check if we can emit this value immediately
        if (timestamps.length < maxValues) {
          timestamps.push(now);
          push(value);
          next();
        } else {
          // Calculate how long to wait before the oldest timestamp expires
          const oldestTimestamp = timestamps[0]!;
          const waitTime = oldestTimestamp + timeWindowMs - now;

          // Delay emitting the value to respect the rate limit
          setTimeout(() => {
            timestamps.shift(); // Remove the oldest timestamp
            timestamps.push(Date.now());
            push(value);
            next();
          }, waitTime);
        }
      } else {
        push(value);
        next();
      }
    });
  }

  /**
   * Handle errors
   */
  errors(handler: (error: E, push: (value: StreamValue<T, E>) => void) => void): Stream<T, E> {
    return this.consume((value, push, next) => {
      if (value.type === 'error') {
        handler(value.error, push);
      } else {
        push(value);
      }
      next();
    });
  }

  // ============================================================================
  // Higher-order Stream Operations
  // ============================================================================

  /**
   * Process streams in parallel with max concurrency
   */
  parallel(this: Stream<Stream<T, E>, E>, n: number): Stream<T, E> {
    const self = this;
    return Stream.fromStreamValues<T, E>(async function* () {
      const active = new Map<Promise<void>, StreamValue<T, E>[]>();

      for await (const result of self) {
        if (!result.ok) {
          yield { type: 'error', error: result.error };
          continue;
        }

        const stream = result.value;

        // Wait if at capacity
        while (active.size >= n) {
          const promises = Array.from(active.keys());
          await Promise.race(promises.map(p => p.then(() => p)));

          // Find and remove completed promises
          for (const [promise, values] of active.entries()) {
            const isSettled = await Promise.race([
              promise.then(() => true),
              Promise.resolve(false)
            ]);
            if (isSettled) {
              for (const value of values) {
                yield value;
              }
              active.delete(promise);
              break;
            }
          }
        }

        const streamResults: StreamValue<T, E>[] = [];
        const promise = (async () => {
          for await (const innerResult of stream) {
            if (innerResult.ok) {
              streamResults.push({ type: 'value', value: innerResult.value });
            } else {
              streamResults.push({ type: 'error', error: innerResult.error });
            }
          }
        })();

        active.set(promise, streamResults);
      }

      // Wait for remaining and yield their results
      for (const [promise, values] of active.entries()) {
        await promise;
        for (const value of values) {
          yield value;
        }
      }
    }());
  }

  /**
   * Process streams in series (one at a time)
   */
  series(this: Stream<Stream<T, E>, E>): Stream<T, E> {
    const self = this;
    return Stream.fromStreamValues<T, E>(async function* () {
      for await (const result of self) {
        if (!result.ok) {
          yield { type: 'error', error: result.error };
          continue;
        }

        const stream = result.value;
        for await (const innerResult of stream) {
          if (innerResult.ok) {
            yield { type: 'value', value: innerResult.value };
          } else {
            yield { type: 'error', error: innerResult.error };
          }
        }
      }
    }());
  }

  /**
   * Merge multiple streams
   */
  merge(this: Stream<Stream<T, E>, E>): Stream<T, E> {
    const self = this;
    return Stream.fromStreamValues<T, E>(async function* () {
      const streams: AsyncIterableIterator<Result<T, E>>[] = [];

      for await (const result of self) {
        if (result.ok) {
          streams.push(result.value[Symbol.asyncIterator]());
        } else {
          yield { type: 'error', error: result.error };
        }
      }

      // Merge all streams
      const promises = streams.map(async (stream) => {
        const values: StreamValue<T, E>[] = [];
        for await (const result of { [Symbol.asyncIterator]: () => stream }) {
          values.push(result.ok
            ? { type: 'value', value: result.value }
            : { type: 'error', error: result.error }
          );
        }
        return values;
      });

      const allValues = await Promise.all(promises);
      for (const values of allValues) {
        for (const value of values) {
          yield value;
        }
      }
    }());
  }

  /**
   * Fork stream for multiple consumers
   */
  fork(): Stream<T, E> {
    // Create a new stream that shares the source
    return Stream.fromStreamValues<T, E>(this.source);
  }

  /**
   * Concat another stream to the end
   */
  concat(other: Stream<T, E>): Stream<T, E> {
    const self = this;
    return Stream.fromStreamValues<T, E>(async function* () {
      for await (const result of self) {
        yield result.ok
          ? { type: 'value', value: result.value }
          : { type: 'error', error: result.error };
      }
      for await (const result of other) {
        yield result.ok
          ? { type: 'value', value: result.value }
          : { type: 'error', error: result.error };
      }
    }());
  }

  // ============================================================================
  // Consumption Methods
  // ============================================================================

  /**
   * Iterate over each value
   */
  async each(fn: (value: T) => void | Promise<void>): Promise<void> {
    for await (const result of this) {
      if (result.ok) {
        await fn(result.value);
      } else {
        throw result.error;
      }
    }
  }

  /**
   * Collect all values into an array
   */
  async toArray(): Promise<Result<T[], E>> {
    const values: T[] = [];
    
    for await (const result of this) {
      if (!result.ok) {
        return Err(result.error);
      }
      values.push(result.value);
    }
    
    return Ok(values);
  }

  /**
   * Convert to Promise (single value or error)
   */
  async toPromise(): Promise<Result<T | undefined, E>> {
    let value: T | undefined;
    let hasValue = false;
    
    for await (const result of this) {
      if (!result.ok) {
        return Err(result.error);
      }
      if (hasValue) {
        return Err(new Error('Stream has multiple values') as E);
      }
      value = result.value;
      hasValue = true;
    }
    
    return Ok(value);
  }

  /**
   * Convert to Node.js Readable Stream
   */
  toNodeStream(): NodeJS.ReadableStream {
    const { Readable } = require('stream');
    const iterator = this[Symbol.asyncIterator]();
    
    return new Readable({
      objectMode: true,
      async read() {
        try {
          const { value, done } = await iterator.next();
          if (done) {
            this.push(null);
          } else {
            if (value.ok) {
              this.push(value.value);
            } else {
              this.destroy(value.error);
            }
          }
        } catch (error) {
          this.destroy(error as Error);
        }
      }
    });
  }

  /**
   * Pass stream through a transform function or Node.js Duplex stream.
   */
  through<R>(
    target: ((s: Stream<T, E>) => Stream<R, E>) | NodeJS.ReadWriteStream
  ): Stream<R, E> {
    // If target is a function, apply it to this stream
    if (typeof target === 'function') {
      return target(this);
    }

    // If target is a Node.js Duplex/Transform stream, pipe through it
    if (this.isDuplexStream(target)) {
      return this.throughNodeStream(target);
    }

    throw new Error('through() requires a function or Duplex stream');
  }

  /**
   * Pipe through a Node.js Duplex/Transform stream
   */
  private throughNodeStream(duplexStream: NodeJS.ReadWriteStream): Stream<any, E> {
    const { pipeline } = require('stream');
    const { PassThrough } = require('stream');
    
    const input = this.toNodeStream();
    const output = new PassThrough({ objectMode: true });

    // Pipe through the duplex stream
    pipeline(input, duplexStream, output, (err: Error | null) => {
      if (err) {
        output.destroy(err);
      }
    });

    // Convert back to stream
    return new Stream(output);
  }

  /**
   * Type guard for Node.js Duplex streams
   */
  private isDuplexStream(obj: any): obj is NodeJS.ReadWriteStream {
    return obj && 
           typeof obj.pipe === 'function' && 
           typeof obj.on === 'function' &&
           typeof obj.write === 'function';
  }

  // ============================================================================
  // AsyncIterable Implementation
  // ============================================================================

  async *[Symbol.asyncIterator](): AsyncIterableIterator<Result<T, E>> {
    for await (const value of this.source) {
      if (value.type === 'nil') {
        break;
      } else if (value.type === 'error') {
        yield Err(value.error);
      } else {
        yield Ok(value.value);
      }
    }
  }

  // ============================================================================
  // Source Adapters
  // ============================================================================

  private async *fromArray(arr: T[]): AsyncIterableIterator<StreamValue<T, E>> {
    for (const value of arr) {
      yield { type: 'value', value };
    }
    yield { type: 'nil' };
  }

  private fromGenerator(fn: GeneratorFn<T, E>): AsyncIterableIterator<StreamValue<T, E>> {
    const queue: StreamValue<T, E>[] = [];
    let resolve: (() => void) | null = null;
    let done = false;

    const push = (value: StreamValue<T, E>) => {
      queue.push(value);
      if (value.type === 'nil') {
        done = true;
      }
      if (resolve) {
        resolve();
        resolve = null;
      }
    };

    const next = (_source?: Stream<T, E>) => {
      // TODO: Implement redirect logic
      if (resolve) {
        resolve();
        resolve = null;
      }
    };

    // Start generator
    fn(push, next);

    return (async function* () {
      while (!done || queue.length > 0) {
        if (queue.length === 0) {
          await new Promise<void>(r => { resolve = r; });
        }
        while (queue.length > 0) {
          yield queue.shift()!;
        }
      }
    })();
  }

  private async *fromAsyncIterable(iter: AsyncIterable<T>): AsyncIterableIterator<StreamValue<T, E>> {
    try {
      for await (const value of iter) {
        yield { type: 'value', value };
      }
      yield { type: 'nil' };
    } catch (error) {
      yield { type: 'error', error: error as E };
      yield { type: 'nil' };
    }
  }

  private async *fromPromise(promise: Promise<T>): AsyncIterableIterator<StreamValue<T, E>> {
    try {
      const value = await promise;
      yield { type: 'value', value };
      yield { type: 'nil' };
    } catch (error) {
      yield { type: 'error', error: error as E };
      yield { type: 'nil' };
    }
  }

  private fromNodeStream(stream: NodeJS.ReadableStream): AsyncIterableIterator<StreamValue<T, E>> {
    return (async function* () {
      try {
        for await (const chunk of stream) {
          yield { type: 'value', value: chunk as T };
        }
        yield { type: 'nil' };
      } catch (error) {
        yield { type: 'error', error: error as E };
        yield { type: 'nil' };
      }
    })();
  }

  private createWritableSource(): AsyncIterableIterator<StreamValue<T, E>> {
    const queue: StreamValue<T, E>[] = [];
    let resolve: (() => void) | null = null;
    let done = false;

    // Expose write method
    (this as any).write = (value: T) => {
      queue.push({ type: 'value', value });
      if (resolve) {
        resolve();
        resolve = null;
      }
    };

    (this as any).end = () => {
      queue.push({ type: 'nil' });
      done = true;
      if (resolve) {
        resolve();
        resolve = null;
      }
    };

    return (async function* () {
      while (!done || queue.length > 0) {
        if (queue.length === 0) {
          await new Promise<void>(r => { resolve = r; });
        }
        while (queue.length > 0) {
          yield queue.shift()!;
        }
      }
    })();
  }

  // ============================================================================
  // Type Guards
  // ============================================================================

  private isAsyncIterable(obj: any): obj is AsyncIterable<T> {
    return obj && typeof obj[Symbol.asyncIterator] === 'function';
  }

  private isPromise(obj: any): obj is Promise<T> {
    return obj && typeof obj.then === 'function';
  }

  private isReadableStream(obj: any): obj is NodeJS.ReadableStream {
    return obj && typeof obj.pipe === 'function' && typeof obj.on === 'function';
  }
}