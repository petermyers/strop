import { END, Fault, Pending, drain, toError, whenSettled, type Item, type Pulled, type Source } from './core/pull.ts';
import {
  dropSource,
  errorsSource,
  filterSource,
  mapSource,
  otherwiseSource,
  scanSource,
  takeSource,
  takeWhileSource,
} from './ops/basic.ts';
import {
  batchSource,
  consumeSource,
  intersperseSource,
  lastSource,
  reduceSource,
  splitSource,
  stopOnErrorSource,
  type Consumer,
} from './ops/consume.ts';
import { Hub } from './ops/fork.ts';
import { abortableSource } from './ops/abort.ts';
import { batchTimedSource, debounceSource, latestSource, ratelimitSource } from './ops/time.ts';
import { zipSource } from './ops/zip.ts';
import { concurrentSource, flattenSource, sequenceSource } from './ops/higher.ts';
import { err, ok, type Result } from './result.ts';
import { arraySource, asyncIterableSource, errorSource, iterableSource, promiseSource } from './sources/iterable.ts';
import { producerSource, type Producer } from './sources/producer.ts';
import { isNodeDuplex, isNodeReadable, pipeTo, readableSource, throughDuplex, toReadable } from './interop/node.ts';
import type { Duplex, Readable, ReadableOptions, Writable } from 'node:stream';

/**
 * What an error handler's return type adds to a stream: `undefined`/`void` returns mean
 * "dropped", so they are excluded.
 *
 * @section Types
 */
export type Replaced<U> = Exclude<U, undefined | void>;

/**
 * Anything that can stand in for a stream of `T`s: a {@link Stream}, an iterable (arrays,
 * sets, generator objects), an async iterable, or a promise (a single value). Accepted by
 * {@link Stream.flatMap}, {@link Stream.sequence}, {@link Stream.merge} and friends.
 *
 * @section Types
 */
export type Streamable<T> = Stream<T> | ((Iterable<T> | AsyncIterable<T>) & NotString) | PromiseLike<T>;

/**
 * Excludes strings from an iterable parameter: a string is an `Iterable<string>`, but strop
 * never splits one into characters, so passing one is a type error.
 */
type NotString = { charAt?: never };

/**
 * The leaf type of arbitrarily nested arrays and streams, as produced by {@link Stream.flatten}.
 *
 * @section Types
 */
export type Flattened<T> = T extends Stream<infer U> ? Flattened<U> : T extends readonly (infer U)[] ? Flattened<U> : T;

/**
 * Any class whose instances are errors, for {@link Stream.catch}.
 *
 * @section Types
 */
export type ErrorClass<C extends Error> = abstract new (...args: never[]) => C;

/**
 * Options for the consuming methods. Aborting `signal` cancels the stream and rejects with
 * `signal.reason`: pass `AbortSignal.timeout(ms)` to bound a run, e.g. to stop before a
 * Lambda's deadline.
 *
 * @section Types
 */
export interface RunOptions {
  signal?: AbortSignal;
}

/**
 * A lazy stream of `T`s. Nothing runs until the stream is consumed, and a stream can be
 * consumed only once: every operator consumes its input and returns a new stream.
 * Streams are covariant: a `Stream<Dog>` is a `Stream<Animal>`.
 *
 * Create streams with {@link strop}; build one from a raw {@link Source} with `new Stream(source)`.
 *
 * @section Types
 */
export class Stream<T> implements AsyncIterable<T> {
  #source: Source<T> | undefined;
  #hub: Hub<T> | undefined;

  constructor(source: Source<T>) {
    this.#source = source;
  }

  /**
   * Take ownership of the underlying {@link Source}, consuming this stream. For writing custom
   * operators and sinks against the pull protocol.
   *
   * @section Advanced
   */
  toSource(): Source<T> {
    const source = this.#source;
    if (!source) {
      throw new Error(
        this.#hub
          ? 'Stream has been forked: consume it through fork() or observe()'
          : 'Stream has already been consumed',
      );
    }
    this.#source = undefined;
    return source;
  }

  /**
   * Cancel the stream and release its resources (closing files, aborting producers, ...),
   * if it has not been consumed yet. `using` calls this automatically.
   *
   * @section Consuming
   * @example
   * {
   *   using s = strop(async function* () { yield 1; }());
   *   // ... decide not to read it: the generator's `finally` runs when `s` goes out of scope
   * }
   */
  destroy(): void {
    const source = this.#source;
    this.#source = undefined;
    source?.cancel();
  }

  [Symbol.dispose](): void {
    this.destroy();
  }

  /** Same as {@link Stream.destroy}, for `await using`. */
  async [Symbol.asyncDispose](): Promise<void> {
    this.destroy();
  }

  /** Take the source for a consumer, honouring `options.signal`. */
  #run(options: RunOptions | undefined): Source<T> {
    const source = this.toSource();
    return options?.signal ? abortableSource(source, options.signal) : source;
  }

  // --- transforms -----------------------------------------------------------

  /**
   * Apply `f` to the whole stream and return its result. This is how reusable pipelines
   * and the curried operators compose.
   *
   * Or pass a Node Duplex/Transform stream (`zlib.createGzip()`, a CSV parser, ...): the
   * stream is written through it with backpressure, and you continue with its output. Node
   * streams are untyped, so pass `R` to say what it yields (default `Buffer | string`).
   * Errors on either side come out as errors.
   *
   * @section Transforms
   * @example
   * import zlib from 'node:zlib';
   *
   * const evensDoubled = (s: Stream<number>) => s.filter((x) => x % 2 === 0).map((x) => x * 2);
   * await strop([1, 2, 3, 4]).through(evensDoubled).toArray(); // => [4, 8]
   * await strop([1, 2, 3]).through(map((x: number) => x + 1)).toArray(); // => [2, 3, 4]
   *
   * const gzipped = strop(['hello ', 'world']).through(zlib.createGzip()); // Stream<Buffer | string>
   */
  through<R>(f: (stream: Stream<T>) => R): R;
  through<R = Buffer | string>(duplex: Duplex): Stream<R>;
  through<R>(target: ((stream: Stream<T>) => R) | Duplex): R | Stream<R> {
    if (typeof target === 'function') return target(this);
    if (!isNodeDuplex(target)) throw new TypeError('through() expects a function or a Node Duplex stream');
    return new Stream(readableSource<R>(throughDuplex(this, target)));
  }

  /**
   * Transform each value with `f`. If `f` throws, the error goes down the stream in place of
   * the value, and the stream continues.
   *
   * @section Transforms
   * @example
   * await strop([1, 2, 3]).map((x) => x * 10).toArray(); // => [10, 20, 30]
   */
  map<R>(f: (value: T) => R): Stream<R> {
    return new Stream(mapSource(this.toSource(), f));
  }

  /**
   * Keep the values for which `predicate` returns true. A type-guard predicate narrows the
   * stream's type.
   *
   * @section Transforms
   * @example
   * await strop([1, 2, 3, 4]).filter((x) => x % 2 === 0).toArray(); // => [2, 4]
   * const strings: Stream<string> = strop<string | number>(['a', 1]).filter((x) => typeof x === 'string');
   */
  filter<S extends T>(predicate: (value: T) => value is S): Stream<S>;
  filter(predicate: (value: T) => boolean): Stream<T>;
  filter(predicate: (value: T) => boolean): Stream<T> {
    return new Stream(filterSource(this.toSource(), predicate));
  }

  /**
   * The first `n` values, then the end. The source is cancelled as soon as the `n`th value
   * arrives, so it is safe on endless streams. Errors pass through and do not count.
   *
   * @section Transforms
   * @example
   * await strop([1, 2, 3, 4]).take(2).toArray(); // => [1, 2]
   */
  take(n: number): Stream<T> {
    return new Stream(takeSource(this.toSource(), count(n, 0)));
  }

  /**
   * Skip the first `n` values. Errors pass through and do not count.
   *
   * @section Transforms
   * @example
   * await strop([1, 2, 3, 4]).drop(2).toArray(); // => [3, 4]
   */
  drop(n: number): Stream<T> {
    return new Stream(dropSource(this.toSource(), count(n, 0)));
  }

  /**
   * Group values into arrays of `n`; the last may be shorter. Errors pass through as they come.
   *
   * @section Transforms
   * @example
   * await strop([1, 2, 3, 4, 5]).batch(2).toArray(); // => [[1, 2], [3, 4], [5]]
   */
  batch(n: number): Stream<T[]> {
    return new Stream(batchSource(this.toSource(), count(n, 1)));
  }

  /**
   * Emit `memo`, then the running accumulation of `f` after each value. Errors pass
   * through. If `f` throws, the error is emitted and the stream ends, since every later
   * accumulation would be wrong.
   *
   * @section Transforms
   * @example
   * await strop([1, 2, 3]).scan(0, (sum, x) => sum + x).toArray(); // => [0, 1, 3, 6]
   */
  scan<A>(memo: A, f: (acc: A, value: T) => A): Stream<A> {
    return new Stream(scanSource(this.toSource(), f, { value: memo }));
  }

  /**
   * Emit a single value: the final accumulation of `f` (`memo` for an empty stream). Errors
   * pass through. If `f` throws, the error is emitted and the stream ends without a result.
   *
   * @section Transforms
   * @example
   * await strop([1, 2, 3]).reduce(0, (sum, x) => sum + x).toPromise(); // => 6
   */
  reduce<A>(memo: A, f: (acc: A, value: T) => A): Stream<A> {
    return new Stream(reduceSource(this.toSource(), f, { value: memo }));
  }

  /**
   * Emit a single value: an array of every value.
   *
   * @section Transforms
   * @example
   * await strop([1, 2, 3]).collect().toArray(); // => [[1, 2, 3]]
   */
  collect(): Stream<T[]> {
    return this.reduce<T[]>([], (acc, value) => {
      acc.push(value);
      return acc;
    });
  }

  /**
   * Split text into pieces on `separator` (a string or RegExp), like
   * `String.prototype.split` across the whole stream: chunks are joined first, so a
   * separator can span chunks. Bytes (`Buffer`, `Uint8Array`) are decoded as UTF-8, also
   * when a character spans chunks.
   *
   * @section Transforms
   * @example
   * await strop(['a,b', ',c']).splitBy(',').toArray(); // => ['a', 'b', 'c']
   */
  splitBy(this: Stream<string | Uint8Array>, separator: string | RegExp): Stream<string> {
    return new Stream(splitSource(this.toSource(), separator));
  }

  /**
   * Split text into lines (on `\n` or `\r\n`), as {@link Stream.splitBy} does. A newline
   * at the very end does not produce a final empty line.
   *
   * @section Transforms
   * @example
   * import { createReadStream } from 'node:fs';
   *
   * for await (const line of strop(createReadStream('app.log')).split()) {
   *   console.log(line);
   * }
   */
  split(this: Stream<string | Uint8Array>): Stream<string> {
    return new Stream(splitSource(this.toSource(), /\r?\n/, true));
  }

  /**
   * Like {@link Stream.scan}, with the first value as the seed: emits it, then each running
   * accumulation. An empty stream emits nothing.
   *
   * @section Transforms
   * @example
   * await strop([1, 2, 3, 4]).scan1((a, b) => a + b).toArray(); // => [1, 3, 6, 10]
   */
  scan1(f: (acc: T, value: T) => T): Stream<T> {
    return new Stream(scanSource<T, T>(this.toSource(), f));
  }

  /**
   * Like {@link Stream.reduce}, with the first value as the seed. An empty stream emits nothing.
   *
   * @section Transforms
   * @example
   * await strop([3, 1, 4]).reduce1((a, b) => Math.max(a, b)).toPromise(); // => 4
   */
  reduce1(f: (acc: T, value: T) => T): Stream<T> {
    return new Stream(reduceSource<T, T>(this.toSource(), f));
  }

  /**
   * Call `f` with each value for its side effect (logging, metrics, ...), passing the
   * value on unchanged. If `f` throws, the error replaces the value.
   *
   * @section Transforms
   * @example
   * await strop([1, 2]).tap((x) => console.log('saw', x)).toArray(); // => [1, 2]
   */
  tap(f: (value: T) => unknown): Stream<T> {
    return this.map((value) => {
      f(value);
      return value;
    });
  }

  /**
   * The opposite of {@link Stream.filter}: drop the values for which `predicate` is true.
   * A type-guard predicate narrows the stream's type.
   *
   * @section Transforms
   * @example
   * await strop([1, 2, 3, 4]).reject((x) => x % 2 === 0).toArray(); // => [1, 3]
   * const numbers: Stream<number> = strop<string | number>(['a', 1]).reject((x) => typeof x === 'string');
   */
  reject<S extends T>(predicate: (value: T) => value is S): Stream<Exclude<T, S>>;
  reject(predicate: (value: T) => boolean): Stream<T>;
  reject(predicate: (value: T) => boolean): Stream<T> {
    return this.filter((value) => !predicate(value));
  }

  /**
   * Drop falsy values (`false`, `0`, `''`, `null`, `undefined`, `NaN`, `0n`).
   *
   * @section Transforms
   * @example
   * const s: Stream<string> = strop(['a', '', null, 'b']).compact();
   * await s.toArray(); // => ['a', 'b']
   */
  compact(): Stream<Exclude<T, Falsy>> {
    return this.filter(Boolean) as Stream<Exclude<T, Falsy>>;
  }

  /**
   * Each value's `key` property. A value that is not an object becomes an error.
   *
   * @section Transforms
   * @example
   * await strop([{ id: 1 }, { id: 2 }]).pluck('id').toArray(); // => [1, 2]
   */
  pluck<U, K extends keyof U>(this: Stream<U>, key: K): Stream<U[K]> {
    return this.map((value) => objectOf(value)[key]);
  }

  /**
   * Each value reduced to the given properties (those it has, own or inherited). A value
   * that is not an object becomes an error.
   *
   * @section Transforms
   * @example
   * await strop([{ id: 1, name: 'a', secret: 'x' }]).pick(['id', 'name']).toArray(); // => [{ id: 1, name: 'a' }]
   */
  pick<U, K extends keyof U>(this: Stream<U>, keys: readonly K[]): Stream<Pick<U, K>> {
    return this.map((value) => {
      const object = objectOf(value);
      const picked = {} as Pick<U, K>;
      for (const key of keys) if (key in (object as object)) picked[key] = object[key];
      return picked;
    });
  }

  /**
   * Each value reduced to the own enumerable properties for which `predicate(value, key)`
   * is true. A value that is not an object becomes an error.
   *
   * @section Transforms
   * @example
   * await strop([{ a: 1, _b: 2 }]).pickBy((_v, key) => !key.startsWith('_')).toArray(); // => [{ a: 1 }]
   */
  pickBy<U>(this: Stream<U>, predicate: (value: U[keyof U], key: keyof U & string) => boolean): Stream<Partial<U>> {
    return this.map((value) => {
      const picked: Partial<U> = {};
      for (const [key, v] of Object.entries(objectOf(value) as object)) {
        if (predicate(v as U[keyof U], key as keyof U & string)) picked[key as keyof U] = v as U[keyof U];
      }
      return picked;
    });
  }

  /**
   * Keep the values whose properties equal (`===`) every property of `props`.
   *
   * @section Transforms
   * @example
   * const users = strop([{ role: 'admin', name: 'a' }, { role: 'user', name: 'b' }]);
   * await users.where({ role: 'admin' }).toArray(); // => [{ role: 'admin', name: 'a' }]
   */
  where<U>(this: Stream<U>, props: Partial<U>): Stream<U> {
    const entries = Object.entries(props) as Array<[keyof U, unknown]>;
    return this.filter((value) => value != null && entries.every(([key, expected]) => value[key] === expected));
  }

  /**
   * The first value for which `predicate` is true, then the end (cancelling the source).
   * Emits nothing if no value matches.
   *
   * @section Transforms
   * @example
   * await strop([1, 5, 8, 12]).find((x) => x > 6).toPromise(); // => 8
   */
  find<S extends T>(predicate: (value: T) => value is S): Stream<S>;
  find(predicate: (value: T) => boolean): Stream<T>;
  find(predicate: (value: T) => boolean): Stream<T> {
    return this.filter(predicate).take(1);
  }

  /**
   * The first value matching `props` (see {@link Stream.where}), then the end.
   *
   * @section Transforms
   * @example
   * await strop([{ id: 1, ok: false }, { id: 2, ok: true }]).findWhere({ ok: true }).toPromise(); // => { id: 2, ok: true }
   */
  findWhere<U>(this: Stream<U>, props: Partial<U>): Stream<U> {
    return this.where(props).take(1);
  }

  /**
   * Values while `predicate` holds. The first value that fails it ends the stream (it is
   * not emitted) and cancels the source. A type-guard predicate narrows the stream's type.
   *
   * @section Transforms
   * @example
   * await strop([1, 2, 3, 1]).takeWhile((x) => x < 3).toArray(); // => [1, 2]
   */
  takeWhile<S extends T>(predicate: (value: T) => value is S): Stream<S>;
  takeWhile(predicate: (value: T) => boolean): Stream<T>;
  takeWhile(predicate: (value: T) => boolean): Stream<T> {
    return new Stream(takeWhileSource(this.toSource(), predicate));
  }

  /**
   * The values from index `start` up to (not including) `end`, like `Array.prototype.slice`
   * but with no negative indices. Errors pass through and are not counted.
   *
   * @section Transforms
   * @example
   * await strop(['a', 'b', 'c', 'd']).slice(1, 3).toArray(); // => ['b', 'c']
   */
  slice(start: number = 0, end: number = Infinity): Stream<T> {
    count(start, 0);
    if (end !== Infinity) count(end, 0);
    const dropped = this.drop(start);
    return end === Infinity ? dropped : dropped.take(Math.max(0, end - start));
  }

  /**
   * The first value, then the end. Same as `take(1)`.
   *
   * @section Transforms
   * @example
   * await strop([3, 2, 1]).head().toPromise(); // => 3
   */
  head(): Stream<T> {
    return this.take(1);
  }

  /**
   * The last value, emitted when the stream ends. An empty stream emits nothing.
   *
   * @section Transforms
   * @example
   * await strop([3, 2, 1]).last().toPromise(); // => 1
   */
  last(): Stream<T> {
    return new Stream(lastSource(this.toSource()));
  }

  /**
   * Emit `value` after the stream's last value (even if the stream is empty).
   *
   * @section Transforms
   * @example
   * await strop(['a', 'b']).append('end').toArray(); // => ['a', 'b', 'end']
   */
  append<U>(value: U): Stream<T | U> {
    return new Stream(sequenceSource(arraySource<Streamable<T | U>>([this as Stream<T | U>, [value]]), innerSource<T | U>));
  }

  /**
   * Emit `separator` between consecutive values.
   *
   * @section Transforms
   * @example
   * await strop(['a', 'b', 'c']).intersperse(',').toArray(); // => ['a', ',', 'b', ',', 'c']
   */
  intersperse<U>(separator: U): Stream<T | U> {
    return new Stream(intersperseSource(this.toSource(), separator));
  }

  /**
   * Drop repeated values, keeping the first of each (compared like `Set` does, so `NaN`
   * equals `NaN`). Remembers every distinct value seen.
   *
   * @section Transforms
   * @example
   * await strop([1, 2, 1, 3, 2]).uniq().toArray(); // => [1, 2, 3]
   */
  uniq(): Stream<T> {
    const seen = new Set<T>();
    return this.filter((value) => !seen.has(value) && Boolean(seen.add(value)));
  }

  /**
   * Drop values whose `key(value)` has been seen before, keeping the first of each.
   *
   * @section Transforms
   * @example
   * const users = strop([{ id: 1, v: 'a' }, { id: 1, v: 'b' }, { id: 2, v: 'c' }]);
   * await users.uniqBy((u) => u.id).pluck('v').toArray(); // => ['a', 'c']
   */
  uniqBy(key: (value: T) => unknown): Stream<T> {
    const seen = new Set<unknown>();
    return this.filter((value) => {
      const k = key(value);
      return !seen.has(k) && Boolean(seen.add(k));
    });
  }

  /**
   * Collect every value, then emit them sorted, as `Array.prototype.sort` would (so with
   * no `compare`, values are compared as strings).
   *
   * @section Transforms
   * @example
   * await strop([3, 1, 2]).sort((a, b) => a - b).toArray(); // => [1, 2, 3]
   */
  sort(compare?: (a: T, b: T) => number): Stream<T> {
    return this.collect().flatMap((values) => values.sort(compare));
  }

  /**
   * Collect every value, then emit them in ascending order of `key(value)`. Stable.
   *
   * @section Transforms
   * @example
   * await strop([{ n: 'b', age: 30 }, { n: 'a', age: 20 }]).sortBy((p) => p.age).pluck('n').toArray(); // => ['a', 'b']
   */
  sortBy(key: (value: T) => number | string | bigint): Stream<T> {
    return this.collect().flatMap((values) =>
      values
        .map((value) => ({ value, key: key(value) }))
        .sort((a, b) => (a.key < b.key ? -1 : a.key > b.key ? 1 : 0))
        .map((entry) => entry.value),
    );
  }

  /**
   * Collect every value into groups, keyed by `key(value)` or by a property name, and emit
   * one object of arrays when the stream ends (`{}` for an empty stream).
   *
   * @section Transforms
   * @example
   * const words = strop(['apple', 'avocado', 'banana']);
   * await words.group((w) => w.slice(0, 1)).toPromise(); // => { a: ['apple', 'avocado'], b: ['banana'] }
   *
   * const pets = strop([{ kind: 'cat', name: 'a' }, { kind: 'dog', name: 'b' }]);
   * await pets.group('kind').toPromise(); // => { cat: [{ kind: 'cat', name: 'a' }], dog: [{ kind: 'dog', name: 'b' }] }
   */
  group<U, P extends keyof U>(this: Stream<U>, property: P): Stream<Partial<Record<U[P] & PropertyKey, U[]>>>;
  group<K extends PropertyKey>(key: (value: T) => K): Stream<Partial<Record<K, T[]>>>;
  group(key: PropertyKey | ((value: T) => PropertyKey)): Stream<Partial<Record<PropertyKey, T[]>>> {
    const keyOf = typeof key === 'function' ? key : (value: T) => value[key as keyof T] as PropertyKey;
    return this.reduce<Partial<Record<PropertyKey, T[]>>>({}, (groups, value) => {
      const k = keyOf(value);
      (groups[k] ??= []).push(value);
      return groups;
    });
  }

  /**
   * The general-purpose operator, for writing your own. Each value, error and the end is
   * handed to a {@link Consumer} handler, which can push any number of outputs (now or later)
   * and then calls `ctl.next()` for the next item, or `ctl.end()` to finish.
   *
   * Errors are forwarded and the end ends the output unless you handle them.
   * TypeScript cannot infer `R` from `ctl.push` calls, so give it explicitly.
   *
   * @section Transforms
   * @example
   * // Emit each value and its running total, and stop at the first negative.
   * let total = 0;
   * const s = strop([1, 2, -1, 3]).consume<string>({
   *   value(x, ctl) {
   *     if (x < 0) return ctl.end();
   *     total += x;
   *     ctl.push(`${x} (total ${total})`);
   *     ctl.next();
   *   },
   * });
   * await s.toArray(); // => ['1 (total 1)', '2 (total 3)']
   */
  consume<R>(consumer: Consumer<T, R>): Stream<R> {
    return new Stream(consumeSource(this.toSource(), consumer));
  }

  // --- time -----------------------------------------------------------------

  /**
   * Group values into arrays of up to `n`, emitted when full or `ms` after their first
   * value arrived, whichever comes first. Errors pass through as they come.
   *
   * @section Time
   * @example
   * // Write to a database in batches of up to 100, but never hold a value more than 1s.
   * const insertMany = async (rows: string[]) => rows.length;
   * const events = strop(['a', 'b', 'c']);
   * await events.batchWithTimeOrCount(1000, 100).map(insertMany).parallel(2).toArray(); // => [3]
   */
  batchWithTimeOrCount(ms: number, n: number): Stream<T[]> {
    return new Stream(batchTimedSource(this.toSource(), duration(ms), count(n, 1)));
  }

  /**
   * At most `n` values in any `ms` window: a value beyond that is held until the window
   * opens (the source is not read meanwhile). Errors and the end pass through at once;
   * errors do not count.
   *
   * @section Time
   * @example
   * // At most 5 requests per second.
   * const fetchUser = async (id: number) => ({ id });
   * await strop([1, 2, 3]).ratelimit(5, 1000).map(fetchUser).parallel(5).toArray();
   */
  ratelimit(n: number, ms: number): Stream<T> {
    return new Stream(ratelimitSource(this.toSource(), count(n, 1), duration(ms)));
  }

  /**
   * Keep a value only if at least `ms` have passed since the last value kept; drop the
   * rest. The first value is always kept. Errors pass through.
   *
   * @section Time
   * @example
   * const clicks = strop<number>((ctl) => {
   *   for (let i = 0; i < 100; i++) ctl.push(i);
   *   ctl.end();
   * });
   * await clicks.throttle(1000).toArray(); // => [0]: the rest arrived within the same second
   */
  throttle(ms: number): Stream<T> {
    const wait = duration(ms);
    let last = -Infinity;
    return this.filter(() => {
      const now = performance.now();
      if (now - last < wait) return false;
      last = now;
      return true;
    });
  }

  /**
   * Emit a value only once `ms` have passed without a newer one, so a burst becomes its
   * last value. When the stream ends, the pending value is emitted at once. The source is
   * read continuously. Errors pass through at once.
   *
   * @section Time
   * @example
   * // Save a document 500ms after the last keystroke.
   * const saved = strop(['h', 'he', 'hel', 'hello']).debounce(500);
   * await saved.toArray(); // => ['hello']
   */
  debounce(ms: number): Stream<T> {
    return new Stream(debounceSource(this.toSource(), duration(ms)));
  }

  /**
   * Only the most recent value: the source is read continuously, and each read gets the
   * newest value not yet emitted, dropping the ones in between. For a slow consumer of a
   * fast source (e.g. rendering the latest state). Errors are kept and emitted first.
   *
   * @section Time
   * @example
   * const prices = strop<number>((ctl) => {
   *   let p = 100;
   *   const timer = setInterval(() => ctl.push(p++), 1);
   *   ctl.signal.addEventListener('abort', () => clearInterval(timer));
   * });
   * for await (const price of prices.latest().take(3)) {
   *   await new Promise((r) => setTimeout(r, 50)); // slow: skips the prices in between
   *   console.log(price);
   * }
   */
  latest(): Stream<T> {
    return new Stream(latestSource(this.toSource()));
  }

  // --- higher-order ---------------------------------------------------------

  /**
   * Map each value to a stream-like ({@link Streamable}: a stream, array, iterable, async
   * iterable or promise) and concatenate the results in order.
   *
   * @section Higher-order streams
   * @example
   * await strop([1, 2]).flatMap((x) => [x, x * 10]).toArray(); // => [1, 10, 2, 20]
   * await strop(['a', 'b']).flatMap(async (id) => id.toUpperCase()).toArray(); // => ['A', 'B']
   */
  flatMap<R>(f: (value: T) => Streamable<R>): Stream<R> {
    return this.map(f).sequence();
  }

  /**
   * Concatenate a stream of stream-likes, reading one at a time, in order.
   * Only callable on streams of {@link Streamable}s.
   *
   * @section Higher-order streams
   * @example
   * await strop([[1, 2], strop([3]), Promise.resolve(4)]).sequence().toArray(); // => [1, 2, 3, 4]
   */
  sequence<U>(this: Stream<Streamable<U>>): Stream<U> {
    return new Stream(sequenceSource(this.toSource(), innerSource<U>));
  }

  /**
   * Recursively flatten nested arrays and streams. The result type is the leaf type.
   *
   * @section Higher-order streams
   * @example
   * const s: Stream<number> = strop([1, [2, [3, strop([4])]]]).flatten();
   * await s.toArray(); // => [1, 2, 3, 4]
   */
  flatten(): Stream<Flattened<T>> {
    return new Stream(flattenSource<T, Flattened<T>>(this.toSource(), nestedSource));
  }

  /**
   * This stream's values, then `other`'s.
   *
   * @section Higher-order streams
   * @example
   * await strop([1, 2]).concat([3]).toArray(); // => [1, 2, 3]
   */
  concat(other: Streamable<T>): Stream<T> {
    const first = new Stream(this.toSource());
    return new Stream(sequenceSource(arraySource<Streamable<T>>([first, other]), innerSource<T>));
  }

  /**
   * Read every stream-like at once, emitting values as they arrive. Opens each inner
   * stream as the outer stream yields it; for large or endless outer streams use
   * {@link Stream.mergeWithLimit}.
   *
   * @section Higher-order streams
   * @example
   * const slow = strop([1]).flatMap((x) => new Promise<number>((r) => setTimeout(() => r(x), 20)));
   * const fast = strop([2]).flatMap((x) => new Promise<number>((r) => setTimeout(() => r(x), 5)));
   * await strop([slow, fast]).merge().toArray(); // => [2, 1]
   */
  merge<U>(this: Stream<Streamable<U>>): Stream<U> {
    return new Stream(concurrentSource(this.toSource(), Infinity, false, innerSource<U>));
  }

  /**
   * Like {@link Stream.merge}, but reading at most `n` stream-likes at a time.
   *
   * @section Higher-order streams
   * @example
   * const pages = strop(['/a', '/b', '/c']).map((url) => fetchAll(url));
   * await pages.mergeWithLimit(2).toArray(); // at most 2 fetches in flight
   *
   * async function* fetchAll(url: string) { yield url; }
   */
  mergeWithLimit<U>(this: Stream<Streamable<U>>, n: number): Stream<U> {
    return new Stream(concurrentSource(this.toSource(), count(n, 1), false, innerSource<U>));
  }

  /**
   * Read up to `n` stream-likes at a time, but emit their values in their original order,
   * as {@link Stream.sequence} would. The usual way to run async work with bounded
   * concurrency.
   *
   * @section Higher-order streams
   * @example
   * const fetchUser = async (id: number) => ({ id });
   * await strop([1, 2, 3]).map(fetchUser).parallel(2).toArray(); // => [{ id: 1 }, { id: 2 }, { id: 3 }]
   */
  parallel<U>(this: Stream<Streamable<U>>, n: number): Stream<U> {
    return new Stream(concurrentSource(this.toSource(), count(n, 1), true, innerSource<U>));
  }

  /**
   * This stream's values; but if it ends without emitting a single value, `alternative`'s
   * values instead. Pass a function to create the alternative only when it is needed.
   * Errors do not count as values.
   *
   * @section Higher-order streams
   * @example
   * await strop<number>([]).otherwise([0]).toArray(); // => [0]
   * await strop([1, 2]).otherwise(() => loadDefaults()).toArray(); // => [1, 2], loadDefaults never called
   *
   * async function loadDefaults() { return 0; }
   */
  otherwise<U>(alternative: Streamable<U> | (() => Streamable<U>)): Stream<T | U> {
    return new Stream(
      otherwiseSource<T | U>(this.toSource(), () =>
        innerSource<T | U>(typeof alternative === 'function' ? alternative() : alternative),
      ),
    );
  }

  /**
   * Pairs of this stream's values with `other`'s, in order, until either ends. Both are
   * read concurrently. Errors from either pass through.
   *
   * @section Higher-order streams
   * @example
   * await strop(['a', 'b', 'c']).zip([1, 2]).toArray(); // => [['a', 1], ['b', 2]]
   */
  zip<U>(other: Streamable<U>): Stream<[T, U]> {
    return new Stream(zipSource([this.toSource(), innerSource<U>(other)])) as Stream<[T, U]>;
  }

  /**
   * Tuples of the next value from each of a stream of stream-likes, until the shortest
   * ends. Reads the outer stream to its end first, so it must be finite.
   *
   * @section Higher-order streams
   * @example
   * await strop([[1, 2, 3], [4, 5, 6], [7, 8]]).zipAll().toArray(); // => [[1, 4, 7], [2, 5, 8]]
   */
  zipAll<U>(this: Stream<Streamable<U>>): Stream<U[]> {
    return this.collect().flatMap((inners) => new Stream(zipSource(inners.map((s) => innerSource<U>(s)))) as Stream<U[]>);
  }

  /**
   * Keep the values for which `predicate` resolves truthy: the predicate returns a
   * stream-like (typically a promise), and its first value decides. Values are checked one
   * at a time, in order; for concurrency, see {@link Stream.parallel}.
   *
   * @section Higher-order streams
   * @example
   * const exists = async (id: number) => id % 2 === 0; // e.g. a database lookup
   * await strop([1, 2, 3, 4]).flatFilter(exists).toArray(); // => [2, 4]
   */
  flatFilter(predicate: (value: T) => Streamable<unknown>): Stream<T> {
    // The first item of the predicate's result decides: a value keeps or drops, an error is
    // reported (once), and an empty result is an error.
    return this.flatMap((value) =>
      new Stream(innerSource<unknown>(predicate(value))).consume<T>({
        value(keep, ctl) {
          if (keep) ctl.push(value);
          ctl.end();
        },
        error(error, ctl) {
          ctl.error(error);
          ctl.end();
        },
        end(ctl) {
          ctl.error(new Error('The stream returned by the predicate was empty'));
          ctl.end();
        },
      }),
    );
  }

  // --- forking --------------------------------------------------------------

  /**
   * A new stream with every value of this one. Fork as many times as you like; this
   * stream itself can then only be consumed through its forks and observers.
   *
   * Forks share backpressure: the source advances only once every fork has asked for
   * its next value, so the slowest fork sets the pace and an unconsumed fork stalls the
   * others. Consume forks concurrently (e.g. with `Promise.all`), not one after another.
   * Cancelling every fork cancels the source. Forks made in the same synchronous block
   * see every value; a fork made after values have started flowing sees only later ones.
   *
   * @section Forking
   * @example
   * const numbers = strop([1, 2, 3]);
   * const doubled = numbers.fork().map((x) => x * 2);
   * const total = numbers.fork().reduce(0, (a, x) => a + x);
   * await Promise.all([doubled.toArray(), total.toPromise()]); // => [[2, 4, 6], 6]
   */
  fork(): Stream<T> {
    this.#hub ??= new Hub(this.toSource());
    return new Stream(this.#hub.fork());
  }

  /**
   * A new stream that receives a copy of every value, without holding the source back:
   * values are buffered until the observer reads them. Observers do not pull values
   * themselves; the source is driven by its forks (call {@link Stream.fork} too).
   * When every fork is cancelled, observers end.
   *
   * @section Forking
   * @example
   * const events = strop(['login', 'click', 'logout']);
   * const audit = events.observe();
   * const clicks = events.fork().filter((e) => e === 'click');
   * await Promise.all([clicks.toArray(), audit.toArray()]); // => [['click'], ['login', 'click', 'logout']]
   */
  observe(): Stream<T> {
    this.#hub ??= new Hub(this.toSource());
    return new Stream(this.#hub.observe());
  }

  // --- errors ---------------------------------------------------------------

  /**
   * Handle every error. The handler's return value replaces the error (its type is added to
   * the stream's); returning nothing drops the error; throwing raises a new error in its place.
   *
   * @section Errors
   * @example
   * const parsed = strop(['1', 'x', '3']).map((s) => {
   *   const n = Number(s);
   *   if (Number.isNaN(n)) throw new Error(`not a number: ${s}`);
   *   return n;
   * });
   * await parsed.errors(() => 0).toArray(); // => [1, 0, 3]
   *
   * const logged = strop(Promise.reject(new Error('boom'))).errors((e) => {
   *   console.warn(e.message); // dropped: the stream's type is unchanged
   * });
   * await logged.toArray(); // => []
   */
  errors<U = never>(handler: (error: Error) => U | undefined | void): Stream<T | Replaced<U>> {
    return new Stream(errorsSource(this.toSource(), () => true, handler)) as Stream<T | Replaced<U>>;
  }

  /**
   * Like {@link Stream.errors}, but only for errors that are instances of `type`, which
   * the handler receives narrowed. Other errors pass through.
   *
   * @section Errors
   * @example
   * class NotFound extends Error {}
   * const s = strop([1, 2]).map((id) => {
   *   if (id === 2) throw new NotFound(`no user ${id}`);
   *   return { id };
   * });
   * await s.catch(NotFound, () => null).toArray(); // => [{ id: 1 }, null]
   */
  catch<C extends Error, U = never>(type: ErrorClass<C>, handler: (error: C) => U | undefined | void): Stream<T | Replaced<U>> {
    return new Stream(
      errorsSource(this.toSource(), (e) => e instanceof type, handler as (error: Error) => U | undefined | void),
    ) as Stream<T | Replaced<U>>;
  }

  /**
   * Values until the first error, which is emitted, and then the stream ends (cancelling
   * the source). Use it when one failure should stop everything.
   *
   * @section Errors
   * @example
   * const s = strop([1, 2, 3]).map((x) => {
   *   if (x === 2) throw new Error('two');
   *   return x;
   * });
   * await s.stopOnError().errors(() => -1).toArray(); // => [1, -1]
   */
  stopOnError(): Stream<T> {
    return new Stream(stopOnErrorSource(this.toSource()));
  }

  /**
   * Map with `f`, capturing a throw as an `Err` {@link Result} value instead of an error.
   * Use this when failures are expected and you want to handle them as data.
   *
   * @section Errors
   * @example
   * const results = await strop(['1', '{']).attempt((s) => JSON.parse(s) as unknown).toArray();
   * results.map((r) => r.ok); // => [true, false]
   */
  attempt<R>(f: (value: T) => R): Stream<Result<R, Error>> {
    return new Stream(
      mapSource(this.toSource(), (value): Result<R, Error> => {
        try {
          return ok(f(value));
        } catch (e) {
          return err(toError(e));
        }
      }),
    );
  }

  /**
   * Turn `Ok` {@link Result}s into values and `Err`s into errors (non-`Error` errors are
   * wrapped, keeping the original as `cause`). Only callable on streams of `Result`s.
   *
   * @section Errors
   * @example
   * await strop([ok(1), err('nope'), ok(3)])
   *   .unwrap()
   *   .errors(() => -1)
   *   .toArray(); // => [1, -1, 3]
   */
  unwrap<U, E>(this: Stream<Result<U, E>>): Stream<U> {
    return new Stream(
      mapSource(this.toSource(), (result) => {
        if (result.ok) return result.value;
        throw result.error;
      }),
    );
  }

  // --- consumers ------------------------------------------------------------

  /**
   * Run the stream, calling `f` with each value. If `f` returns a promise, the next value is
   * read only once it settles, so slow async work applies backpressure. Resolves when the
   * stream ends; rejects (and cancels the stream) on the first error, or if `f` throws.
   * Aborting `options.signal` also rejects, once any `f` in progress has settled.
   *
   * @section Consuming
   * @example
   * const save = async (row: { id: number }) => {
   *   console.log('saving', row.id); // e.g. write to a database
   * };
   * await strop([{ id: 1 }, { id: 2 }]).each(save);
   */
  async each(f: (value: T) => unknown, options?: RunOptions): Promise<void> {
    const source = this.#run(options);
    try {
      for (;;) {
        const item = await settled(source.pull());
        if (item === END) return;
        if (item instanceof Fault) throw item.error;
        const result = f(item as T);
        if (isThenable(result)) await result;
      }
    } catch (error) {
      source.cancel(); // only reachable before the end
      throw error;
    }
  }

  /**
   * Run the stream to its end, ignoring its values. Resolves when it ends; rejects (and
   * cancels the stream) on the first error.
   *
   * @section Consuming
   * @example
   * await strop(['a.txt', 'b.txt']).map(async (path) => console.log('processing', path)).parallel(2).done();
   */
  done(options?: RunOptions): Promise<void> {
    return consume(this.toSource(), () => {}, () => undefined, options?.signal);
  }

  /**
   * A Node `Readable` over this stream, for APIs that need one. Object mode by default;
   * pass `{ objectMode: false }` for a byte stream of `Buffer`s or strings. An error in the
   * stream destroys the Readable with that error.
   *
   * @section Consuming
   * @example
   * import { Readable } from 'node:stream';
   *
   * const csv: Readable = strop(['a,b\n', '1,2\n']).toNodeStream({ objectMode: false });
   */
  toNodeStream(options?: ReadableOptions): Readable {
    return toReadable(this, options);
  }

  /**
   * A web `ReadableStream` over this stream, for `fetch` bodies, `Response`, and other web
   * APIs. Cancelling the web stream cancels this one; an error errors it.
   *
   * @section Consuming
   * @example
   * const body = strop(['{"a":1}\n', '{"a":2}\n']).toWebStream();
   * const response = new Response(body.pipeThrough(new TextEncoderStream()));
   */
  toWebStream(): ReadableStream<T> {
    return ReadableStream.from(this);
  }

  /**
   * Write every value to a Node `Writable` (a file, an HTTP response, `process.stdout`,
   * ...), honouring its backpressure. Resolves once the destination has finished; rejects
   * on an error in either, and destroys both. Pass `{ end: false }` to leave the
   * destination open.
   *
   * @section Consuming
   * @example
   * import { createWriteStream } from 'node:fs';
   *
   * await strop(['a', 'b', 'c']).map((line) => `${line}\n`).pipe(createWriteStream('out.txt'));
   */
  pipe(destination: Writable, options: RunOptions & { end?: boolean } = {}): Promise<void> {
    return pipeTo(this.#run(options), destination, options.end ?? true);
  }

  /**
   * Run the stream and resolve with every value. Rejects on the first error, cancelling
   * the stream.
   *
   * Every consumer takes `{ signal }` ({@link RunOptions}) to cancel the run from outside.
   *
   * @section Consuming
   * @example
   * await strop([1, 2, 3]).toArray(); // => [1, 2, 3]
   *
   * // Give up after 5 seconds: the stream is cancelled and this rejects with a TimeoutError.
   * await strop([1, 2, 3]).toArray({ signal: AbortSignal.timeout(5000) });
   */
  toArray(options?: RunOptions): Promise<T[]> {
    const values: T[] = [];
    return consume(this.toSource(), (value) => void values.push(value), () => values, options?.signal);
  }

  /**
   * Run the stream and resolve with its only value, or `undefined` if it is empty. Rejects
   * on an error, or if there is more than one value.
   *
   * @section Consuming
   * @example
   * await strop([1, 2, 3]).reduce(0, (a, b) => a + b).toPromise(); // => 6
   */
  toPromise(options?: RunOptions): Promise<T | undefined> {
    let result: T | undefined;
    let seen = false;
    return consume(
      this.toSource(),
      (value) => {
        if (seen) throw new Error('toPromise() called on a stream with more than one value');
        seen = true;
        result = value;
      },
      () => result,
      options?.signal,
    );
  }

  /**
   * Streams are async iterables. An error ends iteration by throwing; breaking out of the
   * loop cancels the stream.
   *
   * @section Consuming
   * @example
   * for await (const line of strop(['a', 'b'])) {
   *   console.log(line);
   * }
   */
  [Symbol.asyncIterator](): AsyncIterator<T> {
    return this.values();
  }

  /**
   * An async iterator over the stream, like `for await` uses, with {@link RunOptions}:
   * aborting `options.signal` cancels the stream and makes the waiting `next()` reject
   * with the reason. Calling `return()` while a `next()` waits cancels the stream and
   * settles that `next()` as done.
   *
   * @section Consuming
   * @example
   * for await (const x of strop([1, 2, 3]).values({ signal: AbortSignal.timeout(5000) })) {
   *   console.log(x);
   * }
   */
  values(options?: RunOptions): AsyncIterableIterator<T> {
    const source = this.#run(options);
    let done = false;
    let abandon: (() => void) | undefined; // settles a waiting next() as done
    const finish = (): IteratorResult<T> => {
      done = true;
      return { done: true, value: undefined };
    };
    return {
      async next() {
        if (done) return finish();
        let item = source.pull();
        if (item instanceof Pending) {
          const pending = item;
          item = await new Promise<Item<T>>((resolve) => {
            abandon = () => resolve(END);
            whenSettled(pending, resolve);
          });
          abandon = undefined;
        }
        if (done || item === END) return finish();
        if (item instanceof Fault) {
          finish();
          source.cancel();
          throw item.error;
        }
        return { done: false, value: item as T };
      },
      async return() {
        if (!done) source.cancel();
        const result = finish();
        abandon?.();
        return result;
      },
      [Symbol.asyncIterator]() {
        return this;
      },
    };
  }
}

/** Values `compact` removes. */
type Falsy = false | 0 | 0n | '' | null | undefined;

/** For property operators: the value as an object, or a TypeError naming what it was. */
function objectOf<T>(value: T): T {
  if ((typeof value !== 'object' && typeof value !== 'function') || value === null) {
    throw new TypeError(`Expected an object, got ${value === null ? 'null' : typeof value}`);
  }
  return value;
}

/** Validate a duration in milliseconds eagerly. */
function duration(ms: number): number {
  if (!Number.isFinite(ms) || ms < 0) throw new RangeError(`Expected a duration in ms >= 0, got ${ms}`);
  return ms;
}

/** Validate an operator's count argument eagerly, where the mistake was made. */
function count(n: number, min: number): number {
  if (!Number.isInteger(n) || n < min) throw new RangeError(`Expected an integer >= ${min}, got ${n}`);
  return n;
}

/** Run `source` to completion, feeding values to `onValue`. Errors (including from `onValue`) reject and cancel. */
function consume<T, R>(
  source: Source<T>,
  onValue: (value: T) => void,
  onEnd: () => R,
  signal: AbortSignal | undefined,
): Promise<R> {
  const { promise, resolve, reject } = Promise.withResolvers<R>();
  let finished = false;
  const onAbort = () => fail(toError(signal?.reason));
  const finish = () => {
    finished = true;
    signal?.removeEventListener('abort', onAbort);
  };
  const fail = (error: unknown) => {
    finish();
    source.cancel();
    reject(error);
    return false;
  };
  if (signal?.aborted) {
    onAbort();
    return promise;
  }
  signal?.addEventListener('abort', onAbort, { once: true });
  const onItem = (item: Item<T>): boolean => {
    if (finished) return false; // aborted while waiting
    if (item === END) {
      finish();
      resolve(onEnd());
      return false;
    }
    if (item instanceof Fault) return fail(item.error);
    try {
      onValue(item as T);
      return true;
    } catch (e) {
      return fail(e);
    }
  };
  drain(source, onItem);
  return promise;
}

/**
 * Create a stream from:
 *
 * - an array, or any iterable (including a generator object), read lazily;
 * - an async iterable (an async generator object, ...), read on demand;
 * - a promise, which becomes a stream of its one value;
 * - a Node `Readable`, read with backpressure. Chunks are `Buffer`/`string` unless it is
 *   in object mode: pass `T` to say what it yields;
 * - a {@link Producer} function, for anything else (callbacks, events, ...);
 * - a stream, which is returned as is.
 *
 * Strings are not accepted, so they are never silently split into characters.
 *
 * @section Creating streams
 * @example
 * import fs from 'node:fs';
 *
 * strop([1, 2, 3]);
 * strop(new Set(['a', 'b']));
 * strop(async function* () { yield 1; }());
 * strop(Promise.resolve(42));
 * strop(fs.createReadStream('data.csv')); // Stream<Buffer | string>
 * strop<number>((ctl) => {
 *   ctl.push(1);
 *   ctl.end();
 * });
 */
export function strop<T>(source: Stream<T>): Stream<T>;
export function strop<T = Buffer | string>(source: Readable): Stream<T>;
export function strop<T>(source: (Iterable<T> | AsyncIterable<T>) & NotString): Stream<T>;
export function strop<T>(source: PromiseLike<T>): Stream<T>;
export function strop<T>(source: Producer<T>): Stream<T>;
export function strop<T>(
  source: Stream<T> | Readable | Iterable<T> | AsyncIterable<T> | PromiseLike<T> | Producer<T>,
): Stream<T> {
  if (source instanceof Stream) return source;
  if (typeof source === 'function') return new Stream(producerSource(source));
  const from = sourceFrom<T>(source);
  if (!from) throw new TypeError(`Cannot create a stream from ${describeType(source)}`);
  return new Stream(from);
}

/** The source behind a stream-like value, or undefined if it is not one. Strings are not stream-like. */
function sourceFrom<T>(value: unknown): Source<T> | undefined {
  if (typeof value !== 'object' || value === null) return undefined;
  if (value instanceof Stream) return value.toSource();
  if (Array.isArray(value)) return arraySource(value as T[]);
  if (isThenable(value)) return promiseSource(value as PromiseLike<T>);
  if (isNodeReadable(value)) return readableSource<T>(value);
  if (Symbol.asyncIterator in value) return asyncIterableSource(value as AsyncIterable<T>);
  if (Symbol.iterator in value) return iterableSource(value as Iterable<T>);
  return undefined;
}

/** For higher-order operators: a value that is not stream-like becomes an error in the output. */
function innerSource<U>(value: unknown): Source<U> {
  return (
    sourceFrom<U>(value) ??
    errorSource(new TypeError(`Expected a stream, iterable, async iterable or promise; got ${describeType(value)}`))
  );
}

/** For `flatten`: only arrays and streams are nested; everything else is a leaf. */
function nestedSource(value: unknown): Source<unknown> | undefined {
  if (value instanceof Stream) return value.toSource();
  if (Array.isArray(value)) return arraySource(value);
  return undefined;
}

function describeType(value: unknown): string {
  return typeof value === 'object' ? Object.prototype.toString.call(value) : typeof value;
}

/** The settled item behind `item` (a promise only if it had to wait). */
function settled<T>(item: Pulled<T>): Item<T> | Promise<Item<T>> {
  return item instanceof Pending ? new Promise((resolve) => whenSettled(item, resolve)) : item;
}

/**
 * Whether `value` is a strop {@link Stream}.
 *
 * @section Types
 * @example
 * isStream(strop([1])); // => true
 * isStream([1]); // => false
 */
export function isStream(value: unknown): value is Stream<unknown> {
  return value instanceof Stream;
}

function isThenable(value: unknown): value is PromiseLike<unknown> {
  return value != null && typeof (value as { then?: unknown }).then === 'function';
}
