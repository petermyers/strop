/**
 * Curried operators: each returns a function from stream to stream, for use with
 * `stream.through(...)`, e.g. `s.through(map((x) => x + 1))`. Each one is listed in the
 * docs next to its method.
 */
import type { Consumer } from './ops/consume.ts';
import type { Result } from './result.ts';
import type { ErrorClass, Flattened, Replaced, Stream, Streamable } from './stream.ts';

/**
 * A function from stream to stream: what the curried operators return, and what
 * {@link Stream.through} applies. Compose your own the same way.
 *
 * @section Types
 */
export type Transform<A, B> = (stream: Stream<A>) => Stream<B>;

export function map<T, R>(f: (value: T) => R): Transform<T, R> {
  return (s) => s.map(f);
}

export function filter<T, S extends T>(predicate: (value: T) => value is S): Transform<T, S>;
export function filter<T>(predicate: (value: T) => boolean): Transform<T, T>;
export function filter<T>(predicate: (value: T) => boolean): Transform<T, T> {
  return (s) => s.filter(predicate);
}

export function errors<T, U = never>(handler: (error: Error) => U | undefined | void): Transform<T, T | Replaced<U>> {
  return (s) => s.errors(handler);
}

export function catchError<T, C extends Error, U = never>(
  type: ErrorClass<C>,
  handler: (error: C) => U | undefined | void,
): Transform<T, T | Replaced<U>> {
  return (s) => s.catch(type, handler);
}

export function attempt<T, R>(f: (value: T) => R): Transform<T, Result<R, Error>> {
  return (s) => s.attempt(f);
}

export function unwrap<U, E>(): Transform<Result<U, E>, U> {
  return (s) => s.unwrap();
}

export function take<T>(n: number): Transform<T, T> {
  return (s) => s.take(n);
}

export function drop<T>(n: number): Transform<T, T> {
  return (s) => s.drop(n);
}

export function batch<T>(n: number): Transform<T, T[]> {
  return (s) => s.batch(n);
}

export function scan<T, A>(memo: A, f: (acc: A, value: T) => A): Transform<T, A> {
  return (s) => s.scan(memo, f);
}

export function reduce<T, A>(memo: A, f: (acc: A, value: T) => A): Transform<T, A> {
  return (s) => s.reduce(memo, f);
}

export function collect<T>(): Transform<T, T[]> {
  return (s) => s.collect();
}

export function consume<T, R>(consumer: Consumer<T, R>): Transform<T, R> {
  return (s) => s.consume(consumer);
}

export function flatMap<T, R>(f: (value: T) => Streamable<R>): Transform<T, R> {
  return (s) => s.flatMap(f);
}

export function sequence<U>(): Transform<Streamable<U>, U> {
  return (s) => s.sequence();
}

export function flatten<T>(): Transform<T, Flattened<T>> {
  return (s) => s.flatten();
}

export function concat<T>(other: Streamable<T>): Transform<T, T> {
  return (s) => s.concat(other);
}

export function merge<U>(): Transform<Streamable<U>, U> {
  return (s) => s.merge();
}

export function mergeWithLimit<U>(n: number): Transform<Streamable<U>, U> {
  return (s) => s.mergeWithLimit(n);
}

export function parallel<U>(n: number): Transform<Streamable<U>, U> {
  return (s) => s.parallel(n);
}

/**
 * Compose transforms into one, left to right: `pipeline(f, g)` is `(s) => g(f(s))`.
 * Types flow from each step to the next, so only the first step needs its input type.
 * Apply the result with {@link Stream.through}.
 *
 * @section Transforms
 * @example
 * const cleanIds = pipeline(
 *   map((s: string) => s.trim()),
 *   filter((s) => s.length > 0),
 *   map((s) => Number(s)),
 * ); // Transform<string, number>
 * await strop([' 1', '', '2 ']).through(cleanIds).toArray(); // => [1, 2]
 */
export function pipeline<A, B>(t1: Transform<A, B>): Transform<A, B>;
export function pipeline<A, B, C>(t1: Transform<A, B>, t2: Transform<B, C>): Transform<A, C>;
export function pipeline<A, B, C, D>(t1: Transform<A, B>, t2: Transform<B, C>, t3: Transform<C, D>): Transform<A, D>;
export function pipeline<A, B, C, D, E>(t1: Transform<A, B>, t2: Transform<B, C>, t3: Transform<C, D>, t4: Transform<D, E>): Transform<A, E>;
export function pipeline<A, B, C, D, E, F>(t1: Transform<A, B>, t2: Transform<B, C>, t3: Transform<C, D>, t4: Transform<D, E>, t5: Transform<E, F>): Transform<A, F>;
export function pipeline<A, B, C, D, E, F, G>(t1: Transform<A, B>, t2: Transform<B, C>, t3: Transform<C, D>, t4: Transform<D, E>, t5: Transform<E, F>, t6: Transform<F, G>): Transform<A, G>;
export function pipeline<A, B, C, D, E, F, G, H>(t1: Transform<A, B>, t2: Transform<B, C>, t3: Transform<C, D>, t4: Transform<D, E>, t5: Transform<E, F>, t6: Transform<F, G>, t7: Transform<G, H>): Transform<A, H>;
export function pipeline<A, B, C, D, E, F, G, H, I>(t1: Transform<A, B>, t2: Transform<B, C>, t3: Transform<C, D>, t4: Transform<D, E>, t5: Transform<E, F>, t6: Transform<F, G>, t7: Transform<G, H>, t8: Transform<H, I>): Transform<A, I>;
export function pipeline<A, B, C, D, E, F, G, H, I, J>(t1: Transform<A, B>, t2: Transform<B, C>, t3: Transform<C, D>, t4: Transform<D, E>, t5: Transform<E, F>, t6: Transform<F, G>, t7: Transform<G, H>, t8: Transform<H, I>, t9: Transform<I, J>): Transform<A, J>;
export function pipeline<A, B, C, D, E, F, G, H, I, J, K>(t1: Transform<A, B>, t2: Transform<B, C>, t3: Transform<C, D>, t4: Transform<D, E>, t5: Transform<E, F>, t6: Transform<F, G>, t7: Transform<G, H>, t8: Transform<H, I>, t9: Transform<I, J>, t10: Transform<J, K>): Transform<A, K>;
export function pipeline(...transforms: Array<Transform<unknown, unknown>>): Transform<unknown, unknown> {
  return (stream) => transforms.reduce((s, t) => t(s), stream);
}

export function tap<T>(f: (value: T) => unknown): Transform<T, T> {
  return (s) => s.tap(f);
}

export function reject<T, S extends T>(predicate: (value: T) => value is S): Transform<T, Exclude<T, S>>;
export function reject<T>(predicate: (value: T) => boolean): Transform<T, T>;
export function reject<T>(predicate: (value: T) => boolean): Transform<T, T> {
  return (s) => s.reject(predicate);
}

export function compact<T>(): Transform<T, Exclude<T, false | 0 | 0n | '' | null | undefined>> {
  return (s) => s.compact();
}

export function pluck<T, K extends keyof T>(key: K): Transform<T, T[K]> {
  return (s) => s.pluck(key);
}

export function pick<T, K extends keyof T>(keys: readonly K[]): Transform<T, Pick<T, K>> {
  return (s) => s.pick(keys);
}

export function pickBy<T>(predicate: (value: T[keyof T], key: keyof T & string) => boolean): Transform<T, Partial<T>> {
  return (s) => s.pickBy(predicate);
}

export function where<T>(props: Partial<T>): Transform<T, T> {
  return (s) => s.where(props);
}

export function find<T, S extends T>(predicate: (value: T) => value is S): Transform<T, S>;
export function find<T>(predicate: (value: T) => boolean): Transform<T, T>;
export function find<T>(predicate: (value: T) => boolean): Transform<T, T> {
  return (s) => s.find(predicate);
}

export function findWhere<T>(props: Partial<T>): Transform<T, T> {
  return (s) => s.findWhere(props);
}

export function takeWhile<T, S extends T>(predicate: (value: T) => value is S): Transform<T, S>;
export function takeWhile<T>(predicate: (value: T) => boolean): Transform<T, T>;
export function takeWhile<T>(predicate: (value: T) => boolean): Transform<T, T> {
  return (s) => s.takeWhile(predicate);
}

export function slice<T>(start?: number, end?: number): Transform<T, T> {
  return (s) => s.slice(start, end);
}

export function head<T>(): Transform<T, T> {
  return (s) => s.head();
}

export function last<T>(): Transform<T, T> {
  return (s) => s.last();
}

export function scan1<T>(f: (acc: T, value: T) => T): Transform<T, T> {
  return (s) => s.scan1(f);
}

export function reduce1<T>(f: (acc: T, value: T) => T): Transform<T, T> {
  return (s) => s.reduce1(f);
}

export function append<T, U>(value: U): Transform<T, T | U> {
  return (s) => s.append(value);
}

export function intersperse<T, U>(separator: U): Transform<T, T | U> {
  return (s) => s.intersperse(separator);
}

export function uniq<T>(): Transform<T, T> {
  return (s) => s.uniq();
}

export function uniqBy<T>(key: (value: T) => unknown): Transform<T, T> {
  return (s) => s.uniqBy(key);
}

export function sort<T>(compare?: (a: T, b: T) => number): Transform<T, T> {
  return (s) => s.sort(compare);
}

export function sortBy<T>(key: (value: T) => number | string | bigint): Transform<T, T> {
  return (s) => s.sortBy(key);
}

export function group<T, K extends PropertyKey>(key: (value: T) => K): Transform<T, Partial<Record<K, T[]>>> {
  return (s) => s.group(key);
}

export function stopOnError<T>(): Transform<T, T> {
  return (s) => s.stopOnError();
}

export function otherwise<T, U>(alternative: Streamable<U> | (() => Streamable<U>)): Transform<T, T | U> {
  return (s) => s.otherwise(alternative);
}

export function zip<T, U>(other: Streamable<U>): Transform<T, [T, U]> {
  return (s) => s.zip(other);
}

export function zipAll<U>(): Transform<Streamable<U>, U[]> {
  return (s) => s.zipAll();
}

export function flatFilter<T>(predicate: (value: T) => Streamable<unknown>): Transform<T, T> {
  return (s) => s.flatFilter(predicate);
}

export function splitBy(separator: string | RegExp): Transform<string | Uint8Array, string> {
  return (s) => s.splitBy(separator);
}

export function split(): Transform<string | Uint8Array, string> {
  return (s) => s.split();
}

export function batchWithTimeOrCount<T>(ms: number, n: number): Transform<T, T[]> {
  return (s) => s.batchWithTimeOrCount(ms, n);
}

export function ratelimit<T>(n: number, ms: number): Transform<T, T> {
  return (s) => s.ratelimit(n, ms);
}

export function throttle<T>(ms: number): Transform<T, T> {
  return (s) => s.throttle(ms);
}

export function debounce<T>(ms: number): Transform<T, T> {
  return (s) => s.debounce(ms);
}

export function latest<T>(): Transform<T, T> {
  return (s) => s.latest();
}
