import { END, Fault, Pending, chain, fault, isSignal, type Item, type Pulled, type Source } from '../core/pull.ts';

const SKIP: unique symbol = Symbol('strop.skip');

/** Transform each value with `f`. A throw becomes an in-band error. */
export function mapSource<T, R>(up: Source<T>, f: (value: T) => R): Source<R> {
  const step = (item: Item<T>): Item<R> => {
    if (isSignal(item)) return item;
    try {
      return f(item as T);
    } catch (e) {
      return fault(e);
    }
  };
  return {
    pull() {
      const item = up.pull();
      return item instanceof Pending ? chain(item, step) : step(item);
    },
    cancel: () => up.cancel(),
  };
}

/**
 * Shared shape for operators that drop some items: `step` returns the item to emit,
 * or `SKIP` to pull the next one. Loops instead of recursing on long synchronous runs.
 */
function skipping<T, R>(up: Source<T>, step: (item: Item<T>) => Item<R> | typeof SKIP): Source<R> {
  const source: Source<R> = {
    pull(): Pulled<R> {
      for (;;) {
        const item = up.pull();
        if (item instanceof Pending) {
          return chain(item, (settled) => {
            const out = step(settled);
            return out === SKIP ? source.pull() : out;
          });
        }
        const out = step(item);
        if (out !== SKIP) return out;
      }
    },
    cancel: () => up.cancel(),
  };
  return source;
}

export function filterSource<T>(up: Source<T>, predicate: (value: T) => boolean): Source<T> {
  return skipping(up, (item) => {
    if (isSignal(item)) return item;
    try {
      return predicate(item as T) ? item : SKIP;
    } catch (e) {
      return fault(e);
    }
  });
}

/**
 * Hand matching errors to `handler`. Whatever it returns replaces the error;
 * returning `undefined` (or nothing) drops it; throwing raises a new error.
 * Non-matching errors pass through.
 */
export function errorsSource<T, U>(
  up: Source<T>,
  matches: (error: Error) => boolean,
  handler: (error: Error) => U | undefined | void,
): Source<T | U> {
  return skipping<T, T | U>(up, (item) => {
    if (!(item instanceof Fault) || !matches(item.error)) return item;
    try {
      const replacement = handler(item.error);
      return replacement === undefined ? SKIP : (replacement as U);
    } catch (e) {
      return fault(e);
    }
  });
}

/** The first `n` values. Errors pass through and do not count. Cancels upstream once done. */
export function takeSource<T>(up: Source<T>, n: number): Source<T> {
  let left = n;
  let done = false;
  const stop = () => {
    if (done) return;
    done = true;
    up.cancel();
  };
  const step = (item: Item<T>): Item<T> => {
    if (item === END) {
      done = true;
      return END;
    }
    if (item instanceof Fault) return item;
    if (--left === 0) stop();
    return item;
  };
  return {
    pull() {
      if (left <= 0) {
        stop();
        return END;
      }
      const item = up.pull();
      return item instanceof Pending ? chain(item, step) : step(item);
    },
    cancel: stop,
  };
}

/** Skip the first `n` values. Errors pass through and do not count. */
export function dropSource<T>(up: Source<T>, n: number): Source<T> {
  let left = n;
  return skipping(up, (item) => (left > 0 && !isSignal(item) ? (left--, SKIP) : item));
}

/**
 * The running accumulation of `f`. With a `seed`, emits it first and accumulates from it
 * (`scan`); without, the first value is the seed (`scan1`). If `f` throws, the error is
 * emitted and the stream ends: later accumulations would silently be wrong.
 */
export function scanSource<T, A>(up: Source<T>, f: (acc: A, value: T) => A, seed?: { value: A }): Source<A> {
  let acc = seed?.value as A;
  let seeded = seed !== undefined;
  let emittedSeed = false;
  let done = false;
  const step = (item: Item<T>): Item<A> => {
    if (item === END) {
      done = true;
      return END;
    }
    if (item instanceof Fault) return item;
    if (!seeded) {
      seeded = true;
      return (acc = item as unknown as A);
    }
    try {
      return (acc = f(acc, item as T));
    } catch (e) {
      done = true;
      up.cancel();
      return fault(e);
    }
  };
  return {
    pull() {
      if (done) return END;
      if (seed && !emittedSeed) {
        emittedSeed = true;
        return acc;
      }
      const item = up.pull();
      return item instanceof Pending ? chain(item, step) : step(item);
    },
    cancel() {
      if (done) return;
      done = true;
      up.cancel();
    },
  };
}

/**
 * Values while `predicate` holds; the first value that fails it ends the stream (and is
 * not emitted), cancelling upstream. A throw from `predicate` is an error; the stream continues.
 */
export function takeWhileSource<T>(up: Source<T>, predicate: (value: T) => boolean): Source<T> {
  let done = false;
  const stop = () => {
    if (done) return;
    done = true;
    up.cancel();
  };
  const step = (item: Item<T>): Item<T> => {
    if (item === END) {
      done = true;
      return END;
    }
    if (item instanceof Fault) return item;
    try {
      if (predicate(item as T)) return item;
    } catch (e) {
      return fault(e);
    }
    stop();
    return END;
  };
  return {
    pull() {
      if (done) return END;
      const item = up.pull();
      return item instanceof Pending ? chain(item, step) : step(item);
    },
    cancel: stop,
  };
}

/**
 * `up`'s items; but if `up` ends without a single value, continue with `alternative()`.
 * Errors do not count as values.
 */
export function otherwiseSource<T>(up: Source<T>, alternative: () => Source<T>): Source<T> {
  let current = up;
  let switched = false;
  let seen = false;
  const step = (item: Item<T>): Pulled<T> => {
    if (switched || item instanceof Fault) return item;
    if (item !== END) {
      seen = true;
      return item;
    }
    if (seen) return END;
    switched = true;
    current = alternative();
    return current.pull();
  };
  return {
    pull() {
      const item = current.pull();
      return item instanceof Pending ? chain(item, step) : step(item);
    },
    cancel: () => current.cancel(),
  };
}
