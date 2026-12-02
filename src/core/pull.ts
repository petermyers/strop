/**
 * The pull protocol every stream is built on.
 *
 * A {@link Source} hands out one item per `pull()`. When the item is ready it is
 * returned synchronously; when it is not, a {@link Pending} is returned and settled
 * later. Settling runs downstream callbacks synchronously, so the only asynchrony in a
 * pipeline is whatever the source itself waits on: no microtask per item per operator.
 * Backpressure is implicit: nothing upstream runs until something downstream pulls.
 *
 * Invariants:
 * - `pull()` never throws; failures are returned as a `Fault`.
 * - `pull()` is never called again while a previously returned `Pending` is unsettled.
 * - Once `END` has been returned, every later `pull()` returns `END`.
 * - After `cancel()`, `pull()` is not called again. `cancel()` propagates upstream.
 * - A `Fault` is an in-band error: the stream continues after it.
 */

/**
 * Returned by `pull()` to mark the end of a stream.
 *
 * @section Advanced
 */
export const END: unique symbol = Symbol('strop.end');
export type END = typeof END;

/**
 * Returned by `pull()` for an error. Errors travel down the stream without ending it.
 *
 * @section Advanced
 */
export class Fault {
  readonly error: Error;
  constructor(error: Error) {
    this.error = error;
  }
}

/**
 * Returned by `pull()` when the item is not ready yet: a one-shot cell with a single
 * listener (a source has exactly one consumer), settled later. It may settle to another
 * `Pending`. Settling runs the listener synchronously, so a pipeline adds no
 * microtasks of its own.
 *
 * @section Advanced
 */
export class Pending<T> {
  #settled = false;
  #value: Pulled<T> | undefined;
  #listener: Listener<T> | undefined;

  settle(item: Pulled<T>): void {
    if (this.#settled) return;
    this.#settled = true;
    const listener = this.#listener;
    if (listener) {
      this.#listener = undefined;
      listener(item);
    } else {
      this.#value = item;
    }
  }

  /** Register the (single) listener. Runs synchronously if already settled. */
  onSettle(listener: (item: Pulled<T>) => void): void {
    if (this.#settled) listener(this.#value as Pulled<T>);
    else this.#listener = listener;
  }

  /** A `Pending` settled by a promise. The promise must not reject. */
  static from<T>(promise: PromiseLike<Pulled<T>>): Pending<T> {
    const pending = new Pending<T>();
    promise.then((item) => pending.settle(item));
    return pending;
  }
}

/**
 * Method syntax makes the parameter bivariant, so `Pending<T>` (and with it `Source<T>` and
 * `Stream<T>`) stays covariant in `T`: a `Stream<Dog>` can be used as a `Stream<Animal>`.
 * Sound here because a Pending only ever hands `T`s out.
 */
type Listener<T> = { call(item: Pulled<T>): void }['call'];

/** A settled item: a value, an error, or the end. */
export type Item<T> = T | Fault | END;

/** What `pull()` returns: a settled item, or a pending one. */
export type Pulled<T> = Item<T> | Pending<T>;

/**
 * The pull protocol every stream is built on, for custom sources and operators.
 * `pull()` returns the next item synchronously when it is ready, or a {@link Pending}.
 *
 * - `pull()` never throws; failures are returned as a {@link Fault}.
 * - `pull()` is not called again while a returned `Pending` is unsettled.
 * - After {@link END}, every `pull()` returns `END`.
 * - After `cancel()`, `pull()` is not called again; cancel propagates upstream.
 *
 * Wrap a source with `new Stream(source)`; take one from a stream with {@link Stream.toSource}.
 *
 * @section Advanced
 * @example
 * // Count down from n, synchronously.
 * function countdown(n: number): Stream<number> {
 *   return new Stream<number>({
 *     pull: () => (n > 0 ? n-- : END),
 *     cancel: () => { n = 0; },
 *   });
 * }
 * await countdown(3).toArray(); // => [3, 2, 1]
 */
export interface Source<T> {
  pull(): Pulled<T>;
  cancel(): void;
}

/**
 * Thrown or rejected values that are not `Error`s are wrapped in this, keeping the original
 * as `cause`, so a stream's errors are always `Error`s.
 *
 * @section Errors
 */
export class NonErrorThrown extends Error {
  override name = 'NonErrorThrown';
  constructor(value: unknown) {
    super(`Non-Error value thrown: ${describe(value)}`, { cause: value });
  }
}

/**
 * Normalize anything thrown or rejected into an `Error` (see {@link NonErrorThrown}).
 *
 * @section Errors
 */
export function toError(value: unknown): Error {
  return Error.isError(value) ? (value as Error) : new NonErrorThrown(value);
}

/** True for the end and for errors: the items operators pass through untouched. */
export function isSignal(item: unknown): item is Fault | END {
  return item === END || item instanceof Fault;
}

export function fault(value: unknown): Fault {
  return new Fault(toError(value));
}

/** Call `f` once `p` has settled to an item, following any nested `Pending`s. */
export function whenSettled<T>(p: Pending<T>, f: (item: Item<T>) => void): void {
  const listen = (item: Pulled<T>): void => {
    if (item instanceof Pending) item.onSettle(listen);
    else f(item);
  };
  p.onSettle(listen);
}

/** Apply `f` to the settled item behind `p`. */
export function chain<T, R>(p: Pending<T>, f: (item: Item<T>) => Pulled<R>): Pending<R> {
  const out = new Pending<R>();
  const listen = (item: Pulled<T>): void => {
    if (item instanceof Pending) item.onSettle(listen);
    else out.settle(f(item));
  };
  p.onSettle(listen);
  return out;
}

/** Marks "nothing settled synchronously" in `drain`. */
const NONE: unique symbol = Symbol('strop.none');

/**
 * Pull from `source` until `onItem` returns false. Runs synchronously for as long as
 * items are available synchronously, then continues from whatever settles the source.
 * One listener is reused for every `Pending`, so waiting allocates nothing per item.
 */
export function drain<T>(source: Source<T>, onItem: (item: Item<T>) => boolean): void {
  let registering = false;
  let sync: Pulled<T> | typeof NONE = NONE;
  const listener = (settled: Pulled<T>): void => {
    if (registering) sync = settled;
    else run(settled); // settled later: a fresh stack
  };
  const run = (item: Pulled<T>): void => {
    for (;;) {
      // Trampoline: a Pending that settles synchronously is unwrapped here, not recursed into.
      while (item instanceof Pending) {
        sync = NONE;
        registering = true;
        item.onSettle(listener);
        registering = false;
        if (sync === NONE) return;
        item = sync;
      }
      if (!onItem(item)) return;
      item = source.pull();
    }
  };
  run(source.pull());
}

function describe(value: unknown): string {
  try {
    return typeof value === 'string' ? JSON.stringify(value) : String(value);
  } catch {
    return Object.prototype.toString.call(value);
  }
}
