import { END, Fault, Pending, chain, fault, type Item, type Pulled, type Source } from '../core/pull.ts';

/**
 * Handed to {@link Consumer} handlers: the modern form of Highland's `(push, next)` in `consume`.
 *
 * @section Transforms
 */
export interface ConsumeControl<R> {
  /** Emit a value downstream. */
  push(value: R): void;
  /** Emit an in-band error downstream. */
  error(error: unknown): void;
  /** End the output stream. Cancels upstream if it has not ended. */
  end(): void;
  /** Ask for the next upstream item. Nothing more is delivered until this is called. */
  next(): void;
}

/**
 * Handlers for {@link Stream.consume}. Each item is delivered to one handler, which may
 * push any number of values/errors (now or later), and then calls `ctl.next()` to get
 * the next item or `ctl.end()` to finish.
 *
 * Defaults: `error` forwards the error and continues; `end` ends the output.
 * A throw from a handler becomes an error downstream; consumption continues
 * (or ends, if thrown from `end`).
 *
 * @section Transforms
 */
export interface Consumer<T, R> {
  value(value: T, ctl: ConsumeControl<R>): void;
  error?(error: Error, ctl: ConsumeControl<R>): void;
  end?(ctl: ConsumeControl<R>): void;
}

const forwardError = <R>(error: Error, ctl: ConsumeControl<R>): void => {
  ctl.error(error);
  ctl.next();
};
const endOutput = <R>(ctl: ConsumeControl<R>): void => ctl.end();

export function consumeSource<T, R>(up: Source<T>, consumer: Consumer<T, R>): Source<R> {
  const onValue = consumer.value;
  const onError = consumer.error ?? forwardError;
  const onEnd = consumer.end ?? endOutput;

  let buffer: Item<R>[] = [];
  let head = 0;
  let wantsNext = true; // handler asked for (or awaits) the next upstream item
  let ended = false; // ctl.end() called: no more output
  let finished = false; // END handed downstream
  let upDone = false; // upstream ended or was cancelled
  let waiting: Pending<R> | undefined;

  const notify = () => {
    const w = waiting;
    waiting = undefined;
    w?.settle(source.pull());
  };
  const emit = (item: Item<R>) => {
    if (ended) throw new Error('Cannot push after end()');
    buffer.push(item);
    notify();
  };
  const stopUpstream = () => {
    if (upDone) return;
    upDone = true;
    up.cancel();
  };

  const ctl: ConsumeControl<R> = {
    push: (value) => emit(value),
    error: (error) => emit(fault(error)),
    end() {
      if (ended) return;
      buffer.push(END);
      ended = true;
      stopUpstream();
      notify();
    },
    next() {
      if (ended) return;
      wantsNext = true;
      notify();
    },
  };

  const dispatch = (item: Item<T>): void => {
    try {
      if (item === END) {
        upDone = true;
        onEnd(ctl);
      } else if (item instanceof Fault) {
        onError(item.error, ctl);
      } else {
        onValue(item as T, ctl);
      }
    } catch (e) {
      if (ended) {
        // Output already ended (END is the last buffered item): report the error before it,
        // unless END has already been delivered.
        if (!finished) buffer.splice(buffer.length - 1, 0, fault(e));
        return;
      }
      buffer.push(fault(e));
      if (item === END) ctl.end();
      else wantsNext = true;
    }
  };

  const source: Source<R> = {
    pull(): Pulled<R> {
      for (;;) {
        if (head < buffer.length) {
          const item = buffer[head++] as Item<R>;
          if (head === buffer.length) {
            buffer = [];
            head = 0;
          }
          if (item === END) finished = true;
          return item;
        }
        if (finished) return END;
        if (wantsNext && !ended) {
          wantsNext = false;
          const item = up.pull();
          if (item instanceof Pending) {
            return chain(item, (settled) => {
              dispatch(settled);
              return source.pull();
            });
          }
          dispatch(item);
          continue;
        }
        return (waiting = new Pending<R>());
      }
    },
    cancel() {
      ended = finished = true;
      buffer = [];
      head = 0;
      stopUpstream();
    },
  };
  return source;
}

/** Arrays of `n` values (the last may be shorter). Errors pass through immediately. */
export function batchSource<T>(up: Source<T>, n: number): Source<T[]> {
  let batch: T[] = [];
  return consumeSource<T, T[]>(up, {
    value(value, ctl) {
      batch.push(value);
      if (batch.length >= n) {
        ctl.push(batch);
        batch = [];
      }
      ctl.next();
    },
    end(ctl) {
      if (batch.length > 0) ctl.push(batch);
      batch = [];
      ctl.end();
    },
  });
}

/**
 * A single value: the final accumulation of `f`. With no `seed`, the first value is the
 * seed and an empty stream emits nothing (`reduce1`). Upstream errors pass through; if `f`
 * throws, the error is emitted and the stream ends without a result.
 */
export function reduceSource<T, A>(up: Source<T>, f: (acc: A, value: T) => A, seed?: { value: A }): Source<A> {
  let acc = seed?.value as A;
  let seeded = seed !== undefined;
  return consumeSource<T, A>(up, {
    value(value, ctl) {
      if (!seeded) {
        seeded = true;
        acc = value as unknown as A;
        return ctl.next();
      }
      try {
        acc = f(acc, value);
      } catch (e) {
        ctl.error(e);
        return ctl.end();
      }
      ctl.next();
    },
    end(ctl) {
      if (seeded) ctl.push(acc);
      ctl.end();
    },
  });
}

/** The last value, emitted when the stream ends (nothing, for an empty stream). Errors pass through. */
export function lastSource<T>(up: Source<T>): Source<T> {
  let last: { value: T } | undefined;
  return consumeSource<T, T>(up, {
    value(value, ctl) {
      last = { value };
      ctl.next();
    },
    end(ctl) {
      if (last) ctl.push(last.value);
      ctl.end();
    },
  });
}

/** `separator` between consecutive values. Errors pass through without a separator. */
export function intersperseSource<T, U>(up: Source<T>, separator: U): Source<T | U> {
  let first = true;
  return consumeSource<T, T | U>(up, {
    value(value, ctl) {
      if (!first) ctl.push(separator);
      first = false;
      ctl.push(value);
      ctl.next();
    },
  });
}

/** Values until the first error, which is emitted, and then the stream ends (cancelling upstream). */
export function stopOnErrorSource<T>(up: Source<T>): Source<T> {
  return consumeSource<T, T>(up, {
    value(value, ctl) {
      ctl.push(value);
      ctl.next();
    },
    error(error, ctl) {
      ctl.error(error);
      ctl.end();
    },
  });
}

/**
 * Concatenate text chunks (strings, or bytes decoded as UTF-8, also across chunk
 * boundaries) and split them on `separator`, like `String.prototype.split`. With
 * `lines`, a final empty piece (from a trailing separator) is dropped, as `readline` does.
 */
export function splitSource(
  up: Source<string | Uint8Array>,
  separator: string | RegExp,
  lines = false,
): Source<string> {
  const decoder = new TextDecoder();
  let rest = '';
  let any = false;
  return consumeSource<string | Uint8Array, string>(up, {
    value(chunk, ctl) {
      any = true;
      const text = rest + (typeof chunk === 'string' ? chunk : decoder.decode(chunk, { stream: true }));
      const parts = text.split(separator);
      rest = parts.pop() as string; // split always returns at least one part
      for (const part of parts) ctl.push(part);
      ctl.next();
    },
    end(ctl) {
      rest += decoder.decode();
      if (any && !(lines && rest === '')) ctl.push(rest);
      ctl.end();
    },
  });
}
