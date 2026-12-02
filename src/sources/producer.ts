import { END, Pending, fault, type Item, type Pulled, type Source } from '../core/pull.ts';
import type { Stream } from '../stream.ts';

/**
 * Handed to a {@link Producer}: the modern form of Highland's `(push, next)`.
 *
 * @section Creating streams
 */
export interface Controller<T> {
  /** Emit a value. */
  push(value: T): void;
  /** Emit an in-band error. The stream continues. */
  error(error: unknown): void;
  /** End the stream. */
  end(): void;
  /**
   * Without an argument: ask to be called again once more data is wanted.
   * With a stream: the rest of this stream is `rest`.
   */
  next(rest?: Stream<T>): void;
  /** Aborted when the consumer cancels the stream. Use it to release resources. */
  readonly signal: AbortSignal;
}

/**
 * A function that produces a stream's values through a {@link Controller}: pass one to
 * {@link strop}. It is called lazily, when data is first wanted, and called again after each
 * `ctl.next()` once more data is wanted. Push as many values as you like, synchronously or
 * later; values pushed beyond demand are buffered. Errors pushed with `ctl.error` travel
 * down the stream without ending it. If the producer throws (or its promise rejects),
 * the error is emitted and the stream ends.
 *
 * Use `ctl.signal` to release resources when the consumer cancels.
 *
 * @section Creating streams
 * @example
 * // Paginate an API: one page per call, only as fast as the consumer reads.
 * const fetchPage = async (n: number) => ({ items: [n * 2, n * 2 + 1], last: n === 2 });
 * let page = 0;
 * const items = strop<number>(async (ctl) => {
 *   const { items, last } = await fetchPage(page++);
 *   for (const item of items) ctl.push(item);
 *   if (last) ctl.end();
 *   else ctl.next();
 * });
 * await items.toArray(); // => [0, 1, 2, 3, 4, 5]
 *
 * // Events, with cleanup on cancel.
 * const ticks = strop<number>((ctl) => {
 *   let n = 0;
 *   const timer = setInterval(() => ctl.push(n++), 10);
 *   ctl.signal.addEventListener('abort', () => clearInterval(timer));
 * });
 * await ticks.take(3).toArray(); // => [0, 1, 2]
 */
export type Producer<T> = (ctl: Controller<T>) => void | Promise<void>;

export function producerSource<T>(produce: Producer<T>): Source<T> {
  let buffer: Item<T>[] = [];
  let head = 0;
  let callable = true; // produce() may be called (again)
  let ended = false; // end() or next(rest) was called: no more pushes
  let finished = false; // END has been handed out
  let cancelled = false;
  let rest: Source<T> | undefined;
  let waiting: Pending<T> | undefined;
  let abort: AbortController | undefined;

  const notify = () => {
    const w = waiting;
    waiting = undefined;
    w?.settle(source.pull());
  };
  const emit = (item: Item<T>) => {
    if (cancelled) return;
    if (ended) throw new Error('Cannot push to a stream after end() or next(rest)');
    buffer.push(item);
    notify();
  };
  /** produce() threw or rejected: report it, then end (as consume does). */
  const fail = (e: unknown) => {
    if (cancelled || finished) return; // nobody left to tell
    if (!ended) {
      emit(fault(e));
      ctl.end();
      return;
    }
    // Already ended: report it before the END still buffered, or before the rest.
    if (rest) buffer.push(fault(e));
    else buffer.splice(buffer.length - 1, 0, fault(e));
    notify();
  };

  const ctl: Controller<T> = {
    push: (value) => emit(value),
    error: (error) => emit(fault(error)),
    end() {
      if (ended || cancelled) return;
      emit(END);
      ended = true;
    },
    next(stream) {
      if (cancelled) return;
      if (stream) {
        if (ended) throw new Error('Cannot call next(rest) after end()');
        ended = true;
        rest = stream.toSource();
      } else {
        callable = true;
      }
      notify();
    },
    get signal() {
      return (abort ??= new AbortController()).signal;
    },
  };

  const source: Source<T> = {
    pull(): Pulled<T> {
      for (;;) {
        if (head < buffer.length) {
          const item = buffer[head++] as Item<T>;
          if (head === buffer.length) {
            buffer = [];
            head = 0;
          }
          if (item === END) finished = true;
          return item;
        }
        if (finished) return END;
        if (rest) return rest.pull();
        if (callable && !ended) {
          callable = false;
          try {
            const result = produce(ctl);
            if (result) result.then(undefined, fail);
          } catch (e) {
            fail(e);
          }
          continue;
        }
        return (waiting = new Pending<T>());
      }
    },
    cancel() {
      if (cancelled) return;
      cancelled = ended = finished = true;
      buffer = [];
      head = 0;
      abort?.abort();
      rest?.cancel();
    },
  };
  return source;
}
