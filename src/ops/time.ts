import { END, Fault, Pending, chain, whenSettled, type Item, type Pulled, type Source } from '../core/pull.ts';

/** A one-shot output cell plus the queue in front of it: shared by the timed operators. */
class Outbox<T> {
  readonly queue: Item<T>[] = [];
  #waiting: Pending<T> | undefined;

  /** Hand out the next queued item, or a Pending that `wake` will settle. */
  take(): Pulled<T> {
    if (this.queue.length > 0) return this.queue.shift() as Item<T>;
    return (this.#waiting = new Pending<T>());
  }

  get waiting(): boolean {
    return this.#waiting !== undefined;
  }

  /** Settle a waiting consumer by pulling again (which serves the queue first). */
  wake(pull: () => Pulled<T>): void {
    const w = this.#waiting;
    if (!w) return;
    this.#waiting = undefined;
    w.settle(pull());
  }
}

/**
 * At most `limit` values in any `ms` window (a sliding window). A value that arrives while
 * the window is full is held until it opens, and upstream is not read meanwhile. Errors and
 * the end pass through at once; errors do not count.
 */
export function ratelimitSource<T>(up: Source<T>, limit: number, ms: number): Source<T> {
  const times: number[] = []; // when the last `limit` values were emitted: a ring buffer
  let oldest = 0; // index of the oldest time, once the ring is full
  let timer: ReturnType<typeof setTimeout> | undefined;
  let done = false;
  const record = (now: number) => {
    if (times.length < limit) {
      times.push(now);
    } else {
      times[oldest] = now;
      oldest = (oldest + 1) % limit;
    }
  };
  const step = (item: Item<T>): Pulled<T> => {
    if (item === END) done = true;
    if (item === END || item instanceof Fault) return item;
    const now = performance.now();
    const wait = times.length < limit ? 0 : (times[oldest] as number) + ms - now;
    if (wait <= 0) {
      record(now);
      return item;
    }
    const held = new Pending<T>();
    timer = setTimeout(() => {
      timer = undefined;
      record(performance.now());
      held.settle(item);
    }, wait);
    return held;
  };
  return {
    pull(): Pulled<T> {
      if (done) return END;
      const item = up.pull();
      return item instanceof Pending ? chain(item, step) : step(item);
    },
    cancel() {
      done = true;
      clearTimeout(timer);
      up.cancel();
    },
  };
}

/**
 * Read `up` continuously (not only on demand), handing each item to `onItem`, until it
 * ends or `stop()` is called. For operators whose output depends on timing (debounce,
 * latest), which must see values as they arrive.
 */
function pump<T>(up: Source<T>, onItem: (item: Item<T>) => void): { stop(): void } {
  let stopped = false;
  const loop = (): void => {
    while (!stopped) {
      const item = up.pull();
      if (item instanceof Pending) {
        whenSettled(item, (settled) => {
          if (stopped) return;
          onItem(settled);
          if (settled !== END) loop();
        });
        return;
      }
      onItem(item);
      if (item === END) return;
    }
  };
  loop();
  return {
    stop() {
      stopped = true;
    },
  };
}

/**
 * Emit a value only once `ms` have passed without another one; at the end, emit the
 * pending value straight away. Reads upstream continuously. Errors pass through at once.
 */
export function debounceSource<T>(up: Source<T>, ms: number): Source<T> {
  const out = new Outbox<T>();
  let pending: { value: T } | undefined;
  let timer: ReturnType<typeof setTimeout> | undefined;
  let reader: { stop(): void } | undefined;
  let done = false;

  const flush = () => {
    clearTimeout(timer);
    timer = undefined;
    if (pending) out.queue.push(pending.value);
    pending = undefined;
  };
  const onItem = (item: Item<T>) => {
    if (item === END) {
      flush();
      out.queue.push(END);
    } else if (item instanceof Fault) {
      out.queue.push(item);
    } else {
      pending = { value: item as T };
      clearTimeout(timer);
      timer = setTimeout(() => {
        flush();
        out.wake(source.pull);
      }, ms);
      return;
    }
    out.wake(source.pull);
  };
  const source: Source<T> = {
    pull(): Pulled<T> {
      if (done) return END;
      reader ??= pump(up, onItem);
      const item = out.take();
      if (item === END) done = true;
      return item;
    },
    cancel() {
      done = true;
      clearTimeout(timer);
      reader?.stop();
      up.cancel();
    },
  };
  return source;
}

/**
 * Only the most recent value: upstream is read continuously, and each pull gets the latest
 * value not yet emitted (waiting for one if there is none). Errors are kept and emitted first.
 */
export function latestSource<T>(up: Source<T>): Source<T> {
  const errors: Fault[] = [];
  let latest: { value: T } | undefined;
  let ended = false;
  let done = false;
  let reader: { stop(): void } | undefined;
  let waiting: Pending<T> | undefined;

  const next = (): Item<T> | undefined => {
    if (errors.length > 0) return errors.shift() as Fault;
    if (latest) {
      const { value } = latest;
      latest = undefined;
      return value;
    }
    if (ended) return END;
    return undefined;
  };
  const onItem = (item: Item<T>) => {
    if (item === END) ended = true;
    else if (item instanceof Fault) errors.push(item);
    else latest = { value: item as T };
    const w = waiting;
    if (!w) return;
    const ready = next() as Item<T>; // defined: an item just arrived
    waiting = undefined;
    if (ready === END) done = true;
    w.settle(ready);
  };
  return {
    pull(): Pulled<T> {
      if (done) return END;
      reader ??= pump(up, onItem);
      const ready = next();
      if (ready === undefined) return (waiting = new Pending<T>());
      if (ready === END) done = true;
      return ready;
    },
    cancel() {
      done = true;
      reader?.stop();
      up.cancel();
    },
  };
}

/**
 * Arrays of up to `n` values, emitted when full or `ms` after their first value arrived,
 * whichever comes first. Upstream is read only while the consumer waits. Errors pass through.
 */
export function batchTimedSource<T>(up: Source<T>, ms: number, n: number): Source<T[]> {
  const out = new Outbox<T[]>();
  let batch: T[] = [];
  let timer: ReturnType<typeof setTimeout> | undefined;
  let busy = false;
  let ended = false;
  let done = false;

  const flush = () => {
    clearTimeout(timer);
    timer = undefined;
    if (batch.length > 0) out.queue.push(batch);
    batch = [];
  };
  const accept = (item: Item<T>) => {
    if (item === END) {
      ended = true;
      flush();
      out.queue.push(END);
    } else if (item instanceof Fault) {
      out.queue.push(item);
    } else {
      batch.push(item as T);
      if (batch.length >= n) flush();
      else if (batch.length === 1) {
        timer = setTimeout(() => {
          flush();
          out.wake(source.pull);
        }, ms);
      }
    }
  };
  const source: Source<T[]> = {
    pull(): Pulled<T[]> {
      if (done) return END;
      // Read while nothing is ready and no read is in flight.
      while (out.queue.length === 0 && !busy && !ended) {
        const item = up.pull();
        if (item instanceof Pending) {
          busy = true;
          whenSettled(item, (settled) => {
            busy = false;
            if (done) return;
            accept(settled);
            if (out.waiting) out.wake(source.pull);
          });
          break;
        }
        accept(item);
      }
      const item = out.take();
      if (item === END) done = true;
      return item;
    },
    cancel() {
      done = true;
      clearTimeout(timer);
      up.cancel();
    },
  };
  return source;
}
