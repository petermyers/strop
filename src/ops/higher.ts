import { END, Fault, Pending, chain, isSignal, whenSettled, type Item, type Pulled, type Source } from '../core/pull.ts';

const SKIP: unique symbol = Symbol('strop.skip');


interface Slot<U> {
  readonly source: Source<U> | undefined; // undefined: a placeholder carrying an outer error (ordered mode)
  readonly items: Item<U>[]; // ordered mode: this inner's output, waiting for its turn
  busy: boolean; // a pull is in flight
  done: boolean;
}

/**
 * Concatenate inner streams from `outer`, one at a time (`sequence`, `concat`, `flatMap`).
 * Items pass straight through; nothing is buffered.
 */
export function sequenceSource<O, U>(outer: Source<O>, toInner: (value: O) => Source<U>): Source<U> {
  let inner: Source<U> | undefined;
  const onOuter = (item: Item<O>): Item<U> | typeof SKIP => {
    if (isSignal(item)) return item;
    inner = toInner(item as O);
    return SKIP;
  };
  const onInner = (item: Item<U>): Item<U> | typeof SKIP => {
    if (item !== END) return item;
    inner = undefined;
    return SKIP;
  };
  const source: Source<U> = {
    pull(): Pulled<U> {
      for (;;) {
        if (inner) {
          const item = inner.pull();
          if (item instanceof Pending) return chain(item, (settled) => orNext(onInner(settled)));
          const out = onInner(item);
          if (out !== SKIP) return out;
        } else {
          const item = outer.pull();
          if (item instanceof Pending) return chain(item, (settled) => orNext(onOuter(settled)));
          const out = onOuter(item);
          if (out !== SKIP) return out;
        }
      }
    },
    cancel() {
      inner?.cancel();
      inner = undefined;
      outer.cancel();
    },
  };
  const orNext = (out: Item<U> | typeof SKIP): Pulled<U> => (out === SKIP ? source.pull() : out);
  return source;
}

/**
 * Read inner streams from `outer`, at most `limit` at a time.
 *
 * - ordered: output stream by stream, in outer order (`sequence`, `parallel`). Inners after
 *   the first read ahead, buffering their output until it is their turn.
 * - unordered: output values as they arrive (`merge`, `mergeWithLimit`).
 *
 * Read-ahead is demand-driven: each downstream pull reads at most one item from every idle
 * inner, so buffering grows with consumption rather than without bound. New inners are
 * opened eagerly up to `limit` (so an unlimited merge reads the whole outer stream).
 */
export function concurrentSource<O, U>(
  outer: Source<O>,
  limit: number,
  ordered: boolean,
  toInner: (value: O) => Source<U>,
): Source<U> {
  let slots: Slot<U>[] = [];
  let shared: Item<U>[] = []; // unordered mode output
  let running = 0; // inners not yet ended
  let outerDone = false;
  let outerBusy = false;
  let cancelled = false;
  let waiting: Pending<U> | undefined;

  const notify = () => {
    const w = waiting;
    waiting = undefined;
    w?.settle(source.pull());
  };

  const deliver = (slot: Slot<U>, item: Item<U>) => {
    if (item === END) {
      slot.done = true;
      running--;
    } else if (ordered) {
      slot.items.push(item);
    } else {
      shared.push(item);
    }
  };

  const onOuter = (item: Item<O>) => {
    if (item === END) outerDone = true;
    else if (item instanceof Fault) {
      if (ordered) slots.push({ source: undefined, items: [item], busy: false, done: true });
      else shared.push(item);
    } else {
      slots.push({ source: toInner(item as O), items: [], busy: false, done: false });
      running++;
    }
  };

  /** Returns true if the outer item arrived synchronously. */
  const pullOuter = (): boolean => {
    const item = outer.pull();
    if (!(item instanceof Pending)) {
      onOuter(item);
      return true;
    }
    outerBusy = true;
    whenSettled(item, (settled) => {
      outerBusy = false;
      if (cancelled) return;
      onOuter(settled);
      notify();
    });
    return false;
  };

  /** Returns true if the inner item arrived synchronously. */
  const pullSlot = (slot: Slot<U>): boolean => {
    const item = (slot.source as Source<U>).pull();
    if (!(item instanceof Pending)) {
      deliver(slot, item);
      return true;
    }
    slot.busy = true;
    whenSettled(item, (settled) => {
      slot.busy = false;
      if (cancelled) return;
      deliver(slot, settled);
      notify();
    });
    return false;
  };

  const source: Source<U> = {
    pull(): Pulled<U> {
      for (;;) {
        // 1. Hand out what is ready.
        if (ordered) {
          const head = slots[0];
          if (head) {
            if (head.items.length > 0) return head.items.shift() as Item<U>;
            if (head.done) {
              slots.shift();
              continue;
            }
          }
        } else if (shared.length > 0) {
          return shared.shift() as Item<U>;
        }
        if (outerDone && running === 0 && (!ordered || slots.length === 0)) return END;

        // 2. Read: a new inner if there is room, then one item from each idle inner.
        //    Only reads that can change what is ready next count as progress.
        if (!ordered && slots.length > running) slots = slots.filter((s) => !s.done);
        let progressed = false;
        if (!outerDone && !outerBusy && running < limit) progressed = pullOuter();
        for (let i = 0; i < slots.length; i++) {
          const slot = slots[i] as Slot<U>;
          if (slot.busy || slot.done) continue;
          if (pullSlot(slot) && (!ordered || i === 0)) progressed = true;
        }

        if (!progressed) return (waiting = new Pending<U>());
      }
    },
    cancel() {
      if (cancelled) return;
      cancelled = true;
      for (const slot of slots) if (!slot.done) slot.source?.cancel();
      if (!outerDone) outer.cancel();
      slots = [];
      shared = [];
    },
  };
  return source;
}

/** Recursively flatten nested arrays and streams (as recognized by `nested`) into one stream of leaves. */
export function flattenSource<T, U>(root: Source<T>, nested: (value: unknown) => Source<unknown> | undefined): Source<U> {
  const stack: Source<unknown>[] = [root as Source<unknown>];
  const step = (item: Item<unknown>): Item<U> | typeof SKIP => {
    if (item === END) {
      stack.pop();
      return SKIP;
    }
    if (item instanceof Fault) return item;
    const inner = nested(item);
    if (inner) {
      stack.push(inner);
      return SKIP;
    }
    return item as U;
  };
  const source: Source<U> = {
    pull(): Pulled<U> {
      for (;;) {
        const top = stack.at(-1);
        if (!top) return END;
        const item = top.pull();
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
    cancel() {
      for (const s of stack) s.cancel();
      stack.length = 0;
    },
  };
  return source;
}
