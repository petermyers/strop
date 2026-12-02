import { END, Fault, Pending, whenSettled, type Item, type Pulled, type Source } from '../core/pull.ts';

const EMPTY: unique symbol = Symbol('strop.empty');

/**
 * Tuples of the next value from each source, until any source ends (then the others are
 * cancelled and an incomplete tuple is dropped). All sources are pulled concurrently.
 * An error from a source is emitted as it arrives, and that source is pulled again.
 */
export function zipSource(sources: Array<Source<unknown>>): Source<unknown[]> {
  const n = sources.length;
  let slots: Array<unknown> = sources.map(() => EMPTY);
  const busy: boolean[] = sources.map(() => false);
  let filled = 0;
  let inFlight = 0;
  let done = n === 0;
  const queue: Array<Item<unknown[]>> = [];
  let waiting: Pending<unknown[]> | undefined;

  const finish = () => {
    if (done) return;
    done = true;
    sources.forEach((s) => s.cancel());
  };
  const accept = (i: number, item: Item<unknown>) => {
    if (done) return;
    if (item === END) return finish();
    if (item instanceof Fault) {
      queue.push(item);
      return;
    }
    slots[i] = item;
    if (++filled === n) {
      queue.push(slots);
      slots = sources.map(() => EMPTY);
      filled = 0;
    }
  };
  const notify = () => {
    const w = waiting;
    waiting = undefined;
    w?.settle(source.pull());
  };

  const source: Source<unknown[]> = {
    pull(): Pulled<unknown[]> {
      for (;;) {
        if (queue.length > 0) return queue.shift() as Item<unknown[]>;
        if (done) return END;
        let progressed = false;
        for (let i = 0; i < n && !done; i++) {
          if (slots[i] !== EMPTY || busy[i]) continue;
          const item = (sources[i] as Source<unknown>).pull();
          if (item instanceof Pending) {
            busy[i] = true;
            inFlight++;
            whenSettled(item, (settled) => {
              busy[i] = false;
              inFlight--;
              accept(i, settled);
              notify();
            });
          } else {
            accept(i, item);
            progressed = true;
          }
        }
        if (!progressed && queue.length === 0 && !done) return (waiting = new Pending<unknown[]>());
      }
    },
    cancel: finish,
  };
  return source;
}
