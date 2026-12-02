import { END, Pending, fault, whenSettled, type Fault, type Pulled, type Source } from '../core/pull.ts';

/**
 * `up`, until `signal` aborts: then upstream is cancelled, and the pull in flight (or the
 * next one) gets the abort reason as an error. Consumers stop on that error, so this is
 * how they honour a `signal` option.
 */
export function abortableSource<T>(up: Source<T>, signal: AbortSignal): Source<T> {
  let aborted: Fault | undefined;
  let waiting: Pending<T> | undefined;
  const onAbort = () => {
    aborted = fault(signal.reason);
    up.cancel();
    const w = waiting;
    waiting = undefined;
    w?.settle(aborted);
  };
  const detach = () => signal.removeEventListener('abort', onAbort);
  if (signal.aborted) onAbort();
  else signal.addEventListener('abort', onAbort, { once: true });

  return {
    pull(): Pulled<T> {
      if (aborted) return aborted;
      const item = up.pull();
      if (!(item instanceof Pending)) {
        if (item === END) detach();
        return item;
      }
      const out = (waiting = new Pending<T>());
      whenSettled(item, (settled) => {
        if (waiting !== out) return; // aborted meanwhile: already settled with the reason
        waiting = undefined;
        if (settled === END) detach();
        out.settle(settled);
      });
      return out;
    },
    cancel() {
      detach();
      if (!aborted) up.cancel();
    },
  };
}
