import { END, Fault, Pending, fault, type Item, type Source } from '../core/pull.ts';

export function arraySource<T>(array: readonly T[]): Source<T> {
  let i = 0;
  let done = false;
  return {
    pull: () => (done || i >= array.length ? END : (array[i++] as T)),
    cancel: () => {
      done = true;
    },
  };
}

export function iterableSource<T>(iterable: Iterable<T>): Source<T> {
  let iterator: Iterator<T> | undefined;
  let done = false;
  return {
    pull() {
      if (done) return END;
      try {
        iterator ??= iterable[Symbol.iterator]();
        const next = iterator.next();
        if (next.done) {
          done = true;
          return END;
        }
        return next.value;
      } catch (e) {
        // A throwing iterator is finished: report the error, then end.
        done = true;
        return fault(e);
      }
    },
    cancel() {
      if (done) return;
      done = true;
      iterator?.return?.();
    },
  };
}

export function asyncIterableSource<T>(iterable: AsyncIterable<T>): Source<T> {
  let iterator: AsyncIterator<T> | undefined;
  let done = false;
  const settle = (next: IteratorResult<T>): Item<T> => {
    if (next.done) {
      done = true;
      return END;
    }
    return next.value;
  };
  const reject = (e: unknown): Fault => {
    done = true;
    return fault(e);
  };
  return {
    pull() {
      if (done) return END;
      try {
        iterator ??= iterable[Symbol.asyncIterator]();
        // One reaction straight into the cell: no intermediate promise per item.
        const pending = new Pending<T>();
        iterator.next().then(
          (next) => pending.settle(settle(next)),
          (e: unknown) => pending.settle(reject(e)),
        );
        return pending;
      } catch (e) {
        return reject(e);
      }
    },
    cancel() {
      if (done) return;
      done = true;
      if (iterator?.return) Promise.resolve(iterator.return()).catch(() => {});
    },
  };
}

/** A stream that fails with `error`, then ends. */
export function errorSource<T>(error: Error): Source<T> {
  let done = false;
  return {
    pull() {
      if (done) return END;
      done = true;
      return new Fault(error);
    },
    cancel() {
      done = true;
    },
  };
}

export function promiseSource<T>(promise: PromiseLike<T>): Source<T> {
  let started = false;
  return {
    pull() {
      if (started) return END;
      started = true;
      return Pending.from<T>(Promise.resolve(promise).then((v) => v, fault));
    },
    cancel() {
      started = true;
    },
  };
}
