import { Readable, finished, pipeline as pipelineCallback, type Duplex, type ReadableOptions, type Writable } from 'node:stream';
import { finished as finishedPromise } from 'node:stream/promises';
import { END, Fault, Pending, fault, whenSettled, type Item, type Pulled, type Source } from '../core/pull.ts';

export function isNodeReadable(value: unknown): value is Readable {
  const v = value as Partial<Readable> | null;
  return v != null && typeof v.read === 'function' && typeof v.on === 'function' && 'readableEnded' in v;
}

/**
 * Consume a Node Readable in flowing mode ('data' events: much faster than paused-mode
 * `read()`), buffering up to its highWaterMark and pausing it beyond that. Buffered
 * chunks are handed out synchronously; we only wait when the buffer is empty.
 */
export function readableSource<T>(readable: Readable): Source<T> {
  let buffer: unknown[] = [];
  let head = 0;
  let started = false;
  let ended = false;
  let failure: Fault | undefined;
  let waiting: Pending<T> | undefined;
  let stopWatching: (() => void) | undefined;
  const limit = Math.max(1, readable.readableHighWaterMark);

  const notify = () => {
    const w = waiting;
    waiting = undefined;
    w?.settle(source.pull());
  };
  const onData = (chunk: unknown) => {
    buffer.push(chunk);
    if (buffer.length - head >= limit) readable.pause();
    notify();
  };
  const start = () => {
    started = true;
    stopWatching = finished(readable, (error) => {
      if (error) failure = fault(error);
      ended = true;
      notify();
    });
    readable.on('data', onData);
  };
  const cleanup = () => {
    readable.off('data', onData);
    stopWatching?.();
  };

  const source: Source<T> = {
    pull(): Pulled<T> {
      if (!started) start();
      if (head < buffer.length) {
        const chunk = buffer[head++];
        if (head === buffer.length) {
          buffer = [];
          head = 0;
        }
        return chunk as T;
      }
      if (failure) {
        const f = failure;
        failure = undefined;
        cleanup();
        return f;
      }
      if (ended) {
        cleanup();
        return END;
      }
      if (readable.isPaused()) readable.resume();
      return (waiting = new Pending<T>());
    },
    cancel() {
      ended = true;
      buffer = [];
      head = 0;
      cleanup();
      readable.destroy();
    },
  };
  return source;
}

export function isNodeDuplex(value: unknown): value is Duplex {
  const v = value as Partial<Duplex> | null;
  return isNodeReadable(value) && typeof v?.write === 'function';
}

/** A Readable over an async iterable, object mode by default. An error destroys it with that error. */
export function toReadable(iterable: AsyncIterable<unknown>, options?: ReadableOptions): Readable {
  return Readable.from(iterable, { objectMode: true, ...options });
}

/**
 * Write everything from `source` to `destination`: synchronously while it accepts writes,
 * waiting for 'drain' when it does not. Resolves once the destination has finished (or,
 * with `end: false`, once everything is written). An error on either side cancels the
 * source, destroys the destination and rejects. `process.stdout`/`stderr` are never ended.
 */
export async function pipeTo(source: Source<unknown>, destination: Writable, end: boolean): Promise<void> {
  // Errors are read from `destination.errored` (set synchronously); listening only keeps an
  // 'error' event from going unhandled.
  const ignore = () => {};
  destination.on('error', ignore);
  let ended = false;
  try {
    for (;;) {
      const pulled = source.pull();
      const item = pulled instanceof Pending ? await settle(pulled) : pulled;
      if (item === END) {
        ended = true;
        break;
      }
      if (item instanceof Fault) throw item.error;
      if (destination.errored || destination.destroyed) throw destination.errored ?? prematureClose();
      if (!destination.write(item)) await drained(destination);
    }
    if (end && destination !== process.stdout && destination !== process.stderr) {
      destination.end();
      await finishedPromise(destination);
    }
    destination.off('error', ignore);
  } catch (error) {
    if (!ended) source.cancel();
    // The listener stays: destroy() emits 'error' on a later tick, and the rejection
    // already reports it, so it must not surface as an uncaught exception.
    destination.destroy(error as Error);
    throw error;
  }
}

/** Resolve on 'drain'; reject if the destination errors or closes first (it would never drain). */
function drained(destination: Writable): Promise<void> {
  return new Promise((resolve, reject) => {
    const cleanup = () => {
      destination.off('drain', onDrain);
      destination.off('close', onClose);
      destination.off('error', onError);
    };
    const onDrain = () => {
      cleanup();
      resolve();
    };
    const onClose = () => {
      cleanup();
      reject(destination.errored ?? prematureClose());
    };
    const onError = (error: unknown) => {
      cleanup();
      reject(error);
    };
    destination.on('drain', onDrain);
    destination.on('close', onClose);
    destination.on('error', onError);
  });
}

function prematureClose(): Error {
  return Object.assign(new Error('Premature close'), { code: 'ERR_STREAM_PREMATURE_CLOSE' });
}

function settle<T>(pending: Pending<T>): Promise<Item<T>> {
  return new Promise((resolve) => whenSettled(pending, resolve));
}

/** Send `iterable` through a Node Duplex/Transform and return its readable side; errors propagate. */
export function throughDuplex(iterable: AsyncIterable<unknown>, duplex: Duplex): Duplex {
  return pipelineCallback(toReadable(iterable), duplex, () => {
    // Errors reach the consumer through the duplex itself (pipeline destroys it with the error).
  });
}
