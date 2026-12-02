import { Readable, Writable } from 'node:stream';
import _ from 'highland';
import { strop } from '../src/index.ts';
import { N, asyncNumbers, compare, data, highlandToArray, highlandToPromise } from './helpers.ts';

compare(`consume ${N} items`, {
  'native for await (array)': async () => {
    let sum = 0;
    for await (const x of data) sum += x;
    return sum;
  },
  'highland toArray': () => highlandToArray(_(data)),
  'highland each/done': () =>
    new Promise<number>((resolve) => {
      let sum = 0;
      _(data)
        .each((x) => void (sum += x))
        .done(() => resolve(sum));
    }),
  'strop toArray': () => strop(data).toArray(),
  'strop for await': async () => {
    let sum = 0;
    for await (const x of strop(data)) sum += x;
    return sum;
  },
});

compare('toPromise, single value', {
  highland: () => highlandToPromise(_([1])),
  strop: () => strop([1]).toPromise(),
});

compare(`each, synchronous f (${N} items)`, {
  highland: () =>
    new Promise<void>((resolve) => {
      _(data)
        .each(() => {})
        .done(resolve);
    }),
  strop: () => strop(data).each(() => {}),
});

compare(`pipe to an object-mode Writable (${N} items)`, {
  highland: () =>
    new Promise<void>((resolve) => {
      const w = devNull();
      w.on('finish', resolve);
      _(data).pipe(w);
    }),
  strop: () => strop(data).pipe(devNull()),
});

compare(`toNodeStream, read back (${N} items)`, {
  highland: () => (_(data).toNodeStream({ objectMode: true }) as unknown as Readable).toArray(),
  strop: () => strop(data).toNodeStream().toArray(),
});

// strop-only: the cost of a `signal` option (no Highland equivalent).
const never = new AbortController().signal;
compare(`toArray with a signal (${N} items)`, {
  'array, no signal': () => strop(data).toArray(),
  'array, signal': () => strop(data).toArray({ signal: never }),
  'async generator, no signal': () => strop(asyncNumbers(N)).toArray(),
  'async generator, signal': () => strop(asyncNumbers(N)).toArray({ signal: never }),
});

compare(`toWebStream, read back (${N} items)`, {
  'native ReadableStream.from(array)': () => Array.fromAsync(ReadableStream.from(data)),
  strop: () => Array.fromAsync(strop(data).toWebStream()),
});

function devNull(): Writable {
  return new Writable({
    objectMode: true,
    write(_chunk, _enc, cb) {
      cb();
    },
  });
}
