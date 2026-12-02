import { Readable } from 'node:stream';
import _ from 'highland';
import { strop } from '../src/index.ts';
import { N, asyncNumbers, compare, data, highlandToArray, highlandToPromise, syncNumbers } from './helpers.ts';

const inc = (x: number) => x + 1;

compare(`array source, map -> toArray (${N} items)`, {
  native: () => data.map(inc),
  highland: () => highlandToArray(_(data).map(inc)),
  strop: () => strop(data).map(inc).toArray(),
});

compare(`sync generator source, map -> toArray (${N} items)`, {
  native: () => Array.from(syncNumbers(N), inc),
  highland: () => highlandToArray(_(syncNumbers(N)).map(inc)),
  strop: () => strop(syncNumbers(N)).map(inc).toArray(),
});

// highland 2.x cannot consume async iterables directly, so it gets a Readable over the same generator.
compare(`async generator source, map -> toArray (${N} items)`, {
  native: async () => {
    const out: number[] = [];
    for await (const x of asyncNumbers(N)) out.push(inc(x));
    return out;
  },
  'highland (via Readable)': () => highlandToArray(_<number>(Readable.from(asyncNumbers(N))).map(inc)),
  strop: () => strop(asyncNumbers(N)).map(inc).toArray(),
});

compare(`Node Readable (object mode) source, map -> toArray (${N} items)`, {
  highland: () => highlandToArray(_<number>(Readable.from(data)).map(inc)),
  strop: () => strop<number>(Readable.from(data)).map(inc).toArray(),
});

compare(`Node Readable (bytes) source, 1 MiB in 16 KiB chunks -> toArray`, {
  highland: () => highlandToArray(_<Buffer>(bytesReadable())),
  strop: () => strop(bytesReadable()).toArray(),
});

compare('promise source, single value -> toPromise', {
  native: () => Promise.resolve(1).then(inc),
  highland: () => highlandToPromise(_(Promise.resolve(1)).map(inc)),
  strop: () => strop(Promise.resolve(1)).map(inc).toPromise(),
});

compare(`producer, one value per call (push + next) -> toArray (${N} items)`, {
  highland: () => {
    let i = 0;
    return highlandToArray(
      _<number>((push, next) => {
        if (i >= N) return push(null, _.nil);
        push(null, i++);
        next();
      }).map(inc),
    );
  },
  strop: () => {
    let i = 0;
    return strop<number>((ctl) => {
      if (i >= N) return ctl.end();
      ctl.push(i++);
      ctl.next();
    })
      .map(inc)
      .toArray();
  },
});

compare(`producer, all values in one call (push x N, end) -> toArray (${N} items)`, {
  highland: () =>
    highlandToArray(
      _<number>((push) => {
        for (const x of data) push(null, x);
        push(null, _.nil);
      }).map(inc),
    ),
  strop: () =>
    strop<number>((ctl) => {
      for (const x of data) ctl.push(x);
      ctl.end();
    })
      .map(inc)
      .toArray(),
});

compare(`producer, async batches of 100 (setImmediate) -> toArray (${N} items)`, {
  highland: () => {
    let i = 0;
    return highlandToArray(
      _<number>((push, next) => {
        setImmediate(() => {
          if (i >= N) return push(null, _.nil);
          for (const end = i + 100; i < end; i++) push(null, i);
          next();
        });
      }).map(inc),
    );
  },
  strop: () => {
    let i = 0;
    return strop<number>((ctl) => {
      setImmediate(() => {
        if (i >= N) return ctl.end();
        for (const end = i + 100; i < end; i++) ctl.push(i);
        ctl.next();
      });
    })
      .map(inc)
      .toArray();
  },
});

function bytesReadable(): Readable {
  const chunk = Buffer.alloc(16 * 1024, 1);
  let left = 64;
  return new Readable({
    read() {
      this.push(left-- > 0 ? chunk : null);
    },
  });
}
