import { Readable } from 'node:stream';
import _ from 'highland';
import { strop } from '../src/index.ts';
import { N, compare, data, highlandToArray } from './helpers.ts';

const chunks = Array.from({ length: 100 }, (_, i) => data.slice(i * 100, i * 100 + 100));

compare(`flatMap x -> [x, x] (${N} items)`, {
  native: () => data.flatMap((x) => [x, x]),
  highland: () => highlandToArray(_(data).flatMap((x) => _([x, x]))),
  strop: () => strop(data).flatMap((x) => [x, x]).toArray(),
});

compare(`sequence: 100 streams of 100 (${N} items)`, {
  highland: () => highlandToArray(_(chunks.map((c) => _(c))).sequence()),
  strop: () => strop(chunks.map((c) => strop(c))).sequence().toArray(),
});

compare(`99 chained concats, 100 items each (${N} items)`, {
  highland: () => highlandToArray(chunks.slice(1).reduce((s, c) => s.concat(_(c)), _(chunks[0] as number[]))),
  strop: () => chunks.slice(1).reduce((s, c) => s.concat(c), strop(chunks[0] as number[])).toArray(),
});

const nested = chunks.map((c) => [c.slice(0, 50), [c.slice(50)]]);
compare(`flatten nested arrays (${N} leaves)`, {
  native: () => nested.flat(Infinity),
  highland: () => highlandToArray(_(nested).flatten()),
  strop: () => strop(nested).flatten().toArray(),
});

compare(`merge 10 Readables of 1000 (${N} items)`, {
  highland: () => highlandToArray(_(chunks.slice(0, 10).map(() => _<number>(Readable.from(data.slice(0, 1000))))).merge()),
  strop: () => strop(chunks.slice(0, 10).map(() => strop<number>(Readable.from(data.slice(0, 1000))))).merge().toArray(),
});

compare(`mergeWithLimit(4), 100 streams of 100 (${N} items)`, {
  highland: () => highlandToArray(_(chunks.map((c) => _(c))).mergeWithLimit(4)),
  strop: () => strop(chunks.map((c) => strop(c))).mergeWithLimit(4).toArray(),
});

const promised = data.slice(0, 1000);
compare('parallel(4) over 1000 promises', {
  highland: () => highlandToArray(_(promised).map((x) => _(Promise.resolve(x))).parallel(4)),
  strop: () => strop(promised).map((x) => Promise.resolve(x)).parallel(4).toArray(),
});

compare('flatMap to a promise per item (1000 items)', {
  native: async () => {
    const out: number[] = [];
    for (const x of promised) out.push(await Promise.resolve(x));
    return out;
  },
  highland: () => highlandToArray(_(promised).flatMap((x) => _(Promise.resolve(x)))),
  strop: () => strop(promised).flatMap((x) => Promise.resolve(x)).toArray(),
});

compare(`fork into 2, both toArray (${N} items)`, {
  highland: () => {
    const s = _(data);
    const a = s.fork();
    const b = s.fork().map((x) => x * 2);
    return Promise.all([highlandToArray(a), highlandToArray(b)]);
  },
  strop: () => {
    const s = strop(data);
    return Promise.all([s.fork().toArray(), s.fork().map((x) => x * 2).toArray()]);
  },
});

compare(`fork + observe (${N} items)`, {
  highland: () => {
    const s = _(data);
    const seen = s.observe();
    const main = s.fork();
    return Promise.all([highlandToArray(main), highlandToArray(seen)]);
  },
  strop: () => {
    const s = strop(data);
    const seen = s.observe();
    return Promise.all([s.fork().toArray(), seen.toArray()]);
  },
});

compare(`zip two streams (${N} pairs)`, {
  highland: () => highlandToArray(_(data).zip(_(data))),
  strop: () => strop(data).zip(data).toArray(),
});

// Highland 2.13.5's zipAll never completes on a stream of streams (fixed on master, unreleased).
compare('zipAll: 10 streams of 1000', {
  strop: () => strop(chunks.slice(0, 10).map(() => data.slice(0, 1000))).zipAll().toArray(),
});
