import _ from 'highland';
import { strop } from '../src/index.ts';
import { N, compare, data, highlandToArray } from './helpers.ts';

const records = data.map((i) => ({ id: i % 1000, kind: i % 3 === 0 ? 'a' : 'b', value: i }));
const odd = (x: number) => x % 2 === 1;

compare(`tap (${N} items)`, {
  highland: () => highlandToArray(_(data).doto(() => {})),
  strop: () => strop(data).tap(() => {}).toArray(),
});

compare(`reject (${N} items)`, {
  highland: () => highlandToArray(_(data).reject(odd)),
  strop: () => strop(data).reject(odd).toArray(),
});

compare(`compact (${N} items)`, {
  highland: () => highlandToArray(_(data).compact()),
  strop: () => strop(data).compact().toArray(),
});

compare(`pluck (${N} items)`, {
  highland: () => highlandToArray(_(records).pluck('value')),
  strop: () => strop(records).pluck('value').toArray(),
});

compare(`where (${N} items)`, {
  highland: () => highlandToArray(_(records).where({ kind: 'a' })),
  strop: () => strop(records).where({ kind: 'a' }).toArray(),
});

// takeWhile is on Highland's master branch but not in the published 2.13.5, so strop runs alone.
compare(`takeWhile (${N} items)`, {
  strop: () => strop(data).takeWhile((x) => x < N - 1).toArray(),
});

compare(`last (${N} items)`, {
  highland: () => highlandToArray(_(data).last()),
  strop: () => strop(data).last().toArray(),
});

compare(`intersperse (${N} items)`, {
  highland: () => highlandToArray(_(data).intersperse(-1)),
  strop: () => strop(data).intersperse(-1).toArray(),
});

compare(`uniq (${N} items, 1000 distinct)`, {
  highland: () => highlandToArray(_(records.map((r) => r.id)).uniq()),
  strop: () => strop(records.map((r) => r.id)).uniq().toArray(),
});

// Highland's uniqBy compares each value with every kept value; strop's takes a key.
compare(`uniqBy (${N} items, 1000 distinct)`, {
  highland: () => highlandToArray(_(records).uniqBy((a, b) => a.id === b.id)),
  strop: () => strop(records).uniqBy((r) => r.id).toArray(),
});

compare(`sortBy (${N} items)`, {
  highland: () => highlandToArray(_(records).sortBy((a, b) => a.id - b.id)),
  strop: () => strop(records).sortBy((r) => r.id).toArray(),
});

compare(`group (${N} items)`, {
  highland: () => highlandToArray(_(records).group('kind')),
  strop: () => strop(records).group('kind').toArray(),
});

// ~10k lines of text in 4 KiB chunks.
const text = data.map((i) => `line ${i},${i * 2},${i % 7}`).join('\n');
const textChunks = Array.from({ length: Math.ceil(text.length / 4096) }, (_, i) => text.slice(i * 4096, (i + 1) * 4096));
const byteChunks = textChunks.map((c) => Buffer.from(c));

compare(`split lines, string chunks (${N} lines)`, {
  highland: () => highlandToArray(_(textChunks).split()),
  strop: () => strop(textChunks).split().toArray(),
});

compare(`split lines, Buffer chunks (${N} lines)`, {
  highland: () => highlandToArray(_(byteChunks as unknown as string[]).split()), // @types/highland types split for strings only
  strop: () => strop(byteChunks).split().toArray(),
});

// Time operators, configured so no waiting happens: this measures per-value overhead.
compare(`ratelimit, limit never reached (${N} items)`, {
  highland: () => highlandToArray(_(data).ratelimit(N, 1000)),
  strop: () => strop(data).ratelimit(N, 1000).toArray(),
});

compare(`throttle(0) (${N} items)`, {
  highland: () => highlandToArray(_(data).throttle(0)),
  strop: () => strop(data).throttle(0).toArray(),
});

compare(`batchWithTimeOrCount(1000, 100) (${N} items)`, {
  highland: () => highlandToArray(_(data).batchWithTimeOrCount(1000, 100)),
  strop: () => strop(data).batchWithTimeOrCount(1000, 100).toArray(),
});

compare(`latest over a synchronous source (${N} items)`, {
  highland: () => highlandToArray(_(data).latest()),
  strop: () => strop(data).latest().toArray(),
});
