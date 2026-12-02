import _ from 'highland';
import { strop } from '../src/index.ts';
import { N, compare, data, highlandToArray } from './helpers.ts';

class Invalid extends Error {}

/** Throws on every 10th value. */
const risky = (x: number): number => {
  if (x % 10 === 0) throw new Invalid(`bad ${x}`);
  return x + 1;
};

compare(`map throws 10% -> errors() replaces -> toArray (${N} items)`, {
  highland: () => highlandToArray(_(data).map(risky).errors((_err, push) => push(null, -1))),
  strop: () => strop(data).map(risky).errors(() => -1).toArray(),
});

compare(`map throws 10% -> errors() drops -> toArray (${N} items)`, {
  highland: () => highlandToArray(_(data).map(risky).errors(() => {})),
  strop: () => strop(data).map(risky).errors(() => {}).toArray(),
});

compare(`catch by class (highland: errors + instanceof) (${N} items)`, {
  highland: () =>
    highlandToArray(
      _(data)
        .map(risky)
        .errors((err, push) => (err instanceof Invalid ? push(null, -1) : push(err))),
    ),
  strop: () => strop(data).map(risky).catch(Invalid, () => -1).toArray(),
});

compare(`errors pass through map x5 before being handled (${N} items)`, {
  highland: () => {
    let s = _(data).map(risky);
    for (let i = 0; i < 5; i++) s = s.map((x) => x + 1);
    return highlandToArray(s.errors((_err, push) => push(null, -1)));
  },
  strop: () => {
    let s = strop(data).map(risky);
    for (let i = 0; i < 5; i++) s = s.map((x) => x + 1);
    return s.errors(() => -1).toArray();
  },
});

compare(`Result: attempt -> unwrap -> errors vs map -> errors (strop, ${N} items)`, {
  'map -> errors': () => strop(data).map(risky).errors(() => -1).toArray(),
  'attempt -> unwrap -> errors': () => strop(data).attempt(risky).unwrap().errors(() => -1).toArray(),
  'attempt -> map(Result)': () =>
    strop(data)
      .attempt(risky)
      .map((r) => (r.ok ? r.value : -1))
      .toArray(),
});
