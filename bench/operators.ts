import _ from 'highland';
import { filter, map, pipeline, strop } from '../src/index.ts';
import { N, compare, data, highlandToArray } from './helpers.ts';

const inc = (x: number) => x + 1;
const even = (x: number) => x % 2 === 0;

compare(`map -> filter -> toArray (${N} items)`, {
  native: () => data.map(inc).filter(even),
  highland: () => highlandToArray(_(data).map(inc).filter(even)),
  strop: () => strop(data).map(inc).filter(even).toArray(),
});

compare(`map x10 chain depth -> toArray (${N} items)`, {
  highland: () => {
    let s = _(data);
    for (let i = 0; i < 10; i++) s = s.map(inc);
    return highlandToArray(s);
  },
  strop: () => {
    let s = strop(data);
    for (let i = 0; i < 10; i++) s = s.map(inc);
    return s.toArray();
  },
});

compare(`selective filter, 1 in 1000 passes (${N} items)`, {
  native: () => data.filter((x) => x % 1000 === 0),
  highland: () => highlandToArray(_(data).filter((x) => x % 1000 === 0)),
  strop: () => strop(data).filter((x) => x % 1000 === 0).toArray(),
});

compare(`through(curried) vs method, map -> filter (${N} items)`, {
  'highland through': () => highlandToArray(_(data).through((s: Highland.Stream<number>) => s.map(inc).filter(even))),
  'strop method': () => strop(data).map(inc).filter(even).toArray(),
  'strop through(curried)': () => strop(data).through(map(inc)).through(filter(even)).toArray(),
});

const small = [1, 2, 3];
compare('setup cost: 3-item stream, map -> filter -> toArray', {
  native: () => small.map(inc).filter(even),
  highland: () => highlandToArray(_(small).map(inc).filter(even)),
  strop: () => strop(small).map(inc).filter(even).toArray(),
});

const add = (a: number, x: number) => a + x;

compare(`take first 100 of an endless source`, {
  highland: () => {
    let i = 0;
    return highlandToArray(
      _<number>((push, next) => {
        push(null, i++);
        next();
      }).take(100),
    );
  },
  strop: () => {
    let i = 0;
    return strop<number>((ctl) => {
      ctl.push(i++);
      ctl.next();
    })
      .take(100)
      .toArray();
  },
});

compare(`drop 5000 -> toArray (${N} items)`, {
  native: () => data.slice(5000),
  highland: () => highlandToArray(_(data).drop(5000)),
  strop: () => strop(data).drop(5000).toArray(),
});

compare(`batch(100) -> toArray (${N} items)`, {
  highland: () => highlandToArray(_(data).batch(100)),
  strop: () => strop(data).batch(100).toArray(),
});

compare(`scan (running sum) -> toArray (${N} items)`, {
  highland: () => highlandToArray(_(data).scan(0, add)),
  strop: () => strop(data).scan(0, add).toArray(),
});

compare(`reduce (sum) -> toPromise (${N} items)`, {
  native: () => data.reduce(add, 0),
  highland: () => highlandToArray(_(data).reduce(0, add)),
  strop: () => strop(data).reduce(0, add).toPromise(),
});

compare(`collect -> toPromise (${N} items)`, {
  highland: () => highlandToArray(_(data).collect()),
  strop: () => strop(data).collect().toPromise(),
});

compare(`consume: custom op emitting each value twice (${N} items)`, {
  highland: () =>
    highlandToArray(
      _(data).consume<number>((err, x, push, next) => {
        if (err) {
          push(err);
          next();
        } else if (x === _.nil) {
          push(null, _.nil);
        } else {
          push(null, x as number);
          push(null, x as number);
          next();
        }
      }),
    ),
  strop: () =>
    strop(data)
      .consume<number>({
        value(x, ctl) {
          ctl.push(x);
          ctl.push(x);
          ctl.next();
        },
      })
      .toArray(),
});

const inc2 = pipeline(map(inc), filter(even), map(inc));
compare(`strop pipeline(map, filter, map) vs chained methods (${N} items)`, {
  'strop methods': () => strop(data).map(inc).filter(even).map(inc).toArray(),
  'strop pipeline': () => strop(data).through(inc2).toArray(),
});
