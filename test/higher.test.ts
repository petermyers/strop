import { describe, expect, expectTypeOf, it, vi } from 'vitest';
import { Readable } from 'node:stream';
import { Stream, flatMap, strop } from '../src/index.ts';

const delay = <T>(ms: number, value: T): Promise<T> => new Promise((resolve) => setTimeout(() => resolve(value), ms));

async function* gen<T>(...values: T[]): AsyncGenerator<T> {
  for (const v of values) yield v;
}

/** An async stream that records how many of its kind are being read at once. */
function tracked(gauge: { now: number; max: number }, values: number[], ms: number): Stream<number> {
  return strop(
    (async function* () {
      gauge.now++;
      gauge.max = Math.max(gauge.max, gauge.now);
      try {
        for (const v of values) yield await delay(ms, v);
      } finally {
        gauge.now--;
      }
    })(),
  );
}

async function everything<T>(s: Stream<T>): Promise<Array<T | string>> {
  return s.errors((e) => `!${e.message}`).toArray();
}

describe('sequence', () => {
  it('concatenates arrays, streams, iterables, async iterables, promises and Readables', async () => {
    const s = strop<Iterable<number> | AsyncIterable<number> | Promise<number> | Stream<number>>([
      [1, 2],
      strop([3]),
      new Set([4]),
      gen(5, 6),
      Promise.resolve(7),
      Readable.from([8]),
    ]).sequence();
    expectTypeOf(s).toEqualTypeOf<Stream<number>>();
    expect(await s.toArray()).toEqual([1, 2, 3, 4, 5, 6, 7, 8]);
  });

  it('reads one inner at a time', async () => {
    const gauge = { now: 0, max: 0 };
    const s = strop([tracked(gauge, [1, 2], 2), tracked(gauge, [3, 4], 1)]).sequence();
    expect(await s.toArray()).toEqual([1, 2, 3, 4]);
    expect(gauge.max).toBe(1);
  });

  it('a non-stream-like value is an error; strings are not split into characters', async () => {
    // @ts-expect-error the types already forbid this; check the runtime guard too
    const s: Stream<unknown> = strop<unknown>([[1], 'ab', 42, [2]]).sequence();
    expect(await everything(s)).toEqual([
      1,
      '!Expected a stream, iterable, async iterable or promise; got string',
      '!Expected a stream, iterable, async iterable or promise; got number',
      2,
    ]);
  });

  it('passes inner and outer errors through in order', async () => {
    const outer = strop<number[] | Promise<number>>((ctl) => {
      ctl.push([1]);
      ctl.error(new Error('outer'));
      ctl.push(Promise.reject(new Error('inner')));
      ctl.push([2]);
      ctl.end();
    });
    expect(await everything(outer.sequence())).toEqual([1, '!outer', '!inner', 2]);
  });

  it('is stack-safe over many empty inners', async () => {
    const empties = Array.from({ length: 100_000 }, () => [] as number[]);
    expect(await strop([...empties, [1]]).sequence().toArray()).toEqual([1]);
  });

  it('cancelling cancels the current inner and the outer', async () => {
    const innerCleanup = vi.fn();
    const outerCleanup = vi.fn();
    async function* inner() {
      try {
        yield 1;
        yield 2;
      } finally {
        innerCleanup();
      }
    }
    async function* outer() {
      try {
        yield inner();
        yield inner();
      } finally {
        outerCleanup();
      }
    }
    expect(await strop(outer()).sequence().take(1).toArray()).toEqual([1]);
    expect(innerCleanup).toHaveBeenCalledOnce();
    expect(outerCleanup).toHaveBeenCalledOnce();
  });
});

describe('flatMap / concat / flatten', () => {
  it('flatMap maps to stream-likes and concatenates', async () => {
    const s = strop([1, 2, 3]).flatMap((x) => (x === 2 ? [] : [x, x * 10]));
    expectTypeOf(s).toEqualTypeOf<Stream<number>>();
    expect(await s.toArray()).toEqual([1, 10, 3, 30]);
    expect(await strop([1, 2]).flatMap((x) => delay(1, `${x}`)).toArray()).toEqual(['1', '2']);
  });

  it('curried flatMap', async () => {
    expect(await strop([1]).through(flatMap((x: number) => [x, x])).toArray()).toEqual([1, 1]);
  });

  it('concat appends another stream-like lazily', async () => {
    const second = vi.fn(async function* () {
      yield 3;
    });
    const s = strop([1, 2]).concat(second());
    expect(second).toHaveBeenCalledOnce(); // creating the generator object runs nothing
    expect(await s.toArray()).toEqual([1, 2, 3]);
    expect(() => {
      const a = strop([1]);
      a.concat([2]);
      a.concat([3]);
    }).toThrow(/already been consumed/);
  });

  it('flatten recursively flattens arrays and streams, with a deep type', async () => {
    const s = strop([1, [2, [3, strop([4, [5]])]], 6]).flatten();
    expectTypeOf(s).toEqualTypeOf<Stream<number>>();
    expect(await s.toArray()).toEqual([1, 2, 3, 4, 5, 6]);
  });

  it('flatten keeps strings and other iterables as leaves', async () => {
    expect(await strop<unknown>(['ab', [new Set([1])]]).flatten().toArray()).toEqual(['ab', new Set([1])]);
  });
});

describe('merge', () => {
  it('emits values as they arrive', async () => {
    const s = strop([
      strop(gen(1)).flatMap((x) => delay(20, x)),
      strop(gen(2)).flatMap((x) => delay(5, x)),
    ]).merge();
    expect(await s.toArray()).toEqual([2, 1]);
  });

  it('interleaves synchronous inners and reads all at once', async () => {
    const out = await strop([[1, 2, 3], [4, 5]]).merge().toArray();
    expect([...out].sort()).toEqual([1, 2, 3, 4, 5]);
    expect(out.indexOf(4)).toBeLessThan(out.indexOf(3)); // interleaved, not sequential
    const gauge = { now: 0, max: 0 };
    await strop([tracked(gauge, [1], 5), tracked(gauge, [2], 5), tracked(gauge, [3], 5)]).merge().toArray();
    expect(gauge.max).toBe(3);
  });

  it('mergeWithLimit caps concurrency', async () => {
    const gauge = { now: 0, max: 0 };
    const inners = Array.from({ length: 6 }, (_, i) => tracked(gauge, [i, i], 2));
    const out = await strop(inners).mergeWithLimit(2).toArray();
    expect(out.sort()).toEqual([0, 0, 1, 1, 2, 2, 3, 3, 4, 4, 5, 5]);
    expect(gauge.max).toBe(2);
  });

  it('passes errors through and keeps going', async () => {
    const s = strop<Promise<number>>([Promise.reject(new Error('a')), delay(5, 1)]).merge();
    expect(await everything(s)).toEqual(['!a', 1]);
  });

  it('cancelling cancels every active inner', async () => {
    const cleanups = [vi.fn(), vi.fn()];
    const forever = (i: number) =>
      strop(
        (async function* () {
          try {
            for (;;) yield await delay(1, i);
          } finally {
            cleanups[i]?.();
          }
        })(),
      );
    expect(await strop([forever(0), forever(1)]).merge().take(4).toArray()).toHaveLength(4);
    await delay(5, null);
    expect(cleanups[0]).toHaveBeenCalledOnce();
    expect(cleanups[1]).toHaveBeenCalledOnce();
  });

  it('rejects a bad limit', () => {
    expect(() => strop([[1]]).mergeWithLimit(0)).toThrow(RangeError);
  });
});

describe('parallel', () => {
  it('reads up to n at once but emits in order', async () => {
    const gauge = { now: 0, max: 0 };
    const s = strop([30, 10, 20, 5].map((ms, i) => tracked(gauge, [i], ms))).parallel(2);
    expect(await s.toArray()).toEqual([0, 1, 2, 3]);
    expect(gauge.max).toBe(2);
  });

  it('the typical use: map to promises, n in flight', async () => {
    let inFlight = 0;
    let maxInFlight = 0;
    const fetchThing = async (x: number) => {
      inFlight++;
      maxInFlight = Math.max(maxInFlight, inFlight);
      await delay(10 - x, null);
      inFlight--;
      return x * 2;
    };
    const s = strop([1, 2, 3, 4, 5, 6]).map(fetchThing).parallel(3);
    expectTypeOf(s).toEqualTypeOf<Stream<number>>();
    expect(await s.toArray()).toEqual([2, 4, 6, 8, 10, 12]);
    expect(maxInFlight).toBe(3);
  });

  it('keeps errors in position', async () => {
    const s = strop([delay(10, 1), Promise.reject(new Error('two')), delay(1, 3)]).parallel(3);
    expect(await everything(s)).toEqual([1, '!two', 3]);
  });

  it('parallel(1) behaves like sequence', async () => {
    expect(await strop([[1, 2], gen(3), [4]]).parallel(1).toArray()).toEqual([1, 2, 3, 4]);
  });
});

describe('types', () => {
  it('Stream is covariant', () => {
    const dogs = strop([{ name: 'rex', barks: true }]);
    expectTypeOf(dogs).toExtend<Stream<{ name: string }>>();
    expectTypeOf<Stream<{ name: string }>>().not.toExtend<Stream<{ name: string; barks: boolean }>>();
  });

  it('higher-order operators are only callable on streams of stream-likes', () => {
    // @ts-expect-error numbers are not stream-like
    expect(() => strop([1]).sequence()).not.toThrow();
  });
});
