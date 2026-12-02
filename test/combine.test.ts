/** Ported from Highland's tests for zip, zipAll, split, splitBy and flatFilter. */
import { describe, expect, expectTypeOf, it, vi } from 'vitest';
import { strop, type Stream } from '../src/index.ts';

const delay = <T>(ms: number, value: T) => new Promise<T>((r) => setTimeout(() => r(value), ms));
const everything = <T>(s: Stream<T>) => s.errors((e) => `!${e.message}`).toArray();
async function* timed<T>(ms: number, ...values: T[]): AsyncGenerator<T> {
  for (const v of values) yield await delay(ms, v);
}

describe('zip', () => {
  it('pairs values, typed as tuples', async () => {
    const s = strop([1, 2, 3]).zip(['a', 'b', 'c']);
    expectTypeOf(s).toEqualTypeOf<Stream<[number, string]>>();
    expect(await s.toArray()).toEqual([
      [1, 'a'],
      [2, 'b'],
      [3, 'c'],
    ]);
  });
  it('stops at the shorter input', async () => {
    expect(await strop([1, 2, 3, 4, 5]).zip(['a', 'b', 'c']).toArray()).toHaveLength(3);
    expect(await strop(['a', 'b', 'c']).zip(strop([1])).toArray()).toEqual([['a', 1]]);
  });
  it('an error passes through and that input is read again', async () => {
    const letters = strop<string>((ctl) => {
      ctl.push('a');
      ctl.error(new Error('bad'));
      ctl.push('b');
      ctl.end();
    });
    expect(await everything(strop([1, 2]).zip(letters))).toEqual([[1, 'a'], '!bad', [2, 'b']]);
  });
  it('reads both inputs concurrently', async () => {
    const start = Date.now();
    const out = await strop(timed(20, 1, 2, 3)).zip(timed(20, 'a', 'b', 'c')).toArray();
    expect(out).toEqual([
      [1, 'a'],
      [2, 'b'],
      [3, 'c'],
    ]);
    expect(Date.now() - start).toBeLessThan(110); // sequential reads would take ~120ms
  });
  it('cancels the longer input when the shorter ends', async () => {
    const cleanup = vi.fn();
    async function* forever() {
      try {
        for (let i = 0; ; i++) yield i;
      } finally {
        cleanup();
      }
    }
    expect(await strop(forever()).zip([1, 2]).toArray()).toEqual([
      [0, 1],
      [1, 2],
    ]);
    // Cancelling an async generator with a read in flight completes asynchronously.
    await vi.waitFor(() => expect(cleanup).toHaveBeenCalledOnce());
  });
});

describe('zipAll', () => {
  it('zips a stream of streams', async () => {
    const s = strop([strop([1, 2, 3]), strop([4, 5, 6]), [7, 8, 9], strop([10, 11, 12])]).zipAll();
    expect(await s.toArray()).toEqual([
      [1, 4, 7, 10],
      [2, 5, 8, 11],
      [3, 6, 9, 12],
    ]);
  });
  it('empty input gives nothing; the shortest input decides the length', async () => {
    expect(await strop<number[]>([]).zipAll().toArray()).toEqual([]);
    const s = strop([[1, 2, 3], [4, 5, 6], [7, 8, 9], strop([10, 11, 12]).take(2)]).zipAll();
    expect(await s.toArray()).toEqual([
      [1, 4, 7, 10],
      [2, 5, 8, 11],
    ]);
  });
  it('an outer error comes out before the tuples (the outer stream is read first)', async () => {
    const outer = strop<number[]>((ctl) => {
      ctl.push([1, 2]);
      ctl.error(new Error('outer'));
      ctl.push([3, 4]);
      ctl.end();
    });
    expect(await everything(outer.zipAll())).toEqual(['!outer', [1, 3], [2, 4]]);
  });
  it('works with async inners', async () => {
    expect(await strop([timed(5, 1, 2), timed(1, 3, 4)]).zipAll().toArray()).toEqual([
      [1, 3],
      [2, 4],
    ]);
  });
});

describe('splitBy', () => {
  it('splits across chunk boundaries', async () => {
    expect(await strop(['mis', 'si', 's', 'sippi']).splitBy('ss').toArray()).toEqual(['mi', 'i', 'ippi']);
    expect(await strop(timed(1, 'mis', 'si', 's', 'sippi')).splitBy('ss').toArray()).toEqual(['mi', 'i', 'ippi']);
  });
  it('joins chunks when there is no separator', async () => {
    expect(await strop(['bar', 'baz']).splitBy('foo').toArray()).toEqual(['barbaz']);
  });
  it('follows String.prototype.split for a trailing separator', async () => {
    expect(await strop(['ducks']).splitBy('s').toArray()).toEqual(['duck', '']);
    expect(await strop(['hello\n', 'world', '\n']).splitBy('\n').toArray()).toEqual(['hello', 'world', '']);
  });
  it('decodes multi-byte UTF-8 split across Buffers, with a RegExp separator', async () => {
    const bytes = Buffer.from('テスト試験今日とても,よい天気で');
    const s = strop([bytes.subarray(0, 20), bytes.subarray(20)]).splitBy(/,/g);
    expect(await s.toArray()).toEqual(['テスト試験今日とても', 'よい天気で']);
  });
  it('an empty stream gives nothing', async () => {
    expect(await strop<string>([]).splitBy(',').toArray()).toEqual([]);
  });
});

describe('split', () => {
  it('splits lines on \\n and \\r\\n', async () => {
    expect(await strop(['a\n', 'b\nc\n', 'd', '\ne']).split().toArray()).toEqual(['a', 'b', 'c', 'd', 'e']);
    expect(await strop(['a\r\nb\nc']).split().toArray()).toEqual(['a', 'b', 'c']);
    expect(await strop(['a\r', '\nb']).split().toArray()).toEqual(['a', 'b']);
  });
  // Deliberate difference: Highland emits a final '' after a trailing newline; strop does not, like readline.
  it('a final newline does not add an empty line', async () => {
    expect(await strop(['a\nb\n']).split().toArray()).toEqual(['a', 'b']);
    expect(await strop(['a\n\n']).split().toArray()).toEqual(['a', '']);
  });
});

describe('flatFilter', () => {
  it('keeps values whose predicate resolves truthy', async () => {
    expect(await strop([1, 2, 3, 4]).flatFilter((x) => [x % 2 === 0]).toArray()).toEqual([2, 4]);
    expect(await strop([1, 2, 3, 4]).flatFilter((x) => delay(1, x % 2 === 0)).toArray()).toEqual([2, 4]);
    expect(await strop(timed(1, 1, 2, 3, 4)).flatFilter(async (x) => x > 2).toArray()).toEqual([3, 4]);
  });
  it('throws, empty results and non-stream-likes are errors', async () => {
    const s = strop([1, 2, 3, 4]).flatFilter((x): Iterable<boolean> => {
      if (x === 1) return [false];
      if (x === 2) throw new Error('two');
      if (x === 3) return [];
      return true as never;
    });
    expect(await everything(s)).toEqual([
      '!two',
      '!The stream returned by the predicate was empty',
      '!Expected a stream, iterable, async iterable or promise; got boolean',
    ]);
  });
});
