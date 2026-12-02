import { describe, expect, expectTypeOf, it, vi } from 'vitest';
import { Stream, batch, strop, take } from '../src/index.ts';

/** 1, error('e2'), 3, error('e4'), 5 */
function withErrors(): Stream<number> {
  return strop<number>((ctl) => {
    ctl.push(1);
    ctl.error(new Error('e2'));
    ctl.push(3);
    ctl.error(new Error('e4'));
    ctl.push(5);
    ctl.end();
  });
}

/** Collect values and error messages, in order. */
async function everything<T>(s: Stream<T>): Promise<Array<T | string>> {
  return s.errors((e) => `!${e.message}`).toArray();
}

async function* gen<T>(...values: T[]): AsyncGenerator<T> {
  for (const v of values) yield v;
}

describe('take', () => {
  it('takes the first n values', async () => {
    expect(await strop([1, 2, 3, 4]).take(2).toArray()).toEqual([1, 2]);
    expect(await strop([1, 2]).take(5).toArray()).toEqual([1, 2]);
    expect(await strop(gen(1, 2, 3)).take(2).toArray()).toEqual([1, 2]);
  });

  it('take(0) is empty and never pulls', async () => {
    const produce = vi.fn();
    expect(await strop<number>(produce).take(0).toArray()).toEqual([]);
    expect(produce).not.toHaveBeenCalled();
  });

  it('errors pass through and do not count', async () => {
    expect(await everything(withErrors().take(2))).toEqual([1, '!e2', 3]);
  });

  it('cancels upstream as soon as the nth value arrives', async () => {
    const cleanup = vi.fn();
    async function* g() {
      try {
        for (let i = 0; ; i++) yield i;
      } finally {
        cleanup();
      }
    }
    expect(await strop(g()).take(3).toArray()).toEqual([0, 1, 2]);
    expect(cleanup).toHaveBeenCalledOnce();
  });

  it('rejects bad counts eagerly', () => {
    expect(() => strop([1]).take(-1)).toThrow(RangeError);
    expect(() => strop([1]).take(1.5)).toThrow(RangeError);
  });
});

describe('drop', () => {
  it('drops the first n values', async () => {
    expect(await strop([1, 2, 3, 4]).drop(2).toArray()).toEqual([3, 4]);
    expect(await strop([1, 2]).drop(5).toArray()).toEqual([]);
    expect(await strop(gen(1, 2, 3)).drop(1).toArray()).toEqual([2, 3]);
  });

  it('errors pass through and do not count', async () => {
    expect(await everything(withErrors().drop(1))).toEqual(['!e2', 3, '!e4', 5]);
  });
});

describe('batch', () => {
  it('groups values, with a shorter final batch', async () => {
    const s = strop([1, 2, 3, 4, 5]).batch(2);
    expectTypeOf(s).toEqualTypeOf<Stream<number[]>>();
    expect(await s.toArray()).toEqual([[1, 2], [3, 4], [5]]);
    expect(await strop(gen(1, 2, 3)).batch(3).toArray()).toEqual([[1, 2, 3]]);
    expect(await strop([]).batch(3).toArray()).toEqual([]);
  });

  it('errors pass through immediately', async () => {
    expect(await everything(withErrors().batch(2))).toEqual(['!e2', [1, 3], '!e4', [5]]);
  });

  it('rejects batch(0)', () => {
    expect(() => strop([1]).batch(0)).toThrow(RangeError);
  });
});

describe('scan', () => {
  it('emits the memo then each accumulation', async () => {
    const s = strop([1, 2, 3]).scan('', (acc, x) => acc + x);
    expectTypeOf(s).toEqualTypeOf<Stream<string>>();
    expect(await s.toArray()).toEqual(['', '1', '12', '123']);
  });

  it('a throw in f is emitted, then the stream ends and the source is cancelled', async () => {
    const cleanup = vi.fn();
    async function* g() {
      try {
        yield* [1, 2, 3];
      } finally {
        cleanup();
      }
    }
    const s = strop(g()).scan(0, (acc, x) => {
      if (x === 2) throw new Error('two');
      return acc + x;
    });
    expect(await everything(s)).toEqual([0, 1, '!two']);
    expect(cleanup).toHaveBeenCalledOnce();
  });

  it('is lazy: take(3) only calls f twice', async () => {
    const f = vi.fn((a: number, b: number) => a + b);
    expect(await strop([1, 2, 3, 4]).scan(10, f).take(3).toArray()).toEqual([10, 11, 13]);
    expect(f).toHaveBeenCalledTimes(2);
  });
});

describe('reduce / collect', () => {
  it('reduce emits only the final accumulation', async () => {
    expect(await strop([1, 2, 3]).reduce(10, (a, x) => a + x).toArray()).toEqual([16]);
    expect(await strop(gen(1, 2)).reduce(0, (a, x) => a + x).toPromise()).toBe(3);
    expect(await strop<number>([]).reduce(7, (a, x) => a + x).toArray()).toEqual([7]);
  });

  it('a throw in f is emitted, then the stream ends without a result', async () => {
    const s = strop([1, 2, 3]).reduce(0, (acc, x) => {
      if (x === 2) throw new Error('two');
      return acc + x;
    });
    expect(await everything(s)).toEqual(['!two']);
  });

  it('reduce on an all-error stream still emits the memo', async () => {
    const s = strop([1]).map((): number => {
      throw new Error('x');
    });
    expect(await s.reduce(0, (a, x) => a + x).errors(() => {}).toArray()).toEqual([0]);
  });

  it('reduce passes errors through, then emits the result', async () => {
    expect(await everything(withErrors().reduce(0, (a, x) => a + x))).toEqual(['!e2', '!e4', 9]);
  });

  it('collect gathers every value into one array', async () => {
    const s = strop(gen('a', 'b')).collect();
    expectTypeOf(s).toEqualTypeOf<Stream<string[]>>();
    expect(await s.toArray()).toEqual([['a', 'b']]);
  });
});

describe('consume', () => {
  it('can emit several values per input', async () => {
    const s = strop([1, 2]).consume<number>({
      value(x, ctl) {
        ctl.push(x);
        ctl.push(x * 10);
        ctl.next();
      },
    });
    expect(await s.toArray()).toEqual([1, 10, 2, 20]);
  });

  it('handlers may respond asynchronously', async () => {
    const s = strop(gen(1, 2, 3)).consume<string>({
      value(x, ctl) {
        setTimeout(() => {
          ctl.push(`v${x}`);
          ctl.next();
        }, 1);
      },
    });
    expect(await s.toArray()).toEqual(['v1', 'v2', 'v3']);
  });

  it('defaults: errors forward and end ends', async () => {
    const s = withErrors().consume<number>({
      value(x, ctl) {
        ctl.push(-x);
        ctl.next();
      },
    });
    expect(await everything(s)).toEqual([-1, '!e2', -3, '!e4', -5]);
  });

  it('custom error and end handlers', async () => {
    const s = withErrors().consume<string>({
      value(_x, ctl) {
        ctl.next();
      },
      error(e, ctl) {
        ctl.push(e.message);
        ctl.next();
      },
      end(ctl) {
        ctl.push('done');
        ctl.end();
      },
    });
    expect(await s.toArray()).toEqual(['e2', 'e4', 'done']);
  });

  it('ending early cancels upstream', async () => {
    const onAbort = vi.fn();
    let i = 0;
    const s = strop<number>((ctl) => {
      ctl.signal.addEventListener('abort', onAbort);
      ctl.push(i++);
      ctl.next();
    }).consume<number>({
      value(x, ctl) {
        if (x === 2) return ctl.end();
        ctl.push(x);
        ctl.next();
      },
    });
    expect(await s.toArray()).toEqual([0, 1]);
    expect(onAbort).toHaveBeenCalledOnce();
  });

  it('a throwing value handler emits an error and continues', async () => {
    const s = strop([1, 2, 3]).consume<number>({
      value(x, ctl) {
        if (x === 2) throw new Error('two');
        ctl.push(x);
        ctl.next();
      },
    });
    expect(await everything(s)).toEqual([1, '!two', 3]);
  });

  it('pushing after end throws', async () => {
    const s = strop([1]).consume<number>({
      value(_x, ctl) {
        ctl.end();
        ctl.push(1);
      },
    });
    await expect(s.toArray()).rejects.toThrow(/after end/);
  });

  it('is stack-safe over long synchronous runs', async () => {
    const big = Array.from({ length: 200_000 }, (_, i) => i);
    const s = strop(big).consume<number>({
      value(x, ctl) {
        if (x % 2 === 0) ctl.push(x);
        ctl.next();
      },
    });
    expect((await s.toArray()).length).toBe(100_000);
  });
});

describe('curried forms', () => {
  it('compose with through', async () => {
    const out = await strop([1, 2, 3, 4, 5]).through(take(4)).through(batch(2)).toArray();
    expect(out).toEqual([
      [1, 2],
      [3, 4],
    ]);
  });
});
