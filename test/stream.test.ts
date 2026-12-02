import { describe, expect, expectTypeOf, it, vi } from 'vitest';
import {
  END,
  NonErrorThrown,
  Stream,
  err,
  map,
  ok,
  strop,
  type Controller,
  type Result,
} from '../src/index.ts';

class ValidationError extends Error {
  readonly field: string;
  constructor(field: string) {
    super(`invalid ${field}`);
    this.field = field;
  }
}

async function* gen<T>(...values: T[]): AsyncGenerator<T> {
  for (const v of values) yield v;
}

describe('sources', () => {
  it('array', async () => {
    expect(await strop([1, 2, 3]).toArray()).toEqual([1, 2, 3]);
  });

  it('sync iterable (generator)', async () => {
    function* g() {
      yield 1;
      yield 2;
    }
    expect(await strop(g()).toArray()).toEqual([1, 2]);
  });

  it('async iterable', async () => {
    expect(await strop(gen('a', 'b')).toArray()).toEqual(['a', 'b']);
  });

  it('promise', async () => {
    expect(await strop(Promise.resolve(5)).toArray()).toEqual([5]);
  });

  it('rejected promise becomes an error', async () => {
    await expect(strop(Promise.reject(new Error('boom'))).toArray()).rejects.toThrow('boom');
  });

  it('a throwing iterator reports the error then ends', async () => {
    function* g() {
      yield 1;
      throw new Error('bad');
    }
    const seen: unknown[] = [];
    await strop(g())
      .errors((e) => e.message)
      .toArray()
      .then((v) => seen.push(...v));
    expect(seen).toEqual([1, 'bad']);
  });

  it('rejects unsupported input', () => {
    expect(() => strop(42 as never)).toThrow(TypeError);
  });

  it('strop(stream) is identity', () => {
    const s = strop([1]);
    expect(strop(s)).toBe(s);
  });
});

describe('producer (controller) sources', () => {
  it('is stack-safe for long synchronous runs after an async wait', async () => {
    let i = 0;
    const s = strop<number>((ctl) => {
      if (i === 0) {
        setTimeout(() => {
          ctl.push(i++);
          ctl.next();
        }, 1);
        return;
      }
      if (i >= 200_000) return ctl.end();
      ctl.push(i++);
      ctl.next();
    });
    expect((await s.filter((x) => x % 2 === 0).toArray()).length).toBe(100_000);
  });

  it('pushes values and ends', async () => {
    const s = strop<number>((ctl) => {
      ctl.push(1);
      ctl.push(2);
      ctl.end();
    });
    expect(await s.toArray()).toEqual([1, 2]);
  });

  it('is lazy and called again after next()', async () => {
    let calls = 0;
    const s = strop<number>((ctl) => {
      calls++;
      if (calls > 3) return ctl.end();
      ctl.push(calls);
      ctl.next();
    });
    expect(calls).toBe(0);
    expect(await s.toArray()).toEqual([1, 2, 3]);
    expect(calls).toBe(4);
  });

  it('supports async pushes', async () => {
    const s = strop<number>((ctl) => {
      setTimeout(() => {
        ctl.push(1);
        ctl.end();
      }, 1);
    });
    expect(await s.toArray()).toEqual([1]);
  });

  it('only calls produce again when more data is wanted (backpressure)', async () => {
    let calls = 0;
    const s = strop<number>((ctl) => {
      ctl.push(++calls);
      ctl.next();
    });
    const it = s[Symbol.asyncIterator]();
    await it.next();
    await it.next();
    expect(calls).toBe(2);
    await it.return?.();
  });

  it('next(rest) continues with another stream', async () => {
    const s = strop<number>((ctl) => {
      ctl.push(1);
      ctl.next(strop([2, 3]));
    });
    expect(await s.toArray()).toEqual([1, 2, 3]);
  });

  it('errors are in-band and do not end the stream', async () => {
    const s = strop<number>((ctl) => {
      ctl.push(1);
      ctl.error('oops');
      ctl.push(2);
      ctl.end();
    });
    const errors: Error[] = [];
    const values = await s.errors((e) => void errors.push(e)).toArray();
    expect(values).toEqual([1, 2]);
    expect(errors[0]).toBeInstanceOf(NonErrorThrown);
    expect(errors[0]?.cause).toBe('oops');
  });

  it('a throwing producer emits the error and ends', async () => {
    const s = strop<number>(() => {
      throw new Error('kaput');
    });
    await expect(s.toArray()).rejects.toThrow('kaput');
  });

  it('a rejecting async producer emits the error and ends', async () => {
    const s = strop<number>(async () => {
      throw new Error('async kaput');
    });
    await expect(s.toArray()).rejects.toThrow('async kaput');
  });

  it('pushing after end throws', () => {
    let ctl!: Controller<number>;
    const s = strop<number>((c) => {
      ctl = c;
      c.end();
    });
    s.toSource().pull();
    expect(() => ctl.push(1)).toThrow(/after end/);
  });

  it('aborts the signal on cancel', async () => {
    const onAbort = vi.fn();
    const s = strop<number>((ctl) => {
      ctl.signal.addEventListener('abort', onAbort);
      ctl.push(1);
      ctl.next();
    });
    for await (const _ of s) break;
    expect(onAbort).toHaveBeenCalledOnce();
  });
});

describe('laziness and ownership', () => {
  it('await using destroys the stream', async () => {
    const cleanup = vi.fn();
    {
      await using s = strop(
        (async function* () {
          try {
            yield 1;
          } finally {
            cleanup();
          }
        })(),
      );
      expect(await s.take(1).toArray()).toEqual([1]);
    }
    expect(cleanup).toHaveBeenCalledOnce();
    const produce = vi.fn();
    {
      await using _unused = strop<number>((ctl) => {
        ctl.signal.addEventListener('abort', produce);
      });
    }
    expect(produce).not.toHaveBeenCalled(); // never started, so nothing to abort
  });

  it('strings are rejected at compile time and at runtime', () => {
    // @ts-expect-error a string is not split into characters
    expect(() => strop('abc')).toThrow(TypeError);
    // @ts-expect-error nor in higher-order operators
    void strop([1]).flatMap((x) => String(x));
    expectTypeOf(strop(new Set(['a']))).toEqualTypeOf<Stream<string>>();
    expectTypeOf(strop([['a'], new Set(['b'])]).sequence()).toEqualTypeOf<Stream<string>>();
  });

  it('does nothing until consumed', () => {
    const f = vi.fn((x: number) => x);
    strop([1, 2]).map(f);
    expect(f).not.toHaveBeenCalled();
  });

  it('a stream can only be consumed once', () => {
    const s = strop([1]);
    s.map((x) => x);
    expect(() => s.map((x) => x)).toThrow(/already been consumed/);
  });

  it('sync pipelines run synchronously', () => {
    const src = strop([1, 2, 3]).map((x) => x * 2).toSource();
    expect([src.pull(), src.pull(), src.pull(), src.pull()]).toEqual([2, 4, 6, END]);
  });

  it('breaking out of for-await cancels the source', async () => {
    const cleanup = vi.fn();
    async function* g() {
      try {
        yield 1;
        yield 2;
      } finally {
        cleanup();
      }
    }
    for await (const _ of strop(g())) break;
    expect(cleanup).toHaveBeenCalledOnce();
  });

  it('destroy cancels an unconsumed stream', () => {
    const onAbort = vi.fn();
    const s = strop<number>((ctl) => ctl.signal.addEventListener('abort', onAbort));
    const src = s.toSource();
    src.pull();
    src.cancel();
    expect(onAbort).toHaveBeenCalledOnce();
  });
});

describe('map / filter', () => {
  it('map and filter compose', async () => {
    const out = await strop([1, 2, 3, 4])
      .map((x) => x * 10)
      .filter((x) => x > 15)
      .toArray();
    expect(out).toEqual([20, 30, 40]);
  });

  it('works across async sources', async () => {
    expect(await strop(gen(1, 2, 3, 4)).filter((x) => x % 2 === 0).map(String).toArray()).toEqual(['2', '4']);
  });

  it('filter skips long runs without stack overflow', async () => {
    const big = Array.from({ length: 200_000 }, (_, i) => i);
    expect(await strop(big).filter((x) => x === 199_999).toArray()).toEqual([199_999]);
  });

  it('a throw in map is an in-band error', async () => {
    const out = await strop([1, 2, 3])
      .map((x) => {
        if (x === 2) throw new Error('two');
        return x;
      })
      .errors(() => -1)
      .toArray();
    expect(out).toEqual([1, -1, 3]);
  });

  it('filter narrows with a type guard', () => {
    const s = strop<string | number>([1, 'a']).filter((x): x is string => typeof x === 'string');
    expectTypeOf(s).toEqualTypeOf<Stream<string>>();
  });

  it('curried operators work with through', async () => {
    const out = await strop([1, 2]).through(map((x: number) => x + 1)).toArray();
    expect(out).toEqual([2, 3]);
  });
});

describe('errors', () => {
  it('toArray rejects on the first error and cancels', async () => {
    const cleanup = vi.fn();
    async function* g() {
      try {
        yield 1;
        throw new Error('x');
      } finally {
        cleanup();
      }
    }
    await expect(strop(g()).toArray()).rejects.toThrow('x');
    expect(cleanup).toHaveBeenCalledOnce();
  });

  it('non-Error throws are normalized with cause', async () => {
    const e = await strop([1])
      .map(() => {
        throw 'str';
      })
      .toArray()
      .catch((e: unknown) => e);
    expect(e).toBeInstanceOf(NonErrorThrown);
    expect((e as Error).cause).toBe('str');
  });

  it('catch handles only matching classes, narrowed', async () => {
    const s = strop<number>((ctl) => {
      ctl.error(new ValidationError('name'));
      ctl.error(new TypeError('other'));
      ctl.end();
    });
    const fields: string[] = [];
    const caught = s.catch(ValidationError, (e) => {
      expectTypeOf(e).toEqualTypeOf<ValidationError>();
      fields.push(e.field);
    });
    await expect(caught.toArray()).rejects.toThrow(TypeError);
    expect(fields).toEqual(['name']);
  });

  it('the return value replaces the error, with its type inferred', async () => {
    const s = strop<number>((ctl) => {
      ctl.push(1);
      ctl.error(new Error('a'));
      ctl.end();
    }).errors((e) => e.message);
    expectTypeOf(s).toEqualTypeOf<Stream<number | string>>();
    expect(await s.toArray()).toEqual([1, 'a']);
  });

  it('returning nothing drops the error and keeps the stream type', async () => {
    const logged: string[] = [];
    const s = strop<number>((ctl) => {
      ctl.error(new Error('a'));
      ctl.push(2);
      ctl.end();
    }).errors((e) => {
      logged.push(e.message);
    });
    expectTypeOf(s).toEqualTypeOf<Stream<number>>();
    expect(await s.toArray()).toEqual([2]);
    expect(logged).toEqual(['a']);
  });

  it('conditional replacement infers the replacement type without undefined', () => {
    const s = strop([1]).errors((e) => (e.message === 'x' ? 0 : undefined));
    expectTypeOf(s).toEqualTypeOf<Stream<number>>();
  });

  it('throwing from a handler re-raises', async () => {
    const s = strop(Promise.reject(new Error('a'))).errors((e) => {
      throw new Error(`wrapped ${e.message}`);
    });
    await expect(s.toArray()).rejects.toThrow('wrapped a');
  });

  it('catch infers replacement type too', async () => {
    const s = strop<number>((ctl) => {
      ctl.error(new ValidationError('age'));
      ctl.end();
    }).catch(ValidationError, (e) => ({ field: e.field }));
    expectTypeOf(s).toEqualTypeOf<Stream<number | { field: string }>>();
    expect(await s.toArray()).toEqual([{ field: 'age' }]);
  });

  it('a throwing handler raises its error', async () => {
    const s = strop(Promise.reject(new Error('a'))).errors(() => {
      throw new Error('handler');
    });
    await expect(s.toArray()).rejects.toThrow('handler');
  });
});

describe('Result', () => {
  it('attempt captures throws as Err values', async () => {
    const s = strop([1, 2]).attempt((x) => {
      if (x === 2) throw new Error('no');
      return x * 2;
    });
    expectTypeOf(s).toEqualTypeOf<Stream<Result<number, Error>>>();
    const out = await s.toArray();
    expect(out[0]).toEqual(ok(2));
    expect(out[1]?.ok).toBe(false);
  });

  it('unwrap turns Errs into errors', async () => {
    const s = strop<Result<number, string>>([ok(1), err('bad'), ok(3)]).unwrap();
    expectTypeOf(s).toEqualTypeOf<Stream<number>>();
    const errors: Error[] = [];
    expect(await s.errors((e) => void errors.push(e)).toArray()).toEqual([1, 3]);
    expect(errors[0]?.cause).toBe('bad');
  });

  it('unwrap is only callable on streams of Results', () => {
    // @ts-expect-error not a stream of Results
    expect(() => strop([1]).unwrap()).not.toThrow();
  });
});

describe('toPromise', () => {
  it('resolves the single value, or undefined', async () => {
    expect(await strop([1]).toPromise()).toBe(1);
    expect(await strop([]).toPromise()).toBeUndefined();
  });

  it('rejects for more than one value', async () => {
    await expect(strop([1, 2]).toPromise()).rejects.toThrow(/more than one/);
  });
});
