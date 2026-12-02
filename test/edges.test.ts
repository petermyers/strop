/** Edge cases: rare branches in sources, operators, Node interop and the pull core. */
import { PassThrough, Writable } from 'node:stream';
import { describe, expect, it, vi } from 'vitest';
import { END, NonErrorThrown, Pending, Stream, strop, type Source } from '../src/index.ts';

const delay = (ms: number) => new Promise((r) => setTimeout(r, ms));

/** Values and error messages, in order. */
const everything = <T,>(s: Stream<T>) => s.errors((e) => `!${e.message}`).toArray();

function withErrors(): Stream<number> {
  return strop<number>((ctl) => {
    ctl.push(1);
    ctl.error(new Error('e'));
    ctl.push(2);
    ctl.end();
  });
}

describe('Pending', () => {
  it('settling twice keeps the first item', () => {
    const p = new Pending<number>();
    p.settle(1);
    p.settle(2);
    const seen: unknown[] = [];
    p.onSettle((x) => seen.push(x)); // registered after settling: runs at once
    expect(seen).toEqual([1]);
  });

  it('drain unwraps a Pending that is already settled', async () => {
    let n = 0;
    const source: Source<number> = {
      pull() {
        const p = new Pending<number>();
        p.settle(n < 3 ? n++ : END);
        return p;
      },
      cancel() {},
    };
    expect(await new Stream(source).toArray()).toEqual([0, 1, 2]);
  });
});

describe('NonErrorThrown', () => {
  it('describes strings as JSON and unprintable values by their tag', () => {
    expect(new NonErrorThrown('x').message).toBe('Non-Error value thrown: "x"');
    expect(new NonErrorThrown(Object.create(null)).message).toBe('Non-Error value thrown: [object Object]');
  });
});

describe('strop() input checks', () => {
  it('rejects objects that are not stream-like', () => {
    // @ts-expect-error not stream-like
    expect(() => strop({ a: 1 })).toThrow('Cannot create a stream from [object Object]');
  });

  it('higher-order operators turn non-stream-likes into errors', async () => {
    // @ts-expect-error a number is not stream-like
    const s = strop([1]).flatMap((x) => x);
    await expect(s.toArray()).rejects.toThrow('got number');
  });
});

describe('using', () => {
  it('cancels an unconsumed stream', () => {
    const cancel = vi.fn();
    {
      using _s = new Stream<number>({ pull: () => END, cancel });
    }
    expect(cancel).toHaveBeenCalledOnce();
  });
});

describe('sortBy', () => {
  it('orders by key, keeping equal keys in order', async () => {
    const people = ['d3', 'a1', 'c2', 'b1', 'e3', 'f2'].map((s) => ({ name: s[0], k: Number(s[1]) }));
    expect(await strop(people).sortBy((p) => p.k).map((p) => p.name).toArray()).toEqual(['a', 'b', 'c', 'f', 'd', 'e']);
    expect(await strop(['b', 'c', 'a']).sortBy((s) => s).toArray()).toEqual(['a', 'b', 'c']);
  });
});

describe('scan / takeWhile / flatten pass errors through', () => {
  it('scan', async () => {
    expect(await everything(withErrors().scan(0, (a, x) => a + x))).toEqual([0, 1, '!e', 3]);
  });

  it('takeWhile: errors, the end, and a throwing predicate', async () => {
    expect(await everything(withErrors().takeWhile(() => true))).toEqual([1, '!e', 2]);
    const s = strop([1, 2, 3]).takeWhile((x) => {
      if (x === 2) throw new Error('two');
      return true;
    });
    expect(await everything(s)).toEqual([1, '!two', 3]);
  });

  it('flatten', async () => {
    expect(await everything(withErrors().map((x) => [x]).flatten())).toEqual([1, '!e', 2]);
  });
});

describe('consume edge cases', () => {
  it('end() twice and next() after end() are ignored', async () => {
    const s = strop([1, 2]).consume<number>({
      value(x, ctl) {
        ctl.push(x);
        ctl.end();
        ctl.end();
        ctl.next();
      },
    });
    expect(await s.toArray()).toEqual([1]);
  });

  it('an end handler that throws without ending: the error, then the end', async () => {
    const s = strop([1]).consume<number>({
      value: (x, ctl) => (ctl.push(x), ctl.next()),
      end() {
        throw new Error('in end');
      },
    });
    expect(await everything(s)).toEqual([1, '!in end']);
  });
});

describe('parallel: cancelling with a finished slot', () => {
  it('cancels only the inner streams still running', async () => {
    const slow = new Promise<number>((r) => setTimeout(() => r(1), 20));
    expect(await strop([slow, Promise.resolve(2)]).parallel(2).take(1).toArray()).toEqual([1]);
  });
});

describe('latest / batchWithTimeOrCount timing branches', () => {
  it('latest: the end arrives while the consumer waits', async () => {
    const s = strop<number>((ctl) => {
      ctl.push(1);
      setTimeout(() => ctl.end(), 10);
    });
    expect(await s.latest().toArray()).toEqual([1]);
  });

  it('batchWithTimeOrCount: a read settles while the consumer is busy', async () => {
    async function* slow() {
      for (let i = 1; i <= 3; i++) {
        await delay(5);
        yield i;
      }
    }
    const batches: number[][] = [];
    await strop(slow())
      .batchWithTimeOrCount(1, 10)
      .each(async (b) => {
        batches.push(b);
        await delay(15); // reads keep settling meanwhile
      });
    expect(batches.flat()).toEqual([1, 2, 3]);
  });
});

describe('iterable sources', () => {
  it('cancelling a sync generator runs its finally', async () => {
    const cleanup = vi.fn();
    function* g() {
      try {
        for (let i = 0; ; i++) yield i;
      } finally {
        cleanup();
      }
    }
    expect(await strop(g()).take(2).toArray()).toEqual([0, 1]);
    expect(cleanup).toHaveBeenCalledOnce();
  });

  it('an async iterable whose [Symbol.asyncIterator]() throws', async () => {
    const bad: AsyncIterable<number> = {
      [Symbol.asyncIterator]() {
        throw new Error('no iterator');
      },
    };
    await expect(strop(bad).toArray()).rejects.toThrow('no iterator');
  });

  it('a rejecting return() on cancel is swallowed', async () => {
    let i = 0;
    const iterable: AsyncIterable<number> = {
      [Symbol.asyncIterator]: () => ({
        next: async () => ({ done: false, value: i++ }),
        return: async () => {
          throw new Error('return failed');
        },
      }),
    };
    expect(await strop(iterable).take(2).toArray()).toEqual([0, 1]);
    await delay(1); // no unhandled rejection
  });
});

describe('producer edge cases', () => {
  it('pushes, errors and next() after cancel are ignored', async () => {
    let saved: { push(x: number): void; error(e: unknown): void; next(): void } | undefined;
    const s = strop<number>((ctl) => {
      saved = ctl;
      ctl.push(1);
      ctl.next();
    });
    expect(await s.take(1).toArray()).toEqual([1]);
    expect(() => {
      saved?.push(2);
      saved?.error(new Error('late'));
      saved?.next();
    }).not.toThrow();
  });

  it('a throw after end() comes out before the end, if the end is not yet delivered', async () => {
    const s = strop<number>((ctl) => {
      ctl.push(1);
      ctl.end();
      throw new Error('after end');
    });
    expect(await everything(s)).toEqual([1, '!after end']);
  });

  it('a throw after next(rest) comes out before the rest', async () => {
    const s = strop<number>((ctl) => {
      ctl.next(strop([2]));
      throw new Error('after next');
    });
    expect(await everything(s)).toEqual(['!after next', 2]);
  });

  it('an async producer rejecting after the end was delivered is dropped', async () => {
    const s = strop<number>(async (ctl) => {
      ctl.push(1);
      ctl.end();
      throw new Error('after end');
    });
    expect(await s.toArray()).toEqual([1]);
  });

  it('next(rest) after end() throws', async () => {
    const s = strop<number>((ctl) => {
      ctl.end();
      ctl.next(strop([2]));
    });
    await expect(s.toArray()).rejects.toThrow('Cannot call next(rest) after end()');
  });
});

describe('fork and observe after the end', () => {
  it('branches added after the end get only the end; repeated reads stay ended', async () => {
    const s = strop([1]);
    expect(await s.fork().toArray()).toEqual([1]);
    expect(await s.fork().toArray()).toEqual([]);
    expect(await s.observe().toArray()).toEqual([]);
  });

  it('observer reads after the end, and cancelling a fork after the end', async () => {
    const s = strop([1]);
    const obs = s.observe().toSource();
    const fork = s.fork().toSource();
    await new Stream(fork).toArray().catch(() => {}); // consumes `fork` via a new stream
    expect(obs.pull()).toBe(1);
    expect(obs.pull()).toBe(END);
    expect(obs.pull()).toBe(END);
    fork.cancel(); // after the end: nothing to do
  });
});

describe('Node interop: Readable buffering', () => {
  it('hands out several buffered chunks before reading on', async () => {
    const readable = new PassThrough({ objectMode: true });
    const seen: number[] = [];
    const done = strop<number>(readable).each(async (x) => {
      seen.push(x);
      await delay(5); // chunks pile up meanwhile
    });
    for (const x of [1, 2, 3, 4]) readable.write(x);
    readable.end();
    await done;
    expect(seen).toEqual([1, 2, 3, 4]);
  });
});

describe('pipe: destination failures', () => {
  /** An endless, slow source. */
  const ticks = () =>
    strop<number>((ctl) => {
      setTimeout(() => {
        ctl.push(1);
        ctl.next();
      }, 2);
    });

  it('an error emitted while waiting on the source rejects', async () => {
    const dest = new PassThrough({ objectMode: true }).resume();
    dest.once('data', () => setImmediate(() => dest.destroy(new Error('closed with error')))); // between writes
    await expect(ticks().pipe(dest)).rejects.toThrow('closed with error');
  });

  it('an error while waiting for drain rejects', async () => {
    const dest = new Writable({
      objectMode: true,
      highWaterMark: 1,
      write(_chunk, _enc, cb) {
        setTimeout(() => cb(new Error('slow failure')), 5);
      },
    });
    await expect(strop([1, 2, 3]).pipe(dest)).rejects.toThrow('slow failure');
  });

  it('an error when finishing rejects (the source has already ended)', async () => {
    const dest = new Writable({
      objectMode: true,
      write(_chunk, _enc, cb) {
        cb();
      },
      final(cb) {
        cb(new Error('final failed'));
      },
    });
    await expect(strop([1]).pipe(dest)).rejects.toThrow('final failed');
  });
});

describe('signal: completion and cancel paths of the wrapper', () => {
  it('an async source that ends while a signal is attached', async () => {
    async function* g() {
      yield 1;
      await delay(1);
      yield 2;
    }
    const seen: number[] = [];
    await strop(g()).each((x) => void seen.push(x), { signal: new AbortController().signal });
    expect(seen).toEqual([1, 2]);
  });

  it('each cancels through the wrapper when f throws', async () => {
    const cleanup = vi.fn();
    async function* g() {
      try {
        yield 1;
        yield 2;
      } finally {
        cleanup();
      }
    }
    const run = strop(g()).each(
      () => {
        throw new Error('f failed');
      },
      { signal: new AbortController().signal },
    );
    await expect(run).rejects.toThrow('f failed');
    await vi.waitFor(() => expect(cleanup).toHaveBeenCalledOnce());
  });
});
