import { describe, expect, expectTypeOf, it, vi } from 'vitest';
import { END, Pending, filter, map, pipeline, strop, take, type Stream, type Transform } from '../src/index.ts';

const delay = (ms: number) => new Promise((resolve) => setTimeout(resolve, ms));

async function* gen<T>(...values: T[]): AsyncGenerator<T> {
  for (const v of values) yield v;
}

describe('fork', () => {
  it('every fork sees every value', async () => {
    const s = strop([1, 2, 3]);
    const a = s.fork().map((x) => x * 2);
    const b = s.fork();
    expect(await Promise.all([a.toArray(), b.toArray()])).toEqual([
      [2, 4, 6],
      [1, 2, 3],
    ]);
  });

  it('works with async sources', async () => {
    const s = strop(gen('a', 'b'));
    const [a, b] = [s.fork(), s.fork()];
    expect(await Promise.all([a.toArray(), b.toArray()])).toEqual([
      ['a', 'b'],
      ['a', 'b'],
    ]);
  });

  it('the slowest fork sets the pace (shared backpressure)', async () => {
    let produced = 0;
    const s = strop<number>((ctl) => {
      ctl.push(++produced);
      ctl.next();
    });
    const fast = s.fork()[Symbol.asyncIterator]();
    const slow = s.fork()[Symbol.asyncIterator]();
    const fastFirst = fast.next();
    await delay(5);
    expect(produced).toBe(0); // the slow fork has not asked yet
    await slow.next();
    expect(await fastFirst).toEqual({ done: false, value: 1 });
    expect(produced).toBe(1);
    await fast.return?.();
    await slow.return?.();
  });

  it('the forked stream itself cannot be consumed', () => {
    const s = strop([1]);
    s.fork();
    expect(() => s.toArray()).toThrow(/forked: consume it through fork\(\) or observe\(\)/);
  });

  it('errors reach every fork', async () => {
    const s = strop<number>((ctl) => {
      ctl.push(1);
      ctl.error(new Error('bad'));
      ctl.end();
    });
    const msgs = (x: Stream<number>) => x.errors((e) => e.message).toArray();
    expect(await Promise.all([msgs(s.fork()), msgs(s.fork())])).toEqual([
      [1, 'bad'],
      [1, 'bad'],
    ]);
  });

  it('a fork that stops early no longer holds the others back', async () => {
    const s = strop([1, 2, 3, 4]);
    const short = s.fork().take(1);
    const full = s.fork();
    expect(await Promise.all([short.toArray(), full.toArray()])).toEqual([[1], [1, 2, 3, 4]]);
  });

  it('cancelling every fork cancels the source', async () => {
    const cleanup = vi.fn();
    async function* g() {
      try {
        for (let i = 0; ; i++) yield i;
      } finally {
        cleanup();
      }
    }
    const s = strop(g());
    await Promise.all([s.fork().take(2).toArray(), s.fork().take(3).toArray()]);
    expect(cleanup).toHaveBeenCalledOnce();
  });

  it('is stack-safe over long synchronous runs', async () => {
    const big = Array.from({ length: 100_000 }, (_, i) => i);
    const s = strop(big);
    const [a, b] = await Promise.all([s.fork().toArray(), s.fork().filter((x) => x % 2 === 0).toArray()]);
    expect(a.length).toBe(100_000);
    expect(b.length).toBe(50_000);
  });
});

describe('observe', () => {
  it('gets every value without driving or holding back the source', async () => {
    const s = strop([1, 2, 3]);
    const seen = s.observe();
    expect(await s.fork().toArray()).toEqual([1, 2, 3]); // completes without the observer reading
    expect(await seen.toArray()).toEqual([1, 2, 3]); // buffered
  });

  it('observers end when every fork is cancelled', async () => {
    const s = strop(gen(1, 2, 3, 4));
    const seen = s.observe();
    expect(await s.fork().take(2).toArray()).toEqual([1, 2]);
    expect(await seen.toArray()).toEqual([1, 2]);
  });

  it('an observer alone does not start the source', async () => {
    const produce = vi.fn();
    const s = strop<number>(produce);
    const seen = s.observe().toArray();
    await delay(5);
    expect(produce).not.toHaveBeenCalled();
    s.fork().take(0).toArray(); // cancels: ends the observer
    expect(await seen).toEqual([]);
  });
});

describe('pipeline', () => {
  it('composes transforms left to right with inferred types', async () => {
    const t = pipeline(
      map((s: string) => s.trim()),
      filter((s) => s.length > 0),
      map((s) => Number(s)),
      take(2),
    );
    expectTypeOf(t).toEqualTypeOf<Transform<string, number>>();
    expect(await strop([' 1', '', '2 ', '3']).through(t).toArray()).toEqual([1, 2]);
  });

  it('rejects mismatched steps', () => {
    // @ts-expect-error a string step cannot follow a number step
    pipeline(map((x: number) => x + 1), map((s: string) => s.trim()));
  });
});

describe('fork ordering', () => {
  it('an observer keeps order when a fork filters (re-entrant reads)', async () => {
    const s = strop(['login', 'click', 'logout']);
    const clicks = s.fork().filter((e) => e === 'click');
    const audit = s.observe();
    expect(await Promise.all([clicks.toArray(), audit.toArray()])).toEqual([
      ['click'],
      ['login', 'click', 'logout'],
    ]);
  });
});

describe('cancelling a waiting branch', () => {
  it('settles its pending read with END, and later reads end too', async () => {
    const produce = vi.fn();
    const s = strop<number>(produce); // never produces
    const fork = s.fork().toSource();
    const other = s.fork(); // keeps the hub alive
    const pending = fork.pull();
    expect(pending).toBeInstanceOf(Pending);
    const settled = new Promise((resolve) => (pending as Pending<number>).onSettle(resolve));
    fork.cancel();
    expect(await settled).toBe(END);
    expect(fork.pull()).toBe(END);
    other.destroy();
  });

  it('same for an observer', async () => {
    const s = strop([1, 2]);
    const obs = s.observe().toSource();
    const pending = obs.pull() as Pending<number>;
    const settled = new Promise((resolve) => pending.onSettle(resolve));
    obs.cancel();
    expect(await settled).toBe(END);
    expect(await s.fork().toArray()).toEqual([1, 2]);
  });
});
