/**
 * Cancellation: stopping early (take, break, an error) must reach every source and stop
 * every timer, through every operator.
 */
import { PassThrough } from 'node:stream';
import { describe, expect, it, vi } from 'vitest';
import { strop, type Stream } from '../src/index.ts';

const delay = (ms: number) => new Promise((r) => setTimeout(r, ms));

/** An endless async source, one value every `ms`, that records when it is cleaned up. */
function endless(ms = 1) {
  const cleanup = vi.fn();
  const state = { started: false };
  async function* g() {
    state.started = true;
    try {
      for (let i = 1; ; i++) {
        await delay(ms);
        yield i;
      }
    } finally {
      cleanup();
    }
  }
  return { stream: strop(g()), cleanup, state };
}

type Op = [name: string, apply: (s: Stream<number>) => Stream<unknown>];

const operators: Op[] = [
  ['map', (s) => s.map((x) => x)],
  ['filter', (s) => s.filter(() => true)],
  ['errors', (s) => s.errors(() => 0)],
  ['scan', (s) => s.scan(0, (a, x) => a + x)],
  ['scan1', (s) => s.scan1((a, x) => a + x)],
  ['takeWhile', (s) => s.takeWhile(() => true)],
  ['batch', (s) => s.batch(1)],
  ['intersperse', (s) => s.intersperse(0)],
  ['uniq', (s) => s.uniq()],
  ['consume', (s) => s.consume<number>({ value: (x, ctl) => (ctl.push(x), ctl.next()) })],
  ['flatMap', (s) => s.flatMap((x) => [x])],
  ['flatMap (async inner)', (s) => s.flatMap(async (x) => x)],
  ['flatten', (s) => s.map((x) => [x]).flatten()],
  ['concat', (s) => s.concat([0])],
  ['merge', (s) => s.map((x) => [x]).merge()],
  ['mergeWithLimit', (s) => s.map((x) => [x]).mergeWithLimit(2)],
  ['parallel', (s) => s.map(async (x) => x).parallel(2)],
  ['zip', (s) => s.zip(strop([1, 2, 3]))],
  ['stopOnError', (s) => s.stopOnError()],
  ['otherwise', (s) => s.otherwise([0])],
  ['ratelimit', (s) => s.ratelimit(1, 1)],
  ['throttle', (s) => s.throttle(0)],
  ['debounce', (s) => s.debounce(0)],
  ['latest', (s) => s.latest()],
  ['batchWithTimeOrCount', (s) => s.batchWithTimeOrCount(1, 1)],
  ['fork', (s) => s.fork()],
  ['flatFilter', (s) => s.flatFilter(async () => true)],
];

describe('take(2) after an operator cancels the source', () => {
  it.each(operators)('%s', async (_name, apply) => {
    const { stream, cleanup } = endless(5);
    expect(await apply(stream).take(2).toArray()).toHaveLength(2);
    await vi.waitFor(() => expect(cleanup).toHaveBeenCalledOnce());
  });
});

describe('cancelling while an operator waits', () => {
  it.each(operators)('%s', async (_name, apply) => {
    const { stream, cleanup, state } = endless(5);
    const it = apply(stream)[Symbol.asyncIterator]();
    const first = it.next(); // may be in flight
    await it.return?.(); // cancel while waiting
    await first; // settles (as done, if it was still waiting)
    // A source that was never read (e.g. scan emits its seed first) has nothing to clean up.
    await vi.waitFor(() => expect(cleanup).toHaveBeenCalledTimes(state.started ? 1 : 0));
  });
});

describe('higher-order: errors in the outer stream', () => {
  const outer = () =>
    strop<number[]>((ctl) => {
      ctl.push([1]);
      ctl.error(new Error('outer'));
      ctl.push([2]);
      ctl.end();
    });
  const msgs = (s: Stream<number>) => s.errors((e) => e.message).toArray();

  it('ordered (parallel) keeps the error in position', async () => {
    expect(await msgs(outer().parallel(2))).toEqual([1, 'outer', 2]);
  });

  it('unordered (merge) passes it through', async () => {
    expect((await msgs(outer().merge())).sort()).toEqual([1, 2, 'outer'].sort());
  });

  it('async outer streams', async () => {
    async function* g() {
      yield [1];
      await delay(1);
      yield [2];
    }
    expect(await strop(g()).merge().toArray()).toEqual([1, 2]);
    expect(await strop(g()).parallel(2).toArray()).toEqual([1, 2]);
  });

  it('cancelling flatten mid-stream cancels every level', async () => {
    const { stream, cleanup } = endless();
    expect(await strop([[0, stream]]).flatten().take(3).toArray()).toEqual([0, 1, 2]);
    await vi.waitFor(() => expect(cleanup).toHaveBeenCalledOnce());
  });
});

describe('observe', () => {
  it('an observer that stops early does not affect the forks', async () => {
    const s = strop([1, 2, 3]);
    const seen = s.observe().take(1).toArray();
    expect(await s.fork().toArray()).toEqual([1, 2, 3]);
    expect(await seen).toEqual([1]);
  });
});

describe('signal on runs that finish', () => {
  it('each and pipe with a signal that never aborts', async () => {
    const signal = new AbortController().signal;
    const seen: number[] = [];
    await strop([1, 2]).each((x) => void seen.push(x), { signal });
    await strop(endless().stream.take(2)).each((x) => void seen.push(x), { signal });
    expect(seen).toEqual([1, 2, 1, 2]);
    const sink = new PassThrough({ objectMode: true });
    const out = sink.toArray();
    await strop(endless().stream.take(2)).pipe(sink, { signal });
    expect(await out).toEqual([1, 2]);
  });

  it('an already-aborted signal rejects each and pipe without starting', async () => {
    const produce = vi.fn();
    const signal = AbortSignal.abort(new Error('early'));
    await expect(strop<number>(produce).each(() => {}, { signal })).rejects.toThrow('early');
    await expect(strop<number>(produce).pipe(new PassThrough({ objectMode: true }), { signal })).rejects.toThrow('early');
    expect(produce).not.toHaveBeenCalled();
  });

  it('a non-Error reason is normalized', async () => {
    const controller = new AbortController();
    const run = endless().stream.toArray({ signal: controller.signal });
    controller.abort('bye');
    await expect(run).rejects.toMatchObject({ name: 'NonErrorThrown', cause: 'bye' });
  });
});

describe('values() and toNodeStream() with a signal', () => {
  it('values({ signal }): aborting rejects the waiting next() and cancels', async () => {
    const { stream, cleanup } = endless();
    const controller = new AbortController();
    const seen: number[] = [];
    const run = (async () => {
      for await (const x of stream.values({ signal: controller.signal })) seen.push(x);
    })();
    await delay(10);
    controller.abort(new Error('stop'));
    await expect(run).rejects.toThrow('stop');
    expect(seen.length).toBeGreaterThan(0);
    await vi.waitFor(() => expect(cleanup).toHaveBeenCalledOnce());
  });

  it('return() while next() waits settles it as done', async () => {
    const { stream, cleanup } = endless(5);
    const it = stream.values();
    const waiting = it.next();
    await it.return?.();
    expect(await waiting).toEqual({ done: true, value: undefined });
    expect(await it.next()).toEqual({ done: true, value: undefined });
    await vi.waitFor(() => expect(cleanup).toHaveBeenCalledOnce());
  });

  it('toNodeStream({ signal }) destroys the Readable and cancels', async () => {
    const { stream, cleanup } = endless();
    const controller = new AbortController();
    const readable = stream.toNodeStream({ signal: controller.signal });
    const reading = readable.toArray();
    await delay(10);
    controller.abort();
    await expect(reading).rejects.toMatchObject({ name: 'AbortError' });
    await vi.waitFor(() => expect(cleanup).toHaveBeenCalledOnce());
  });
});
