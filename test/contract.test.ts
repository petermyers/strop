/**
 * The pull protocol, checked for every operator and source: after END every pull returns
 * END; cancel() is idempotent, also after END and before the first pull.
 */
import { describe, expect, it } from 'vitest';
import { END, Pending, strop, type Item, type Source, type Stream } from '../src/index.ts';

async function* asyncGen(): AsyncGenerator<number> {
  yield* [1, 2, 3];
}

const inputs: Array<[name: string, make: () => Stream<number>]> = [
  ['array', () => strop([1, 2, 3])],
  ['sync generator', () => strop((function* () { yield* [1, 2, 3]; })())],
  ['async generator', () => strop(asyncGen())],
  ['producer', () => strop<number>((ctl) => { ctl.push(1); ctl.push(2); ctl.push(3); ctl.end(); })],
  ['promise', () => strop(Promise.resolve(1))],
];

const operators: Array<[name: string, apply: (s: Stream<number>) => Stream<unknown>]> = [
  ['none', (s) => s],
  ['map', (s) => s.map((x) => x)],
  ['filter', (s) => s.filter(() => true)],
  ['errors', (s) => s.errors(() => 0)],
  ['take', (s) => s.take(2)],
  ['drop', (s) => s.drop(1)],
  ['scan', (s) => s.scan(0, (a, x) => a + x)],
  ['reduce', (s) => s.reduce(0, (a, x) => a + x)],
  ['takeWhile', (s) => s.takeWhile(() => true)],
  ['otherwise', (s) => s.otherwise([0])],
  ['batch', (s) => s.batch(2)],
  ['last', (s) => s.last()],
  ['intersperse', (s) => s.intersperse(0)],
  ['stopOnError', (s) => s.stopOnError()],
  ['consume', (s) => s.consume<number>({ value: (x, ctl) => (ctl.push(x), ctl.next()) })],
  ['flatMap', (s) => s.flatMap((x) => [x])],
  ['flatten', (s) => s.map((x) => [x]).flatten()],
  ['concat', (s) => s.concat([4])],
  ['merge', (s) => s.map((x) => [x]).merge()],
  ['parallel', (s) => s.map(async (x) => x).parallel(2)],
  ['zip', (s) => s.zip([1, 2, 3, 4])],
  ['zipAll', (s) => strop([s, strop([1, 2, 3, 4])]).zipAll()],
  ['fork', (s) => s.fork()],
  ['observe', (s) => {
    const seen = s.observe();
    void s.fork().done();
    return seen;
  }],
  ['ratelimit', (s) => s.ratelimit(10, 1)],
  ['throttle', (s) => s.throttle(0)],
  ['debounce', (s) => s.debounce(0)],
  ['latest', (s) => s.latest()],
  ['batchWithTimeOrCount', (s) => s.batchWithTimeOrCount(1, 2)],
];

function settle<T>(pulled: Item<T> | Pending<T>): Promise<Item<T>> | Item<T> {
  if (!(pulled instanceof Pending)) return pulled;
  return new Promise((resolve) => {
    const listen = (x: Item<T> | Pending<T>) => (x instanceof Pending ? x.onSettle(listen) : resolve(x));
    pulled.onSettle(listen);
  });
}

async function readToEnd(source: Source<unknown>): Promise<void> {
  for (let i = 0; i < 100; i++) if ((await settle(source.pull())) === END) return;
  throw new Error('no END');
}

describe.each(inputs)('%s input', (_input, make) => {
  it.each(operators)('%s: pull after END is END; cancel is idempotent', async (_op, apply) => {
    const source = apply(make()).toSource();
    await readToEnd(source);
    expect(source.pull()).toBe(END);
    source.cancel();
    source.cancel();
    expect(source.pull()).toBe(END);
  });

  it.each(operators)('%s: cancel before the first pull, twice', (_op, apply) => {
    const source = apply(make()).toSource();
    source.cancel();
    expect(() => source.cancel()).not.toThrow();
  });
});
