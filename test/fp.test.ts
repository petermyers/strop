/** Every curried operator behaves exactly like its method. */
import { describe, expect, it } from 'vitest';
import * as fp from '../src/fp.ts';
import { strop, type Stream, type Transform } from '../src/index.ts';

type Case = [name: string, input: () => Stream<any>, curried: Transform<any, any>, method: (s: Stream<any>) => Stream<any>];

const nums = () => strop([3, 1, 2, 0, 3, 5]);
const words = () => strop(['b', 'a', 'c']);
const objs = () =>
  strop([
    { id: 1, kind: 'x', on: true },
    { id: 2, kind: 'y', on: false },
    { id: 3, kind: 'x', on: true },
  ]);
const withErrors = () =>
  strop<number>((ctl) => {
    ctl.push(1);
    ctl.error(new RangeError('r'));
    ctl.push(2);
    ctl.error(new TypeError('t'));
    ctl.end();
  });
const nested = () => strop([[1, 2], [3]]);
class Boom extends Error {}

const cases: Case[] = [
  ['map', nums, fp.map((x: number) => x * 2), (s) => s.map((x: number) => x * 2)],
  ['filter', nums, fp.filter((x: number) => x > 1), (s) => s.filter((x: number) => x > 1)],
  ['reject', nums, fp.reject((x: number) => x > 1), (s) => s.reject((x: number) => x > 1)],
  ['errors', withErrors, fp.errors((e: Error) => e.message), (s) => s.errors((e) => e.message)],
  ['catchError', withErrors, fp.catchError(RangeError, () => -1), (s) => s.catch(RangeError, () => -1)],
  ['stopOnError', withErrors, fp.stopOnError(), (s) => s.stopOnError()],
  ['attempt', nums, fp.attempt((x: number) => 10 / x), (s) => s.attempt((x: number) => 10 / x)],
  ['unwrap', () => nums().attempt((x) => { if (x === 0) throw new Boom(); return x; }), fp.unwrap(), (s) => s.unwrap()],
  ['take', nums, fp.take(2), (s) => s.take(2)],
  ['drop', nums, fp.drop(2), (s) => s.drop(2)],
  ['batch', nums, fp.batch(4), (s) => s.batch(4)],
  ['scan', nums, fp.scan(0, (a: number, x: number) => a + x), (s) => s.scan(0, (a: number, x: number) => a + x)],
  ['reduce', nums, fp.reduce(0, (a: number, x: number) => a + x), (s) => s.reduce(0, (a: number, x: number) => a + x)],
  ['scan1', nums, fp.scan1((a: number, x: number) => a + x), (s) => s.scan1((a: number, x: number) => a + x)],
  ['reduce1', nums, fp.reduce1((a: number, x: number) => a + x), (s) => s.reduce1((a: number, x: number) => a + x)],
  ['collect', nums, fp.collect(), (s) => s.collect()],
  [
    'consume',
    nums,
    fp.consume<number, number>({ value: (x, ctl) => (ctl.push(x), ctl.next()) }),
    (s) => s.consume<number>({ value: (x, ctl) => (ctl.push(x), ctl.next()) }),
  ],
  ['flatMap', nums, fp.flatMap((x: number) => [x, x]), (s) => s.flatMap((x: number) => [x, x])],
  ['sequence', nested, fp.sequence(), (s) => s.sequence()],
  ['flatten', () => strop([1, [2, [3]]]), fp.flatten(), (s) => s.flatten()],
  ['concat', nums, fp.concat([9]), (s) => s.concat([9])],
  ['merge', nested, fp.merge(), (s) => s.merge()],
  ['mergeWithLimit', nested, fp.mergeWithLimit(1), (s) => s.mergeWithLimit(1)],
  ['parallel', nested, fp.parallel(2), (s) => s.parallel(2)],
  ['tap', nums, fp.tap(() => {}), (s) => s.tap(() => {})],
  ['compact', nums, fp.compact(), (s) => s.compact()],
  ['pluck', objs, fp.pluck('id'), (s) => s.pluck('id')],
  ['pick', objs, fp.pick(['id', 'kind']), (s) => s.pick(['id', 'kind'])],
  ['pickBy', objs, fp.pickBy((_v: unknown, k: string) => k !== 'on'), (s) => s.pickBy((_v: unknown, k: string) => k !== 'on')],
  ['where', objs, fp.where({ kind: 'x' }), (s) => s.where({ kind: 'x' })],
  ['find', nums, fp.find((x: number) => x > 2), (s) => s.find((x: number) => x > 2)],
  ['findWhere', objs, fp.findWhere({ on: false }), (s) => s.findWhere({ on: false })],
  ['takeWhile', nums, fp.takeWhile((x: number) => x > 0), (s) => s.takeWhile((x: number) => x > 0)],
  ['slice', nums, fp.slice(1, 3), (s) => s.slice(1, 3)],
  ['head', nums, fp.head(), (s) => s.head()],
  ['last', nums, fp.last(), (s) => s.last()],
  ['append', nums, fp.append('end'), (s) => s.append('end')],
  ['intersperse', words, fp.intersperse(','), (s) => s.intersperse(',')],
  ['uniq', nums, fp.uniq(), (s) => s.uniq()],
  ['uniqBy', objs, fp.uniqBy((o: { kind: string }) => o.kind), (s) => s.uniqBy((o: { kind: string }) => o.kind)],
  ['sort', words, fp.sort(), (s) => s.sort()],
  ['sortBy', objs, fp.sortBy((o: { id: number }) => -o.id), (s) => s.sortBy((o: { id: number }) => -o.id)],
  ['group (key)', objs, fp.group((o: { kind: string }) => o.kind), (s) => s.group((o: { kind: string }) => o.kind)],
  ['otherwise', () => strop([]), fp.otherwise([1]), (s) => s.otherwise([1])],
  ['zip', words, fp.zip([1, 2]), (s) => s.zip([1, 2])],
  ['zipAll', nested, fp.zipAll(), (s) => s.zipAll()],
  ['flatFilter', nums, fp.flatFilter(async (x: number) => x > 1), (s) => s.flatFilter(async (x: number) => x > 1)],
  ['splitBy', () => strop(['a-b', '-c']), fp.splitBy('-'), (s) => s.splitBy('-')],
  ['split', () => strop(['a\nb', '\nc\n']), fp.split(), (s) => s.split()],
  ['batchWithTimeOrCount', nums, fp.batchWithTimeOrCount(10, 2), (s) => s.batchWithTimeOrCount(10, 2)],
  ['ratelimit', nums, fp.ratelimit(100, 10), (s) => s.ratelimit(100, 10)],
  ['throttle', nums, fp.throttle(0), (s) => s.throttle(0)],
  ['debounce', nums, fp.debounce(0), (s) => s.debounce(0)],
  ['latest', nums, fp.latest(), (s) => s.latest()],
  ['pipeline', nums, fp.pipeline(fp.map((x: number) => x + 1), fp.filter((x: number) => x > 2)), (s) => s.map((x: number) => x + 1).filter((x: number) => x > 2)],
];

/** Values and error descriptions, in order. */
const outcome = (s: Stream<unknown>) => s.errors((e) => `!${e.constructor.name}:${e.message}`).toArray();

describe('curried operators', () => {
  it.each(cases)('%s matches its method', async (_name, input, curried, method) => {
    const viaCurried = await outcome(input().through(curried));
    const viaMethod = await outcome(method(input()));
    expect(viaCurried).toEqual(viaMethod);
  });

  it('covers every export of fp.ts', () => {
    const tested = new Set(cases.map(([name]) => name.split(' ')[0]));
    const exported = Object.keys(fp).filter((name) => typeof (fp as Record<string, unknown>)[name] === 'function');
    expect(exported.filter((name) => !tested.has(name))).toEqual([]);
  });
});
