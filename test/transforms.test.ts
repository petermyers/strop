/**
 * Ported from Highland's test suite (test/test.js), adapted to strop's API.
 * Deliberate differences from Highland are noted inline.
 */
import { describe, expect, expectTypeOf, it, vi } from 'vitest';
import { strop, type Stream } from '../src/index.ts';

/** Highland's `noValueOnError`: a stream holding only an error. */
const onlyError = (): Stream<number> =>
  strop([1]).map((): number => {
    throw new Error('x');
  });

/** Values and error messages, in order. */
const everything = <T>(s: Stream<T>): Promise<Array<T | string>> => s.errors((e) => `!${e.message}`).toArray();

/** Async source with a gap: 1, 2, then 3, 4 after 10ms. */
async function* gapped<T>(first: T[], second: T[]): AsyncGenerator<T> {
  yield* first;
  await new Promise((r) => setTimeout(r, 10));
  yield* second;
}

const docs = [
  { type: 'foo', name: 'wibble' },
  { type: 'foo', name: 'wobble' },
  { type: 'bar', name: '123' },
  { type: 'bar', name: 'asdf' },
  { type: 'baz', name: 'asdf' },
];

describe('tap', () => {
  it('calls f in order and passes values through', async () => {
    const seen: number[] = [];
    expect(await strop([1, 2, 3, 4]).tap((x) => seen.push(x * 2)).toArray()).toEqual([1, 2, 3, 4]);
    expect(seen).toEqual([2, 4, 6, 8]);
  });
  it('a throw replaces the value with an error', async () => {
    const s = strop([1, 2]).tap((x) => {
      if (x === 1) throw new Error('one');
    });
    expect(await everything(s)).toEqual(['!one', 2]);
  });
  it('passes errors through', async () => {
    expect(await onlyError().tap(() => {}).errors(() => {}).toArray()).toEqual([]);
  });
});

describe('reject', () => {
  it('drops matching values, sync and async', async () => {
    const isEven = (x: number) => x % 2 === 0;
    expect(await strop([1, 2, 3, 4]).reject(isEven).toArray()).toEqual([1, 3]);
    expect(await strop(gapped([1, 2], [3, 4])).reject(isEven).toArray()).toEqual([1, 3]);
  });
  it('narrows with a type guard', () => {
    expectTypeOf(strop<string | number>([]).reject((x): x is string => typeof x === 'string')).toEqualTypeOf<
      Stream<number>
    >();
  });
});

describe('compact', () => {
  it('drops falsy values', async () => {
    expect(await strop([0, 1, false, 3, undefined, null, 6, '', NaN]).compact().toArray()).toEqual([1, 3, 6]);
  });
  it('removes falsy types', () => {
    expectTypeOf(strop<string | null | undefined>([]).compact()).toEqualTypeOf<Stream<string>>();
  });
});

describe('pluck', () => {
  it('emits each value’s property', async () => {
    const s = strop([{ title: 'foo' }, { title: 'bar' }]).pluck('title');
    expectTypeOf(s).toEqualTypeOf<Stream<string>>();
    expect(await s.toArray()).toEqual(['foo', 'bar']);
  });
  it('a non-object value is an error; the stream continues', async () => {
    const s = strop<{ title: string }>([1 as never, { title: 'foo' }, null as never]).pluck('title');
    expect(await everything(s)).toEqual(['!Expected an object, got number', 'foo', '!Expected an object, got null']);
  });
});

describe('pick', () => {
  const dogs = [
    { breed: 'chihuahua', name: 'Princess', age: 5 },
    { breed: 'labrador', name: 'Rocky', age: 3 },
  ];
  it('picks the named properties', async () => {
    const s = strop(dogs).pick(['breed', 'age']);
    expectTypeOf(s).toEqualTypeOf<Stream<{ breed: string; age: number }>>();
    expect(await s.toArray()).toEqual([
      { breed: 'chihuahua', age: 5 },
      { breed: 'labrador', age: 3 },
    ]);
  });
  it('includes inherited properties and leaves out missing ones', async () => {
    const inherited = Object.create({ breed: 'pug', name: 'Pugsley' }) as { breed: string; name: string; age?: number };
    const out = await strop([inherited]).pick(['breed', 'age']).toArray();
    expect(out).toEqual([{ breed: 'pug' }]);
    expect(Object.keys(out[0] as object)).toEqual(['breed']);
  });
  it('keeps a property that is present but undefined', async () => {
    const out = await strop([{ breed: 'x', age: undefined }]).pick(['age']).toArray();
    expect(Object.hasOwn(out[0] as object, 'age')).toBe(true);
  });
  it('works on null-prototype objects', async () => {
    const o = Object.assign(Object.create(null) as { a: number }, { a: 1 });
    expect(await strop([o]).pick(['a']).toArray()).toEqual([{ a: 1 }]);
  });
});

describe('pickBy', () => {
  it('picks own enumerable properties matching the predicate', async () => {
    const s = strop([
      { a: 1, _a: 2 },
      { a: 1, _a: 3 },
    ]).pickBy((_v, key) => key.startsWith('_'));
    expect(await s.toArray()).toEqual([{ _a: 2 }, { _a: 3 }]);
  });
  it('passes values and keys; nothing matching gives {}', async () => {
    const s = strop([{ a: 1, b: { c: 2 } }, { a: 1, b: { c: 4 } }]).pickBy((v) => typeof v === 'object' && v.c > 3);
    expect(await s.toArray()).toEqual([{}, { b: { c: 4 } }]);
  });
  // Deliberate difference: Highland also walks the prototype chain (including Object.prototype's
  // built-ins) and non-enumerable properties. strop uses own enumerable properties, like Object.entries.
  it('ignores inherited and non-enumerable properties', async () => {
    const o = Object.create({ inherited: 1 }) as Record<string, number>;
    Object.defineProperty(o, 'hidden', { value: 2, enumerable: false });
    o['own'] = 3;
    expect(await strop([o]).pickBy(() => true).toArray()).toEqual([{ own: 3 }]);
  });
});

describe('where / findWhere', () => {
  it('filters by matching properties', async () => {
    expect(await strop(docs).where({ type: 'foo' }).toArray()).toEqual(docs.slice(0, 2));
    expect(await strop(docs).where({ type: 'bar', name: 'asdf' }).toArray()).toEqual([docs[3]]);
    expect(await strop(gapped(docs.slice(0, 2), docs.slice(2))).where({ name: 'asdf' }).toArray()).toEqual(docs.slice(3));
    expect(await strop(docs).where({ type: 'nope' }).toArray()).toEqual([]);
  });
  it('findWhere returns only the first match', async () => {
    expect(await strop(docs).findWhere({ type: 'bar' }).toArray()).toEqual([docs[2]]);
    expect(await strop(gapped(docs.slice(0, 2), docs.slice(2))).findWhere({ name: 'asdf' }).toArray()).toEqual([docs[3]]);
    expect(await strop(docs).findWhere({ type: 'nope' }).toArray()).toEqual([]);
  });
});

describe('find', () => {
  it('returns the first match and stops', async () => {
    expect(await strop(docs).find((d) => d.type === 'bar').toArray()).toEqual([docs[2]]);
    expect(await strop(gapped(docs.slice(0, 2), docs.slice(2))).find((d) => d.type === 'baz').toArray()).toEqual([
      docs[4],
    ]);
  });
  it('errors from the predicate do not count as a match', async () => {
    const s = strop([1, 2, 3, 4, 5]).find((x) => {
      if (x < 3) throw new Error(`no ${x}`);
      return true;
    });
    expect(await everything(s)).toEqual(['!no 1', '!no 2', 3]);
  });
});

describe('takeWhile', () => {
  it('ends at the first failing value, without emitting it', async () => {
    expect(await strop([1, 2, 3, 4]).takeWhile((x) => x < 3).toArray()).toEqual([1, 2]);
  });
  it('stops pulling from the source', async () => {
    let pulled = 0;
    const s = strop<number>((ctl) => {
      ctl.push(pulled++);
      ctl.next();
    });
    expect(await s.takeWhile((x) => x < 3).toArray()).toEqual([0, 1, 2]);
    expect(pulled).toBe(4);
  });
  it('errors pass through', async () => {
    const s = strop<number>((ctl) => {
      ctl.push(1);
      ctl.error(new Error('e'));
      ctl.push(3);
      ctl.push(4);
      ctl.end();
    });
    expect(await everything(s.takeWhile((x) => x < 4))).toEqual([1, '!e', 3]);
  });
});

describe('slice / head / last', () => {
  it('slices by index', async () => {
    expect(await strop([1, 2, 3, 4, 5]).slice(2, 6).toArray()).toEqual([3, 4, 5]);
    expect(await strop([1, 2, 3, 4, 5]).slice(2).toArray()).toEqual([3, 4, 5]);
    expect(await strop([1, 2, 3, 4, 5]).slice().toArray()).toEqual([1, 2, 3, 4, 5]);
  });
  it('errors pass through and are not counted', async () => {
    const s = strop<number>((ctl) => {
      ctl.push(1);
      ctl.error(new Error('e'));
      for (const x of [2, 3, 4, 5]) ctl.push(x);
      ctl.end();
    });
    expect(await everything(s.slice(2, 4))).toEqual(['!e', 3, 4]);
  });
  it('start >= end is empty and never pulls the source', async () => {
    const produce = vi.fn();
    expect(await strop<number>(produce).slice(3, 2).toArray()).toEqual([]);
    expect(produce).not.toHaveBeenCalled();
  });
  it('rejects negative or fractional indices', () => {
    expect(() => strop([1]).slice(-1, 1)).toThrow(RangeError);
    expect(() => strop([1]).slice(1, -1)).toThrow(RangeError);
  });
  it('head and last', async () => {
    expect(await strop([2, 1]).head().toArray()).toEqual([2]);
    expect(await strop([1, 2, 3, 4]).last().toArray()).toEqual([4]);
    expect(await strop([]).last().toArray()).toEqual([]);
    expect(await strop([undefined]).last().toArray()).toEqual([undefined]);
  });
});

describe('reduce1 / scan1', () => {
  const add = (a: number, b: number) => a + b;
  it('reduce1 seeds with the first value', async () => {
    expect(await strop([1, 2, 3, 4]).reduce1(add).toArray()).toEqual([10]);
    expect(await strop([1]).reduce1(add).toArray()).toEqual([1]);
    expect(await strop(gapped([1, 2], [3, 4])).reduce1(add).toArray()).toEqual([10]);
    expect(await strop<number>([]).reduce1(add).toArray()).toEqual([]);
  });
  it('reduce1: a throw ends the stream without a result', async () => {
    const s = strop([1, 2, 3, 4, 5]).reduce1((a, x) => {
      if (x === 3) throw new Error('three');
      return a + x;
    });
    expect(await everything(s)).toEqual(['!three']);
  });
  it('scan1 emits the first value then each accumulation', async () => {
    expect(await strop([1, 2, 3, 4]).scan1(add).toArray()).toEqual([1, 3, 6, 10]);
    expect(await strop([1]).scan1(add).toArray()).toEqual([1]);
    expect(await strop<number>([]).scan1(add).toArray()).toEqual([]);
  });
  it('scan1: a throw is emitted, then the end', async () => {
    const s = strop([1, 2, 3, 4, 5]).scan1((a, x) => {
      if (x === 3) throw new Error('three');
      return a + x;
    });
    expect(await everything(s)).toEqual([1, 3, '!three']);
  });
  it('scan1 is lazy', async () => {
    const f = vi.fn(add);
    expect(await strop([1, 2, 3, 4]).scan1(f).take(3).toArray()).toEqual([1, 3, 6]);
    expect(f.mock.calls).toEqual([
      [1, 2],
      [3, 3],
    ]);
  });
});

describe('append / intersperse', () => {
  it('append adds a value at the end, even to an empty stream', async () => {
    expect(await strop([1, 2, 3]).append(4).toArray()).toEqual([1, 2, 3, 4]);
    expect(await onlyError().append(1).errors(() => {}).toArray()).toEqual([1]);
    expectTypeOf(strop([1]).append('end')).toEqualTypeOf<Stream<number | string>>();
  });
  it('intersperse puts a separator between values only', async () => {
    expect((await strop(['ba', 'a', 'a']).intersperse('n').toArray()).join('')).toBe('banana');
    expect(await strop(['foo']).intersperse('n').toArray()).toEqual(['foo']);
    expect(await strop([]).intersperse('n').toArray()).toEqual([]);
    expect((await strop(gapped(['ba', 'a'], ['a'])).intersperse('n').toArray()).join('')).toBe('banana');
  });
});

describe('uniq / uniqBy', () => {
  it('uniq keeps the first of each value', async () => {
    expect(await strop(['blue', 'red', 'red', 'yellow', 'blue', 'red']).uniq().toArray()).toEqual([
      'blue',
      'red',
      'yellow',
    ]);
  });
  // Deliberate difference: Highland never deduplicates NaN; strop uses Set semantics.
  it('uniq treats NaN as equal to NaN', async () => {
    expect(await strop([NaN, 1, NaN]).uniq().toArray()).toEqual([NaN, 1]);
  });
  // Deliberate difference: Highland's uniqBy takes a comparator (O(n²)); strop takes a key function.
  it('uniqBy dedupes by key', async () => {
    const out = await strop(['blue', 'red', 'red', 'yellow', 'blue', 'red']).uniqBy((s) => s[1]).toArray();
    expect(out).toEqual(['blue', 'red']);
  });
  it('a throwing key function is an error for that value', async () => {
    const s = strop(['a', 'b', 'c']).uniqBy((x) => {
      if (x === 'b') throw new Error('b');
      return x;
    });
    expect(await everything(s)).toEqual(['a', '!b', 'c']);
  });
});

describe('sort / sortBy', () => {
  it('sort with a comparator', async () => {
    expect(await strop([5, 2, 4, 1, 3]).sort((a, b) => b - a).toArray()).toEqual([5, 4, 3, 2, 1]);
  });
  it('sort without one compares as strings, like Array.prototype.sort', async () => {
    expect(await strop(['e', 'a', 'd', 'c', 'b']).sort().toArray()).toEqual(['a', 'b', 'c', 'd', 'e']);
    expect(await strop([10, 9, 1]).sort().toArray()).toEqual([1, 10, 9]);
  });
  it('sortBy sorts by key, stably', async () => {
    const s = strop([
      { n: 'b', k: 2 },
      { n: 'a', k: 1 },
      { n: 'c', k: 2 },
    ]).sortBy((x) => x.k);
    expect(await s.pluck('n').toArray()).toEqual(['a', 'b', 'c']);
  });
  it('errors pass through', async () => {
    expect(await onlyError().sort().errors(() => {}).toArray()).toEqual([]);
  });
});

describe('group', () => {
  it('groups by property name or function', async () => {
    const expected = { foo: docs.slice(0, 2), bar: docs.slice(2, 4), baz: docs.slice(4) };
    expect(await strop(docs).group('type').toArray()).toEqual([expected]);
    expect(await strop(docs).group((d) => d.type).toArray()).toEqual([expected]);
  });
  it('types the result', () => {
    expectTypeOf(strop(docs).group('type')).toEqualTypeOf<Stream<Partial<Record<string, typeof docs>>>>();
  });
  it('primitives and missing properties', async () => {
    expect(await strop([1, 2, 'cat']).group((x) => x).toArray()).toEqual([{ 1: [1], 2: [2], cat: ['cat'] }]);
  });
  it('an empty or all-error stream gives {}', async () => {
    expect(await onlyError().group((x) => x).errors(() => {}).toArray()).toEqual([{}]);
  });
  it('a throwing key function ends the stream without a result', async () => {
    const s = strop([1, 2, 3, 4, 5]).group((x) => {
      if (x === 5) throw new Error('five');
      return x;
    });
    expect(await everything(s)).toEqual(['!five']);
  });
});

describe('stopOnError', () => {
  it('emits the first error, then ends', async () => {
    const s = strop<number>((ctl) => {
      ctl.push(1);
      ctl.error(new Error('one'));
      ctl.push(2);
      ctl.error(new Error('two'));
      ctl.end();
    });
    expect(await everything(s.stopOnError())).toEqual([1, '!one']);
  });
  it('passes everything through when there is no error', async () => {
    expect(await strop([1, 2, 3, 4]).stopOnError().toArray()).toEqual([1, 2, 3, 4]);
  });
  it('cancels the source', async () => {
    const cleanup = vi.fn();
    async function* g() {
      try {
        yield 1;
        throw new Error('boom');
      } finally {
        cleanup();
      }
    }
    expect(await everything(strop(g()).stopOnError())).toEqual([1, '!boom']);
    expect(cleanup).toHaveBeenCalledOnce();
  });
});

describe('otherwise', () => {
  it('uses the alternative only when the stream is empty', async () => {
    expect(await strop([1, 2, 3]).otherwise([4, 5, 6]).toArray()).toEqual([1, 2, 3]);
    expect(await strop<number>([]).otherwise([4, 5, 6]).toArray()).toEqual([4, 5, 6]);
    expect(await strop<number>([]).otherwise([]).toArray()).toEqual([]);
  });
  it('chains', async () => {
    expect(await strop([4, 5, 6]).otherwise([]).otherwise([]).toArray()).toEqual([4, 5, 6]);
    expect(await strop<number>([]).otherwise([4, 5, 6]).otherwise([]).toArray()).toEqual([4, 5, 6]);
    expect(await strop<number>([]).otherwise([]).otherwise([4, 5, 6]).toArray()).toEqual([4, 5, 6]);
  });
  it('works with async streams and redirected producers', async () => {
    expect(await strop(gapped<number>([], [1])).otherwise([2]).toArray()).toEqual([1]);
    expect(await strop(gapped<number>([], [])).otherwise(gapped([], [2])).toArray()).toEqual([2]);
    const redirect = (rest: number[]) => strop<number>((ctl) => ctl.next(strop(rest)));
    expect(await redirect([1, 2, 3]).otherwise([4]).toArray()).toEqual([1, 2, 3]);
    expect(await redirect([]).otherwise([4, 5, 6]).toArray()).toEqual([4, 5, 6]);
  });
  it('calls a function alternative lazily', async () => {
    const alt = vi.fn(() => [4, 5, 6]);
    expect(await strop([1, 2, 3]).otherwise(alt).toArray()).toEqual([1, 2, 3]);
    expect(alt).not.toHaveBeenCalled();
    expect(await strop<number>([]).otherwise(alt).toArray()).toEqual([4, 5, 6]);
    expect(alt).toHaveBeenCalledOnce();
  });
  it('errors do not count as values', async () => {
    expect(await onlyError().otherwise([7]).errors(() => {}).toArray()).toEqual([7]);
  });
});
