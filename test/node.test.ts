import { Readable } from 'node:stream';
import { describe, expect, expectTypeOf, it } from 'vitest';
import { Stream, strop } from '../src/index.ts';

describe('Node Readable source', () => {
  it('reads an object-mode Readable', async () => {
    const s = strop<number>(Readable.from([1, 2, 3]));
    expect(await s.map((x) => x * 2).toArray()).toEqual([2, 4, 6]);
  });

  it('defaults to Buffer | string chunks', async () => {
    const s = strop(Readable.from(Buffer.from('hello'), { objectMode: false }));
    expectTypeOf(s).toEqualTypeOf<Stream<Buffer | string>>();
    expect(Buffer.concat((await s.toArray()) as Buffer[]).toString()).toBe('hello');
  });

  it('reads from an async-generator-backed Readable', async () => {
    async function* g() {
      for (let i = 0; i < 100; i++) yield i;
    }
    expect((await strop<number>(Readable.from(g())).toArray()).length).toBe(100);
  });

  it('turns a stream error into an error', async () => {
    const r = new Readable({ objectMode: true, read() {} });
    r.push(1);
    setTimeout(() => r.destroy(new Error('disk on fire')), 1);
    await expect(strop<number>(r).toArray()).rejects.toThrow('disk on fire');
  });

  it('applies backpressure: does not drain the source ahead of demand', async () => {
    let produced = 0;
    const r = new Readable({
      objectMode: true,
      highWaterMark: 4,
      read() {
        this.push(produced++);
      },
    });
    const it = strop<number>(r)[Symbol.asyncIterator]();
    await it.next();
    await new Promise((resolve) => setTimeout(resolve, 10));
    expect(produced).toBeLessThan(10);
    await it.return?.();
    expect(r.destroyed).toBe(true);
  });
});
