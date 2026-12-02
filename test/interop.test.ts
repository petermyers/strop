/** Consuming and Node interop: each, done, toNodeStream, pipe, through(duplex), isStream. */
import { PassThrough, Readable, Transform, Writable } from 'node:stream';
import { createGunzip, createGzip } from 'node:zlib';
import { describe, expect, expectTypeOf, it, vi } from 'vitest';
import { isStream, strop, type Stream } from '../src/index.ts';

const delay = (ms: number) => new Promise((r) => setTimeout(r, ms));

/** A Writable that records what it receives, slowly (to exercise backpressure). */
function sink(options: { objectMode?: boolean; highWaterMark?: number; ms?: number } = {}) {
  const received: unknown[] = [];
  const writable = new Writable({
    objectMode: options.objectMode ?? true,
    highWaterMark: options.highWaterMark ?? 2,
    write(chunk, _enc, cb) {
      received.push(chunk);
      setTimeout(cb, options.ms ?? 0);
    },
  });
  return { writable, received };
}

describe('each', () => {
  it('calls f with each value, in order', async () => {
    const seen: number[] = [];
    await strop([1, 2, 3]).each((x) => seen.push(x));
    expect(seen).toEqual([1, 2, 3]);
  });
  it('waits for async f before reading the next value', async () => {
    let reads = 0;
    const s = strop<number>((ctl) => {
      ctl.push(++reads);
      if (reads === 3) ctl.end();
      else ctl.next();
    });
    const log: string[] = [];
    await s.each(async (x) => {
      log.push(`start ${x} (reads ${reads})`);
      await delay(2);
      log.push(`end ${x}`);
    });
    expect(log).toEqual(['start 1 (reads 1)', 'end 1', 'start 2 (reads 2)', 'end 2', 'start 3 (reads 3)', 'end 3']);
  });
  it('rejects on a stream error and cancels the source', async () => {
    const cleanup = vi.fn();
    async function* g() {
      try {
        yield 1;
        throw new Error('bad');
      } finally {
        cleanup();
      }
    }
    await expect(strop(g()).each(() => {})).rejects.toThrow('bad');
    expect(cleanup).toHaveBeenCalledOnce();
  });
  it('rejects if f throws or rejects, cancelling the source', async () => {
    const onAbort = vi.fn();
    const s = strop<number>((ctl) => {
      ctl.signal.addEventListener('abort', onAbort);
      ctl.push(1);
      ctl.next();
    });
    await expect(s.each(async () => Promise.reject(new Error('f failed')))).rejects.toThrow('f failed');
    expect(onAbort).toHaveBeenCalledOnce();
  });
});

describe('done', () => {
  it('runs the stream to the end', async () => {
    const seen: number[] = [];
    await strop([1, 2, 3]).tap((x) => seen.push(x)).done();
    expect(seen).toEqual([1, 2, 3]);
  });
  it('rejects on an error', async () => {
    await expect(strop(Promise.reject(new Error('x'))).done()).rejects.toThrow('x');
  });
});

describe('toNodeStream', () => {
  it('object mode by default', async () => {
    const r = strop([{ a: 1 }, { a: 2 }]).toNodeStream();
    expect(r.readableObjectMode).toBe(true);
    expect(await r.toArray()).toEqual([{ a: 1 }, { a: 2 }]);
  });
  it('byte mode with objectMode: false', async () => {
    const r = strop([Buffer.from('aa'), 'a']).toNodeStream({ objectMode: false });
    expect(Buffer.concat(await r.toArray()).toString()).toBe('aaa');
  });
  it('an error destroys the Readable with it', async () => {
    const r = strop(Promise.reject(new Error('boom'))).toNodeStream();
    await expect(r.toArray()).rejects.toThrow('boom');
  });
  it('round-trips through strop()', async () => {
    expect(await strop<number>(strop([1, 2]).toNodeStream()).toArray()).toEqual([1, 2]);
  });
});

describe('pipe', () => {
  it('writes every value and resolves when the destination finishes', async () => {
    const { writable, received } = sink();
    await strop(['a', 'b', 'c']).pipe(writable);
    expect(received).toEqual(['a', 'b', 'c']);
    expect(writable.writableFinished).toBe(true);
  });
  it('honours backpressure: the source is not read far ahead of a slow destination', async () => {
    let produced = 0;
    const s = strop<number>((ctl) => {
      ctl.push(produced++);
      if (produced === 50) ctl.end();
      else ctl.next();
    });
    const { writable, received } = sink({ highWaterMark: 1, ms: 2 });
    const done = s.pipe(writable);
    await delay(20);
    expect(produced - received.length).toBeLessThan(40); // Readable.from + Writable buffers are small
    await done;
    expect(received).toHaveLength(50);
  });
  it('{ end: false } leaves the destination open', async () => {
    const { writable } = sink();
    await strop([1]).pipe(writable, { end: false });
    expect(writable.writableEnded).toBe(false);
    writable.end();
  });
  it('rejects on a stream error and destroys the destination', async () => {
    const { writable } = sink();
    await expect(strop(Promise.reject(new Error('src'))).pipe(writable)).rejects.toThrow('src');
    expect(writable.destroyed).toBe(true);
  });
});

describe('through(duplex)', () => {
  it('passes values through a Node Transform', async () => {
    const parse = new Transform({
      objectMode: true,
      transform(chunk: string, _enc, cb) {
        cb(null, JSON.parse(chunk));
      },
    });
    const s = strop(['1', '2', '3']).through<number>(parse);
    expectTypeOf(s).toEqualTypeOf<Stream<number>>();
    expect(await s.toArray()).toEqual([1, 2, 3]);
  });
  it('round-trips gzip', async () => {
    const s = strop([Buffer.from('hello '), Buffer.from('world')]).through(createGzip()).through(createGunzip());
    expect(Buffer.concat((await s.toArray()) as Buffer[]).toString()).toBe('hello world');
  });
  it('an error in the transform comes out as an error', async () => {
    const parse = new Transform({
      objectMode: true,
      transform(chunk: string, _enc, cb) {
        try {
          cb(null, JSON.parse(chunk));
        } catch (e) {
          cb(e as Error);
        }
      },
    });
    await expect(strop(['1', '{']).through<number>(parse).toArray()).rejects.toThrow(SyntaxError);
  });
  it('an error in the source comes out as an error', async () => {
    await expect(strop(Promise.reject(new Error('src'))).through(new PassThrough({ objectMode: true })).toArray()).rejects.toThrow('src');
  });
  it('rejects a non-duplex', () => {
    expect(() => strop([1]).through(Readable.from([]) as never)).toThrow(TypeError);
  });
});

describe('isStream', () => {
  it('recognizes strop streams only', () => {
    expect(isStream(strop([1]))).toBe(true);
    expect(isStream(strop([1]).map((x) => x))).toBe(true);
    for (const x of [undefined, null, 123, {}, [], 'foo', Readable.from([])]) expect(isStream(x)).toBe(false);
  });
});

describe('pipe: destination closing', () => {
  it('rejects instead of hanging when the destination closes while we wait for drain', async () => {
    const dest = new Writable({
      objectMode: true,
      highWaterMark: 1,
      write(_chunk, _enc, cb) {
        setTimeout(cb, 50); // slow: forces a wait for 'drain'
      },
    });
    const cleanup = vi.fn();
    async function* g() {
      try {
        for (let i = 0; ; i++) yield i;
      } finally {
        cleanup();
      }
    }
    const piping = strop(g()).pipe(dest);
    await delay(5);
    dest.destroy(); // closed without an error
    await expect(piping).rejects.toMatchObject({ code: 'ERR_STREAM_PREMATURE_CLOSE' });
    expect(cleanup).toHaveBeenCalledOnce();
  });

  it('rejects if the destination is already destroyed', async () => {
    const dest = new PassThrough({ objectMode: true });
    dest.destroy();
    await expect(strop([1, 2]).pipe(dest)).rejects.toMatchObject({ code: 'ERR_STREAM_PREMATURE_CLOSE' });
  });
});

describe('signal', () => {
  /** An endless async source that records when it is cleaned up. */
  function endless() {
    const cleanup = vi.fn();
    async function* g() {
      try {
        for (let i = 0; ; i++) {
          await delay(1);
          yield i;
        }
      } finally {
        cleanup();
      }
    }
    return { stream: strop(g()), cleanup };
  }

  it('aborting rejects every consumer with the reason and cancels the stream', async () => {
    for (const run of [
      (s: Stream<number>, signal: AbortSignal) => s.toArray({ signal }),
      (s: Stream<number>, signal: AbortSignal) => s.done({ signal }),
      (s: Stream<number>, signal: AbortSignal) => s.toPromise({ signal }),
      (s: Stream<number>, signal: AbortSignal) => s.each(() => {}, { signal }),
      (s: Stream<number>, signal: AbortSignal) => s.pipe(new PassThrough({ objectMode: true }).resume(), { signal }),
    ]) {
      const { stream, cleanup } = endless();
      const controller = new AbortController();
      const reason = new Error('stop');
      const running = run(stream.filter((x) => x < 0), controller.signal); // no values: toPromise stays valid
      await delay(10);
      controller.abort(reason);
      await expect(running).rejects.toBe(reason);
      await vi.waitFor(() => expect(cleanup).toHaveBeenCalledOnce());
    }
  });

  it('AbortSignal.timeout rejects with a TimeoutError', async () => {
    const { stream } = endless();
    await expect(stream.toArray({ signal: AbortSignal.timeout(10) })).rejects.toMatchObject({ name: 'TimeoutError' });
  });

  it('an already-aborted signal never starts the source', async () => {
    const produce = vi.fn();
    const signal = AbortSignal.abort(new Error('early'));
    await expect(strop<number>(produce).toArray({ signal })).rejects.toThrow('early');
    expect(produce).not.toHaveBeenCalled();
  });

  it('a signal that never aborts changes nothing, and is released at the end', async () => {
    const controller = new AbortController();
    expect(await strop([1, 2, 3]).toArray({ signal: controller.signal })).toEqual([1, 2, 3]);
    expect(await strop(endless().stream.take(3)).toArray({ signal: controller.signal })).toEqual([0, 1, 2]);
    controller.abort(); // no effect on finished runs
  });
});

describe('toWebStream', () => {
  it('produces a typed web ReadableStream', async () => {
    const web = strop([1, 2, 3]).toWebStream();
    expectTypeOf(web).toEqualTypeOf<ReadableStream<number>>();
    expect(await Array.fromAsync(web)).toEqual([1, 2, 3]);
  });

  it('works as a fetch Response body', async () => {
    const body = strop(['a', 'b']).toWebStream().pipeThrough(new TextEncoderStream());
    expect(await new Response(body).text()).toBe('ab');
  });

  it('cancelling the web stream cancels the source', async () => {
    const cleanup = vi.fn();
    async function* g() {
      try {
        for (let i = 0; ; i++) yield i;
      } finally {
        cleanup();
      }
    }
    const reader = strop(g()).toWebStream().getReader();
    expect(await reader.read()).toEqual({ done: false, value: 0 });
    await reader.cancel();
    expect(cleanup).toHaveBeenCalledOnce();
  });

  it('an error errors the web stream', async () => {
    const web = strop(Promise.reject(new Error('bad'))).toWebStream();
    await expect(Array.fromAsync(web)).rejects.toThrow('bad');
  });

  it('round-trips through strop()', async () => {
    expect(await strop(strop([1, 2]).toWebStream()).toArray()).toEqual([1, 2]);
  });
});
