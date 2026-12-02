/** Time-based operators, replaying the timelines from Highland's tests with fake timers. */
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import { strop, type Stream } from '../src/index.ts';

const END = Symbol('end');
type Event<T> = [time: number, value: T | Error | typeof END];

/** A stream that emits each event at its time (ms from the start). */
function timeline<T>(events: Array<Event<T>>): Stream<T> {
  return strop<T>((ctl) => {
    for (const [t, v] of events) {
      setTimeout(() => (v === END ? ctl.end() : v instanceof Error ? ctl.error(v) : ctl.push(v)), t);
    }
  });
}

/** Consume `s`, recording `[time, value]` for each value and `[time, '!message']` for errors. */
function record<T>(s: Stream<T>, consumerDelay = 0) {
  const out: Array<[number, T | string]> = [];
  const done = s
    .errors((e) => `!${e.message}`)
    .each(async (v) => {
      out.push([Math.round(performance.now() - start), v]);
      if (consumerDelay) await new Promise((r) => setTimeout(r, consumerDelay));
    });
  const start = performance.now();
  return { out, done };
}

beforeEach(() => {
  vi.useFakeTimers({ toFake: ['setTimeout', 'clearTimeout', 'setInterval', 'clearInterval', 'performance', 'Date'] });
});
afterEach(() => {
  vi.useRealTimers();
});

describe('ratelimit', () => {
  it('at most n values per window (Highland: ratelimit(2, 100))', async () => {
    const s = timeline<number>([[10, 1], [20, 2], [30, 3], [40, 4], [50, 5], [60, END]]);
    const { out, done } = record(s.ratelimit(2, 100));
    await vi.advanceTimersByTimeAsync(99);
    expect(out.map(([, v]) => v)).toEqual([1, 2]);
    await vi.advanceTimersByTimeAsync(51); // t=150
    expect(out.map(([, v]) => v)).toEqual([1, 2, 3, 4]);
    await vi.advanceTimersByTimeAsync(200);
    await done;
    expect(out).toEqual([[10, 1], [20, 2], [110, 3], [120, 4], [210, 5]]);
  });
  it('errors pass through and do not count', async () => {
    const s = timeline<number>([[0, 1], [0, new Error('e')], [0, 2], [0, 3], [0, END]]);
    const { out, done } = record(s.ratelimit(2, 100));
    await vi.advanceTimersByTimeAsync(300);
    await done;
    expect(out).toEqual([[0, 1], [0, '!e'], [0, 2], [100, 3]]);
  });
  it('validates arguments', () => {
    expect(() => strop([1]).ratelimit(0, 100)).toThrow(RangeError);
    expect(() => strop([1]).ratelimit(1, -1)).toThrow(RangeError);
  });
});

describe('throttle', () => {
  const every10 = () =>
    timeline<number>([...[10, 20, 30, 40, 50, 60, 70, 80].map((t): Event<number> => [t, t]), [90, END]]);
  it('keeps the first value per window, leading edge (Highland: throttle(50))', async () => {
    const { out, done } = record(every10().throttle(50));
    await vi.advanceTimersByTimeAsync(100);
    await done;
    expect(out).toEqual([[10, 10], [60, 60]]);
  });
  it('throttle(30)', async () => {
    const { out, done } = record(every10().throttle(30));
    await vi.advanceTimersByTimeAsync(100);
    await done;
    expect(out.map(([, v]) => v)).toEqual([10, 40, 70]);
  });
  it('errors pass through', async () => {
    const s = timeline<number>([[10, 1], [20, 2], [30, new Error('foo')], [30, new Error('bar')], [40, 4], [90, END]]);
    const { out, done } = record(s.throttle(50));
    await vi.advanceTimersByTimeAsync(100);
    await done;
    expect(out.map(([, v]) => v)).toEqual([1, '!foo', '!bar']);
  });
});

describe('debounce', () => {
  it('emits the last value of each burst (Highland: debounce(100))', async () => {
    const s = timeline<number | string>([
      [10, 1], [20, 1], [30, 1], [40, 1],
      [150, 2], [160, 2], [170, 2], [180, 'last'], [190, END],
    ]);
    const { out, done } = record(s.debounce(100));
    await vi.advanceTimersByTimeAsync(300);
    await done;
    expect(out).toEqual([[140, 1], [190, 'last']]);
  });
  it('does not re-emit a value at the end (Highland does)', async () => {
    const s = timeline<number>([[10, 1], [300, END]]);
    const { out, done } = record(s.debounce(100));
    await vi.advanceTimersByTimeAsync(400);
    await done;
    expect(out).toEqual([[110, 1]]);
  });
  it('errors pass through at once', async () => {
    const s = timeline<number>([[10, 1], [30, new Error('foo')], [40, 2], [200, END]]);
    const { out, done } = record(s.debounce(100));
    await vi.advanceTimersByTimeAsync(300);
    await done;
    expect(out).toEqual([[30, '!foo'], [140, 2]]);
  });
});

describe('latest', () => {
  it('a slow consumer gets the newest value each time', async () => {
    const s = timeline<number | string>([
      ...[10, 20, 30, 40, 50, 60, 70].map((t, i): Event<number> => [t, i + 1]),
      [80, 'last'], [90, END],
    ]);
    const { out, done } = record(s.latest(), 65);
    await vi.advanceTimersByTimeAsync(300);
    await done;
    expect(out).toEqual([[10, 1], [75, 7], [140, 'last']]);
  });
  it('emits errors first and never repeats a value', async () => {
    const s = timeline<number>([[10, 1], [20, new Error('foo')], [30, 2], [40, END]]);
    const { out, done } = record(s.latest(), 50);
    await vi.advanceTimersByTimeAsync(300);
    await done;
    expect(out).toEqual([[10, 1], [60, '!foo'], [110, 2]]); // the consumer is slow after each item, including the error
  });
});

describe('batchWithTimeOrCount', () => {
  it('emits when full or when the oldest value is ms old (Highland: (50, 2))', async () => {
    const s = timeline<number>([[10, 1], [20, 2], [30, 3], [100, 4], [110, 5], [120, 6], [130, END]]);
    const { out, done } = record(s.batchWithTimeOrCount(50, 2));
    await vi.advanceTimersByTimeAsync(200);
    await done;
    expect(out).toEqual([[20, [1, 2]], [80, [3]], [110, [4, 5]], [130, [6]]]);
  });
  it('errors pass through without flushing the batch', async () => {
    const s = timeline<number>([[10, 1], [20, new Error('e')], [30, 2], [40, END]]);
    const { out, done } = record(s.batchWithTimeOrCount(100, 5));
    await vi.advanceTimersByTimeAsync(200);
    await done;
    expect(out).toEqual([[20, '!e'], [40, [1, 2]]]);
  });
});

describe('ratelimit: the end is not delayed', () => {
  it('ends as soon as the source ends, even with the window full', async () => {
    const s = timeline<number>([[0, 1], [0, 2], [5, END]]);
    const { out, done } = record(s.ratelimit(2, 1000));
    await vi.advanceTimersByTimeAsync(10);
    await done;
    expect(out).toEqual([[0, 1], [0, 2]]);
  });
});
