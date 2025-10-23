import { describe, it, expect } from 'vitest';
import { Stream } from '../../src/core/stream';

describe('Stream', () => {
  describe('Static Constructors', () => {
    it('should create stream from array', async () => {
      const s = new Stream([1, 2, 3]);
      const result = await s.toArray();

      expect(result.ok).toBe(true);
      if (result.ok) {
        expect(result.value).toEqual([1, 2, 3]);
      }
    });

    it('should create stream with Stream.of', async () => {
      const s = Stream.of(42);
      const result = await s.toArray();

      expect(result.ok).toBe(true);
      if (result.ok) {
        expect(result.value).toEqual([42]);
      }
    });

    it('should create stream from error with Stream.fromError', async () => {
      const error = new Error('test error');
      const s = Stream.fromError(error);
      const result = await s.toArray();

      expect(result.ok).toBe(false);
      if (!result.ok) {
        expect(result.error).toBe(error);
      }
    });

    it('should create empty stream with Stream.empty', async () => {
      const s = Stream.empty();
      const result = await s.toArray();

      expect(result.ok).toBe(true);
      if (result.ok) {
        expect(result.value).toEqual([]);
      }
    });

    it('should create stream from promise', async () => {
      const s = new Stream(Promise.resolve(42));
      const result = await s.toArray();

      expect(result.ok).toBe(true);
      if (result.ok) {
        expect(result.value).toEqual([42]);
      }
    });

    it('should handle rejected promise', async () => {
      const error = new Error('promise rejected');
      const s = new Stream(Promise.reject(error));
      const result = await s.toArray();

      expect(result.ok).toBe(false);
      if (!result.ok) {
        expect(result.error).toBe(error);
      }
    });
  });

  describe('Core Operations', () => {
    it('should map values', async () => {
      const s = new Stream([1, 2, 3]).map(x => x * 2);
      const result = await s.toArray();

      expect(result.ok).toBe(true);
      if (result.ok) {
        expect(result.value).toEqual([2, 4, 6]);
      }
    });

    it('should filter values', async () => {
      const s = new Stream([1, 2, 3, 4]).filter(x => x % 2 === 0);
      const result = await s.toArray();

      expect(result.ok).toBe(true);
      if (result.ok) {
        expect(result.value).toEqual([2, 4]);
      }
    });

    it('should reduce values', async () => {
      const s = new Stream([1, 2, 3, 4]);
      const result = await s.reduce(0, (acc, x) => acc + x);

      expect(result.ok).toBe(true);
      if (result.ok) {
        expect(result.value).toBe(10);
      }
    });

    it('should flatMap values', async () => {
      const s = new Stream([1, 2, 3]).flatMap(x => Stream.of(x * 2));
      const result = await s.toArray();

      expect(result.ok).toBe(true);
      if (result.ok) {
        expect(result.value).toEqual([2, 4, 6]);
      }
    });

    it('should handle errors in map', async () => {
      const s = new Stream([1, 2, 3]).map(() => {
        throw new Error('map error');
      });
      const result = await s.toArray();

      expect(result.ok).toBe(false);
    });

    it('should handle errors in filter', async () => {
      const s = new Stream([1, 2, 3]).filter(() => {
        throw new Error('filter error');
      });
      const result = await s.toArray();

      expect(result.ok).toBe(false);
    });
  });

  describe('Transformations', () => {
    it('should take first n values', async () => {
      const s = new Stream([1, 2, 3, 4, 5]).take(3);
      const result = await s.toArray();

      expect(result.ok).toBe(true);
      if (result.ok) {
        expect(result.value).toEqual([1, 2, 3]);
      }
    });

    it('should drop first n values', async () => {
      const s = new Stream([1, 2, 3, 4, 5]).drop(2);
      const result = await s.toArray();

      expect(result.ok).toBe(true);
      if (result.ok) {
        expect(result.value).toEqual([3, 4, 5]);
      }
    });

    it('should batch values', async () => {
      const s = new Stream([1, 2, 3, 4, 5]).batch(2);
      const result = await s.toArray();

      expect(result.ok).toBe(true);
      if (result.ok) {
        expect(result.value).toEqual([[1, 2], [3, 4], [5]]);
      }
    });

    it('should scan values', async () => {
      const s = new Stream([1, 2, 3, 4]).scan(0, (acc, x) => acc + x);
      const result = await s.toArray();

      expect(result.ok).toBe(true);
      if (result.ok) {
        expect(result.value).toEqual([1, 3, 6, 10]);
      }
    });

    it('should pluck property', async () => {
      const s = new Stream([{ x: 1 }, { x: 2 }, { x: 3 }]).pluck('x');
      const result = await s.toArray();

      expect(result.ok).toBe(true);
      if (result.ok) {
        expect(result.value).toEqual([1, 2, 3]);
      }
    });

    it('should filter by where', async () => {
      const s = new Stream([
        { type: 'a', value: 1 },
        { type: 'b', value: 2 },
        { type: 'a', value: 3 }
      ]).where({ type: 'a' });
      const result = await s.toArray();

      expect(result.ok).toBe(true);
      if (result.ok) {
        expect(result.value).toEqual([
          { type: 'a', value: 1 },
          { type: 'a', value: 3 }
        ]);
      }
    });

    it('should compact falsy values', async () => {
      const s = new Stream([1, null, 2, undefined, 3, 0]).compact();
      const result = await s.toArray();

      expect(result.ok).toBe(true);
      if (result.ok) {
        expect(result.value).toEqual([1, 2, 3]);
      }
    });
  });

  describe('Higher-order Operations', () => {
    it('should flatten nested streams', async () => {
      const s = new Stream([
        Stream.of(1),
        Stream.of(2),
        Stream.of(3)
      ]).flatten();
      const result = await s.toArray();

      expect(result.ok).toBe(true);
      if (result.ok) {
        expect(result.value).toEqual([1, 2, 3]);
      }
    });

    it('should process streams in series', async () => {
      const values: number[] = [];
      const s = new Stream([
        Stream.of(1),
        Stream.of(2),
        Stream.of(3)
      ]).series();

      await s.each(x => values.push(x));
      expect(values).toEqual([1, 2, 3]);
    });

    it('should concat streams', async () => {
      const s1 = new Stream([1, 2, 3]);
      const s2 = new Stream([4, 5, 6]);
      const result = await s1.concat(s2).toArray();

      expect(result.ok).toBe(true);
      if (result.ok) {
        expect(result.value).toEqual([1, 2, 3, 4, 5, 6]);
      }
    });

    it('should handle errors in series', async () => {
      const s = new Stream([
        Stream.of(1),
        Stream.fromError(new Error('test')),
        Stream.of(3)
      ]).series();

      const result = await s.toArray();
      expect(result.ok).toBe(false);
    });
  });

  describe('Consumption Methods', () => {
    it('should convert to array', async () => {
      const s = new Stream([1, 2, 3]);
      const result = await s.toArray();

      expect(result.ok).toBe(true);
      if (result.ok) {
        expect(result.value).toEqual([1, 2, 3]);
      }
    });

    it('should convert to promise', async () => {
      const s = Stream.of(42);
      const result = await s.toPromise();

      expect(result.ok).toBe(true);
      if (result.ok) {
        expect(result.value).toBe(42);
      }
    });

    it('should error on toPromise with multiple values', async () => {
      const s = new Stream([1, 2, 3]);
      const result = await s.toPromise();

      expect(result.ok).toBe(false);
    });

    it('should iterate with each', async () => {
      const values: number[] = [];
      const s = new Stream([1, 2, 3]);

      await s.each(x => values.push(x));
      expect(values).toEqual([1, 2, 3]);
    });

    it('should throw error in each on error stream', async () => {
      const s = Stream.fromError(new Error('test'));

      await expect(s.each(() => {})).rejects.toThrow('test');
    });
  });

  describe('Error Handling', () => {
    it('should handle errors with errors method', async () => {
      const errors: Error[] = [];
      const s = new Stream([1, 2, 3])
        .map(x => {
          if (x === 2) throw new Error('error at 2');
          return x;
        })
        .errors((error, push) => {
          errors.push(error as Error);
          push({ type: 'value', value: 0 });
        });

      const result = await s.toArray();
      expect(result.ok).toBe(true);
      if (result.ok) {
        expect(result.value).toEqual([1, 0, 3]);
      }
      expect(errors).toHaveLength(1);
      expect(errors[0].message).toBe('error at 2');
    });
  });

  describe('Async Iteration', () => {
    it('should support for await...of', async () => {
      const s = new Stream([1, 2, 3]);
      const values: number[] = [];

      for await (const result of s) {
        if (result.ok) {
          values.push(result.value);
        }
      }

      expect(values).toEqual([1, 2, 3]);
    });
  });

  describe('Through', () => {
    it('should pipe through transform function', async () => {
      const transform = (s: Stream<number>) => s.map(x => x * 2);
      const s = new Stream([1, 2, 3]).through(transform);
      const result = await s.toArray();

      expect(result.ok).toBe(true);
      if (result.ok) {
        expect(result.value).toEqual([2, 4, 6]);
      }
    });
  });

  describe('Group', () => {
    it('should group by property name', async () => {
      const data = [
        { type: 'a', value: 1 },
        { type: 'b', value: 2 },
        { type: 'a', value: 3 },
        { type: 'c', value: 4 },
        { type: 'b', value: 5 }
      ];

      const s = new Stream(data).group('type');
      const result = await s.toArray();

      expect(result.ok).toBe(true);
      if (result.ok) {
        expect(result.value).toHaveLength(1);
        const grouped = result.value[0];
        expect(grouped).toEqual({
          a: [
            { type: 'a', value: 1 },
            { type: 'a', value: 3 }
          ],
          b: [
            { type: 'b', value: 2 },
            { type: 'b', value: 5 }
          ],
          c: [
            { type: 'c', value: 4 }
          ]
        });
      }
    });

    it('should group by function', async () => {
      const numbers = [1, 2, 3, 4, 5, 6, 7, 8, 9, 10];
      const s = new Stream(numbers).group(n => n % 3);
      const result = await s.toArray();

      expect(result.ok).toBe(true);
      if (result.ok) {
        expect(result.value).toHaveLength(1);
        const grouped = result.value[0];
        expect(grouped).toEqual({
          0: [3, 6, 9],
          1: [1, 4, 7, 10],
          2: [2, 5, 8]
        });
      }
    });

    it('should group strings by length', async () => {
      const words = ['a', 'bb', 'ccc', 'dd', 'e', 'fff'];
      const s = new Stream(words).group(w => w.length);
      const result = await s.toArray();

      expect(result.ok).toBe(true);
      if (result.ok) {
        expect(result.value).toHaveLength(1);
        const grouped = result.value[0];
        expect(grouped).toEqual({
          1: ['a', 'e'],
          2: ['bb', 'dd'],
          3: ['ccc', 'fff']
        });
      }
    });

    it('should handle empty stream', async () => {
      const s = new Stream<{ type: string }>([] as { type: string }[]).group('type');
      const result = await s.toArray();

      expect(result.ok).toBe(true);
      if (result.ok) {
        expect(result.value).toHaveLength(1);
        expect(result.value[0]).toEqual({});
      }
    });
  });

  describe('Throttle', () => {
    it('should delay values to maintain rate limit', async () => {
      const stream = new Stream([1, 2, 3, 4, 5]);
      const throttled = stream.throttle(2, 100); // 2 per 100ms

      const startTime = Date.now();
      const result = await throttled.toArray();
      const duration = Date.now() - startTime;

      expect(result.ok).toBe(true);
      if (result.ok) {
        // All values should eventually pass through
        expect(result.value).toEqual([1, 2, 3, 4, 5]);
        // Should take at least 200ms (values 3-5 each delayed by ~100ms)
        expect(duration).toBeGreaterThanOrEqual(200);
      }
    });

    it('should allow all values immediately if under limit', async () => {
      const stream = new Stream([1, 2, 3]);
      const throttled = stream.throttle(10, 100); // High limit

      const startTime = Date.now();
      const result = await throttled.toArray();
      const duration = Date.now() - startTime;

      expect(result.ok).toBe(true);
      if (result.ok) {
        expect(result.value).toEqual([1, 2, 3]);
        // Should complete quickly since all under limit
        expect(duration).toBeLessThan(50);
      }
    });

    it('should handle single value per window', async () => {
      const stream = new Stream([1, 2, 3]);
      const throttled = stream.throttle(1, 50); // 1 per 50ms

      const startTime = Date.now();
      const result = await throttled.toArray();
      const duration = Date.now() - startTime;

      expect(result.ok).toBe(true);
      if (result.ok) {
        expect(result.value).toEqual([1, 2, 3]);
        // Should take at least 100ms (2nd and 3rd values delayed)
        expect(duration).toBeGreaterThanOrEqual(100);
      }
    });
  });
});
