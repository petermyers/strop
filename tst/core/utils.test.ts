import { describe, it, expect } from 'vitest';
import { wrapCallback, pipeline } from '../../src/core/utils';
import { Stream } from '../../src/core/stream';

describe('Utils', () => {
  describe('wrapCallback', () => {
    it('should wrap node-style callback to stream', async () => {
      // Simulate a node-style callback function
      const nodeStyleFn = (value: number, callback: (err: Error | null, result?: number) => void) => {
        setTimeout(() => callback(null, value * 2), 10);
      };

      const wrappedFn = wrapCallback(nodeStyleFn);
      const s = wrappedFn(21);
      const result = await s.toArray();

      expect(result.ok).toBe(true);
      if (result.ok) {
        expect(result.value).toEqual([42]);
      }
    });

    it('should handle callback errors', async () => {
      const error = new Error('callback error');
      const nodeStyleFn = (_value: number, callback: (err: Error | null, result?: number) => void) => {
        setTimeout(() => callback(error), 10);
      };

      const wrappedFn = wrapCallback(nodeStyleFn);
      const s = wrappedFn(42);
      const result = await s.toArray();

      expect(result.ok).toBe(false);
      if (!result.ok) {
        expect(result.error).toBe(error);
      }
    });

    it('should handle multiple arguments', async () => {
      const nodeStyleFn = (
        a: number,
        b: number,
        callback: (err: Error | null, result?: number) => void
      ) => {
        setTimeout(() => callback(null, a + b), 10);
      };

      const wrappedFn = wrapCallback(nodeStyleFn);
      const s = wrappedFn(10, 32);
      const result = await s.toArray();

      expect(result.ok).toBe(true);
      if (result.ok) {
        expect(result.value).toEqual([42]);
      }
    });
  });

  describe('pipeline', () => {
    it('should compose stream transforms', async () => {
      const transform = pipeline<number, number>(
        s => s.map(x => x * 2),
        s => s.filter(x => x > 5),
        s => s.map(x => x + 1)
      );

      const s = Stream.fromArray([1, 2, 3, 4, 5]);
      const result = await transform(s).toArray();

      expect(result.ok).toBe(true);
      if (result.ok) {
        expect(result.value).toEqual([7, 9, 11]);
      }
    });

    it('should work with no transforms', async () => {
      const transform = pipeline<number, number>();
      const s = Stream.fromArray([1, 2, 3]);
      const result = await transform(s).toArray();

      expect(result.ok).toBe(true);
      if (result.ok) {
        expect(result.value).toEqual([1, 2, 3]);
      }
    });

    it('should compose single transform', async () => {
      const transform = pipeline<number, number>(
        s => s.map(x => x * 2)
      );

      const s = Stream.fromArray([1, 2, 3]);
      const result = await transform(s).toArray();

      expect(result.ok).toBe(true);
      if (result.ok) {
        expect(result.value).toEqual([2, 4, 6]);
      }
    });

    it('should preserve errors through pipeline', async () => {
      const transform = pipeline<number, number>(
        s => s.map(x => {
          if (x === 2) throw new Error('error');
          return x * 2;
        }),
        s => s.map(x => x + 1)
      );

      const s = Stream.fromArray([1, 2, 3]);
      const result = await transform(s).toArray();

      expect(result.ok).toBe(false);
    });
  });

  describe('Integration', () => {
    it('should combine utilities effectively', async () => {
      // Create a pipeline that processes callback results
      const nodeStyleFn = (value: number, callback: (err: Error | null, result?: number) => void) => {
        callback(null, value);
      };

      const wrappedFn = wrapCallback(nodeStyleFn);

      const transform = pipeline<number, number>(
        s => s.map(x => x * 2),
        s => s.filter(x => x > 10)
      );

      const results: number[] = [];
      for (const value of [5, 10, 15]) {
        const s = wrappedFn(value);
        const transformed = transform(s);
        const result = await transformed.toArray();
        if (result.ok && result.value.length > 0) {
          results.push(...result.value);
        }
      }

      expect(results).toEqual([20, 30]);
    });
  });
});
