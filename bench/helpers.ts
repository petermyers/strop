import { bench, do_not_optimize, group, summary } from 'mitata';

export const N = 10_000;
export const data: number[] = Array.from({ length: N }, (_, i) => i);

export function* syncNumbers(n: number): Generator<number> {
  for (let i = 0; i < n; i++) yield i;
}

export async function* asyncNumbers(n: number): AsyncGenerator<number> {
  for (let i = 0; i < n; i++) yield i;
}

export function highlandToArray<T>(s: Highland.Stream<T>): Promise<T[]> {
  return new Promise((resolve, reject) => s.stopOnError(reject).toArray(resolve));
}

/** Highland has `toPromise` at runtime, but @types/highland does not declare it. */
export function highlandToPromise<T>(s: Highland.Stream<T>): Promise<T> {
  return (s as unknown as { toPromise(ctor: PromiseConstructor): Promise<T> }).toPromise(Promise);
}

/** A compared group: each entry is a named async case; results are summarized relative to each other. */
export function compare(name: string, cases: Record<string, () => Promise<unknown> | unknown>): void {
  group(name, () => {
    summary(() => {
      for (const [label, fn] of Object.entries(cases)) {
        bench(label, async () => do_not_optimize(await fn()));
      }
    });
  });
}
