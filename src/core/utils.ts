import { Stream } from "./stream";

/**
 * Wrap a callback-based function to return a stream
 */
export function wrapCallback<TArgs extends any[], TResult>(
  fn: (...args: [...TArgs, (err: Error | null, result?: TResult) => void]) => void
): (...args: TArgs) => Stream<TResult, Error> {
  return (...args: TArgs) => {
    return new Stream<TResult, Error>((push, _next) => {
      fn(...args, (err, result) => {
        if (err) {
          push({ type: 'error', error: err });
        } else if (result !== undefined) {
          push({ type: 'value', value: result });
        }
        push({ type: 'nil' });
      });
    });
  };
}

/**
 * Pipeline - compose stream transforms
 */
export function pipeline<T, R>(
  ...transforms: Array<(s: Stream<any, any>) => Stream<any, any>>
): (source: Stream<T, any>) => Stream<R, any> {
  return (source) => {
    return transforms.reduce((s, t) => t(s), source) as Stream<R, any>;
  };
}