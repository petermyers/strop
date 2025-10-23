import type { Stream } from "./stream";

/**
 * Result type for error handling - inspired by Rust
 */
export type Result<T, E = Error> = 
  | { ok: true; value: T }
  | { ok: false; error: E };

export const Ok = <T>(value: T): Result<T, never> => ({ ok: true, value });
export const Err = <E>(error: E): Result<never, E> => ({ ok: false, error });

/**
 * Nil token to signal end of stream
 */
export const Nil = Symbol('Nil');
export type Nil = typeof Nil;

/**
 * Stream value type - can be a value, error, or nil
 */
export type StreamValue<T, E = Error> = 
  | { type: 'value'; value: T }
  | { type: 'error'; error: E }
  | { type: 'nil' };

/**
 * Generator function signature for creating streams
 */
export type GeneratorFn<T, E = Error> = (
  push: (value: StreamValue<T, E>) => void,
  next: (source?: Stream<T, E>) => void
) => void | (() => void);

/**
 * Consumer function for the consume transform
 */
export type ConsumerFn<T, E, R> = (
  value: StreamValue<T, E>,
  push: (value: StreamValue<R, E>) => void,
  next: () => void
) => void;