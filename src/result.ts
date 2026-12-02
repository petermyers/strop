/**
 * Expected, typed failures travel through a stream as values: `Result`s. A stream's error
 * channel is for unexpected faults and is always typed `Error`. Produce Results with
 * {@link Stream.attempt}, {@link ok} and {@link err}; turn them back into values and errors
 * with {@link Stream.unwrap}.
 *
 * @section Errors
 * @example
 * type ParseError = { input: string; reason: string };
 * const parse = (input: string): Result<number, ParseError> =>
 *   /^\d+$/.test(input) ? ok(Number(input)) : err({ input, reason: 'not a number' });
 *
 * const results = strop(['1', 'x']).map(parse);
 * for await (const r of results) {
 *   if (r.ok) console.log(r.value);
 *   else console.warn(r.error.input, r.error.reason); // r.error is a ParseError
 * }
 */
export type Result<T, E> = Ok<T> | Err<E>;
/**
 * The success case of a {@link Result}.
 *
 * @section Errors
 */
export interface Ok<T> {
  readonly ok: true;
  readonly value: T;
}
/**
 * The failure case of a {@link Result}.
 *
 * @section Errors
 */
export interface Err<E> {
  readonly ok: false;
  readonly error: E;
}

/**
 * A successful {@link Result}.
 *
 * @section Errors
 */
export function ok<T>(value: T): Ok<T> {
  return { ok: true, value };
}

/**
 * A failed {@link Result}.
 *
 * @section Errors
 */
export function err<E>(error: E): Err<E> {
  return { ok: false, error };
}
