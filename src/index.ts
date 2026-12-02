export { Stream, isStream, strop, type ErrorClass, type Flattened, type Replaced, type RunOptions, type Streamable } from './stream.ts';
export type { Controller, Producer } from './sources/producer.ts';
export type { ConsumeControl, Consumer } from './ops/consume.ts';
export { ok, err, type Result, type Ok, type Err } from './result.ts';
export { NonErrorThrown, toError } from './core/pull.ts';
export * from './fp.ts';

/** The pull protocol, for writing custom sources and operators (advanced). */
export { END, Fault, Pending, type Item, type Pulled, type Source } from './core/pull.ts';
