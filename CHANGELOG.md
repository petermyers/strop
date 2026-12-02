# Changelog

## 1.0.0

A complete rewrite. Nothing is compatible with strop 0.x.

strop is now a lazy, typed, backpressured stream library inspired by
[Highland](https://caolan.github.io/highland/), for Node 26+, with no runtime dependencies.

- A pull-based core: synchronous pipelines stay synchronous, and a stream is read only as
  fast as it is consumed.
- Every Highland operator, typed end to end, or an intentional replacement: see
  [Coming from Highland](docs/highland-parity.md).
- Errors flow down the stream as `Error`s. Handle them with `errors` or `catch(ErrorClass)`,
  or model expected failures as `Result` values with `attempt` and `unwrap`.
- Sources: arrays, iterables, async iterables, promises, Node Readables, web
  ReadableStreams, and producer functions (`strop((ctl) => ...)`).
- Consumers: `toArray`, `toPromise`, `each`, `done`, `pipe`, `for await`, `toNodeStream`,
  `toWebStream`. Each takes `{ signal }` to cancel a run.
- Curried operators and a typed `pipeline` for reusable transforms.
- [API documentation](https://petermyers.github.io/strop/), with examples that are
  typechecked and run as part of the build.
