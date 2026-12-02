# strop

Lazy, typed, backpressured streams for TypeScript. One API for arrays, generators,
promises, async iterables, Node streams and events, inspired by
[Highland](https://caolan.github.io/highland/).

**[Documentation](https://petermyers.github.io/strop/)** · [Coming from Highland](docs/highland-parity.md)

```sh
npm install strop
```

Requires Node 26+. No runtime dependencies.

```ts
import { strop } from 'strop';

const fetchUser = async (id: number) => ({ id, name: `user ${id}` });

const names = await strop([1, 2, 3, 4])
  .filter((id) => id % 2 === 0)
  .map(fetchUser)
  .parallel(2) // at most 2 requests in flight, results in order
  .map((user) => user.name)
  .toArray();
```

- **Lazy and pull-based.** Nothing runs until a stream is consumed, and sources are read
  only as fast as the consumer reads them.
- **Strongly typed.** Every operator is typed end to end, including `flatten`,
  `sequence`, `merge` and `parallel`, and handler return types are inferred.
- **Errors flow down the stream** as `Error`s, without ending it. Handle them with
  `errors` or by class with `catch`, or model expected failures as `Result` values.
- **Fast.** Synchronous pipelines stay synchronous. strop beats Highland in every
  benchmark in `bench/`.

## Development

```sh
npm test            # vitest
npm run coverage    # vitest with coverage; fails below 100% of src/ (CI runs this)
npm run typecheck
npm run bench       # strop vs Highland (and native), or: npm run bench -- errors
npm run docs        # build site/index.html from the TSDoc comments; typechecks and runs the examples
```

The API docs are generated from the TSDoc comments in `src/`. To document an export, give
it an `@section` (and ideally an `@example`); the docs build fails if an example does not
typecheck or a `{@link}` does not resolve. Examples that show a result (`expr; // => expected`)
are also run, and each such line is asserted. The introduction and the examples section are
hand-written in `docs/intro.md` and `docs/examples.md` (one recipe per `##` heading); their
`ts` code blocks are typechecked too.
