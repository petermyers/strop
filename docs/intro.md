# strop

Lazy, typed, backpressured streams for TypeScript. One API for arrays, generators, promises,
async iterables, Node streams and events, inspired by [Highland](https://caolan.github.io/highland/).

```sh
npm install strop
```

strop requires **Node 26+** and has no runtime dependencies.

```ts
import { strop } from 'strop';

const fetchUser = async (id: number) => ({ id, name: `user ${id}` });

const names = await strop([1, 2, 3, 4])
  .filter((id) => id % 2 === 0)
  .map(fetchUser)
  .parallel(2) // at most 2 requests in flight, results in order
  .map((user) => user.name)
  .toArray(); // => ['user 2', 'user 4']
```

## Streams are lazy and pull-based

Nothing runs until a stream is consumed (`toArray`, `toPromise`, `for await`, ...), and
values are produced only as fast as they are read. That is backpressure: a stream over a
large file, a paginated API or a database cursor reads only what the consumer is ready for.
`take(n)` stops and cancels the source as soon as it has enough.

Each stream can be consumed once. Every operator consumes the stream it is called on and
returns a new one, so build pipelines by chaining rather than by reusing intermediate
streams.

## Errors flow down the stream

If a mapping function throws, a promise rejects or a source fails, the error travels down
the stream in place of the value, and the stream keeps going (as in Highland). Errors are
always `Error`s: anything else that is thrown is wrapped in a `NonErrorThrown`, keeping
the original as `cause`.

- [`errors`](#stream-errors) and [`catch`](#stream-catch) handle errors in the stream.
  `catch` takes an error class and receives the error already narrowed to it. A
  handler's return value replaces the error, and its type is inferred.
- Consumers like `toArray` reject on the first unhandled error.
- For failures you expect, such as validation, use [`Result`](#result) values. Their
  error types are checked by TypeScript.

```ts
import { strop } from 'strop';

class InvalidRow extends Error {}

const rows = await strop(['1', '2', 'x', '4'])
  .map((s) => {
    const n = Number(s);
    if (Number.isNaN(n)) throw new InvalidRow(s);
    return n;
  })
  .catch(InvalidRow, () => 0)
  .toArray(); // => [1, 2, 0, 4]
```

## Strongly typed, including composition

Every operator is typed end to end, including the ones that only make sense for some
streams: `sequence`, `merge` and `parallel` require a stream of stream-likes, `unwrap` a
stream of `Result`s, and `flatten` computes the leaf type of nested arrays. Reusable
pipelines are plain functions from stream to stream, applied with `through`:

```ts
import { strop, type Stream } from 'strop';

const activeIds = (users: Stream<{ id: number; active: boolean }>) =>
  users.filter((u) => u.active).map((u) => u.id);

await strop([{ id: 1, active: true }, { id: 2, active: false }]).through(activeIds).toArray(); // => [1]
```

## Fast

Synchronous sources stay synchronous, with no promise or microtask per value per
operator, and async sources pay only for the waiting they actually do. In the
repository's benchmarks strop is faster than Highland in every case: about 1.3x when the
source is a Node stream, and 4 to 50 times faster for in-memory and higher-order
pipelines. Run `npm run bench` to compare on your machine.

## Coming from Highland

| Highland | strop |
| --- | --- |
| `_(source)` | `strop(source)` |
| `_((push, next) => ...)`, `push(err, x)`, `push(null, _.nil)` | `strop((ctl) => ...)` with `ctl.push(x)`, `ctl.error(e)`, `ctl.end()`, `ctl.next()` |
| `.errors((err, push) => push(null, x))` | `.errors((err) => x)` (return the replacement) |
| `.consume((err, x, push, next) => ...)` | `.consume({ value, error, end })` |
| `.toCallback(cb)`, `.toArray(cb)` | `await .toPromise()`, `await .toArray()`, `for await` |
| Streams are Node EventEmitters / writables | Streams are async iterables; Node `Readable`s are read directly |
| Errors of any type | Errors are always `Error`; typed failures use `Result` |
