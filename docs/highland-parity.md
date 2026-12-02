# Highland parity

Every public API in Highland 2.13, and its status in strop. strop is Highland-inspired
rather than a drop-in port, so some APIs are intentionally different or left out; the
reason is given for each. (Compared against Highland's `master` branch, which has a few
APIs, such as `takeWhile`, that are not in the published 2.13.5.)

Status: ✅ done · 🔁 done, intentionally different · ➕ strop only · ➖ not planned

## Creating streams

| Highland | strop | Status | Notes |
| --- | --- | --- | --- |
| `_(array / iterator / promise / readable)` | `strop(source)` | ✅ | Also async iterables. Strings are rejected rather than split into characters. |
| `_((push, next) => ...)` | `strop((ctl) => ...)` | 🔁 | Named methods (`ctl.push`, `ctl.error`, `ctl.end`, `ctl.next`) instead of `push(err, x)` and `_.nil`, plus `ctl.signal` for cleanup. |
| `_('event', emitter)` | `strop(on(emitter, 'event', { close: ['end'] }))` | 🔁 | Node's `events.on` already turns events into an async iterable (values are argument arrays); see also the "Turn events into a stream" recipe. |
| `_()` writable stream, `write`, `end` | — | ➖ | A producer covers this without making every stream writable. |
| `_.of`, `_.empty`, `_.fromError` | — | ➖ | `strop([x])`, `strop([])`, `strop(Promise.reject(error))`. |
| `_.isStream` | `isStream` | ✅ | |
| `_.nil`, `_.isNil` | `END` | 🔁 | Only needed when writing a raw `Source`. |
| `wrapCallback`, `wrapAsync`, `streamifyAll`, `nfcall` | — | ➖ | Use `util.promisify` and pass the promise to `strop`. |

## Transforms

| Highland | strop | Status | Notes |
| --- | --- | --- | --- |
| `map`, `filter`, `take`, `drop`, `collect`, `concat`, `through` | same | ✅ | |
| `scan`, `reduce`, `scan1`, `reduce1` | same | ✅ | As in Highland, if the function throws, the error is emitted and the stream ends. `scan` takes `(memo, f)`. |
| `batch` | same | 🔁 | `batch(0)` is a `RangeError` (Highland: one batch of everything). |
| `consume((err, x, push, next) => ...)` | `consume({ value, error, end })` | 🔁 | Separate handlers, typed. |
| `through(fn)`, `through(duplex)` | same | ✅ | With a Duplex, pass the output type: `through<number>(parser)`. |
| `pipeline(...)` | `pipeline(...)` | 🔁 | Composes typed `Transform`s; does not return a Node Duplex. |
| `doto` / `tap` | `tap` | ✅ | |
| `reject`, `compact`, `find`, `findWhere`, `where` | same | ✅ | `reject`, `find` and `compact` narrow types. |
| `pluck`, `pick` | same | ✅ | Typed: keys are checked against the value type. |
| `pickBy` | same | 🔁 | Own enumerable properties only (Highland also walks the prototype chain, including `Object.prototype`'s built-ins). |
| `takeWhile`, `slice`, `head`, `last` | same | ✅ | |
| `append`, `intersperse` | same | ✅ | |
| `uniq` | same | 🔁 | `Set` semantics, so `NaN` is deduplicated (Highland never deduplicates `NaN`). |
| `uniqBy(compare)` | `uniqBy(key)` | 🔁 | Takes a key function, like lodash: linear time instead of comparing each value with every kept one. |
| `sortBy(compare)`, `sort()` | `sort(compare?)`, `sortBy(key)` | 🔁 | `sort` takes an optional comparator; `sortBy` takes a key function and is stable. |
| `group` | same | ✅ | Typed result: `Partial<Record<K, T[]>>`. |
| `splitBy` | same | ✅ | Strings or bytes (decoded as UTF-8 across chunk boundaries). |
| `split` | same | 🔁 | A final newline does not produce a trailing empty line, as with `readline`. |
| `zip`, `zipAll` | same | ✅ | `zip` is typed as tuples. Inputs are read concurrently. |
| `zipEach` | — | ➖ | Deprecated in Highland; use `zip` or `zipAll`. |
| `batchWithTimeOrCount` | same | ✅ | Reads the source only while the consumer waits. |
| `ratelimit` | same | 🔁 | A true sliding window: at most `n` values in any `ms` span. (Highland's counter never relaxes while the source is idle.) |
| `throttle` | same | ✅ | Leading edge, as in Highland. |
| `debounce`, `latest` | same | 🔁 | Never emit a value twice (Highland's `debounce` can repeat the last value at the end, and `latest` repeats a value on repeated reads). |
| `flatFilter` | same | ✅ | The predicate may return any stream-like, typically a promise (`async` function). |
| `ap`, `invoke`, `transduce` | — | ➖ | `map` covers `ap`/`invoke`; transducers are out of scope. |
| `series` | `sequence` | 🔁 | Alias not kept. |

## Higher-order streams

| Highland | strop | Status | Notes |
| --- | --- | --- | --- |
| `flatMap`, `sequence`, `flatten`, `merge`, `mergeWithLimit`, `parallel` | same | ✅ | Accept any stream-like: streams, iterables, async iterables, promises. |
| `fork`, `observe` | same | ✅ | Forks created in the same synchronous block all see every value. |
| `otherwise` | same | ✅ | Accepts any stream-like, or a function creating one lazily. |

## Errors

| Highland | strop | Status | Notes |
| --- | --- | --- | --- |
| `errors((err, push) => ...)` | `errors((err) => replacement)` | 🔁 | Return the replacement; its type is inferred. Also `catch(ErrorClass, ...)`, `attempt`, `unwrap` and `Result`. |
| `stopOnError(f)` | `stopOnError()` | 🔁 | Emits the first error, then ends. Handle it downstream with `errors`/`catch` instead of a callback. |

## Consuming

| Highland | strop | Status | Notes |
| --- | --- | --- | --- |
| `toArray(cb)`, `toPromise`, `toCallback` | `toArray()`, `toPromise()` | 🔁 | Promise-based; streams are also async iterables (`for await`, or `values({ signal })`). |
| `each`, `done` | same | 🔁 | Return promises. `each` waits for an async callback before reading on. |
| `pipe(writable, { end })` | same | 🔁 | Returns a promise for completion instead of the destination; rejects on errors instead of emitting `'error'`. |
| `toNodeStream` | same | ✅ | Object mode by default. |
| `destroy` | `destroy()`, `using`, `await using` | ✅ | |
| — | `{ signal }` on every consumer | ➕ | Cancel a run with an `AbortSignal`, e.g. `AbortSignal.timeout(ms)` before a Lambda deadline. Also `values({ signal })` for `for await`, and `toNodeStream({ signal })`. |
| — | `toWebStream()` | ➕ | A web `ReadableStream`, e.g. for a `Response` body. `strop()` also reads web streams. |
| `onDestroy` | — | ➖ | Producers get `ctl.signal`; async generators get `finally`. |
| `pull(cb)` | `toSource().pull()` | 🔁 | Advanced API. |
| `apply` | — | ➖ | `const [a, b] = await s.toArray()`. |
| `subscribe`, `Symbol.observable` | — | ➖ | Not planned unless Observable interop is needed. |
| `pause`, `resume` | — | ➖ | Internal in a pull-based design. |

## Utilities

| Highland | Status | Notes |
| --- | --- | --- |
| `curry`, `ncurry`, `partial`, `flip`, `compose`, `seq` | ➖ | General FP utilities, out of scope. The curried operators and `pipeline` cover streams. |
| `values`, `keys`, `pairs`, `extend`, `get`, `set` | ➖ | Use `strop(Object.values(obj))`, `Object.entries`, etc. (strop's `stream.values()` is unrelated: it is the stream's async iterator.) |
| `log`, `add`, `not` | ➖ | |
