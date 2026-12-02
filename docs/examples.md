Longer recipes that combine the operators above. Calls to outside services (SQS, S3, a
database) are small stub functions marked "stand-in": replace them with your own code.
Every example is typechecked when the docs are built.

## Read a large file line by line

Node `Readable`s are read with backpressure, so this uses constant memory however large the
file is. `lines` is a reusable custom operator written with
[`consume`](#stream-consume): chunks can end mid-line, so it carries the remainder over.

```ts
import { createReadStream } from 'node:fs';
import { strop, type Stream } from 'strop';

function lines(chunks: Stream<string>): Stream<string> {
  let rest = '';
  return chunks.consume<string>({
    value(chunk, ctl) {
      const parts = (rest + chunk).split('\n');
      rest = parts.pop() ?? '';
      for (const line of parts) ctl.push(line);
      ctl.next();
    },
    end(ctl) {
      if (rest) ctl.push(rest);
      ctl.end();
    },
  });
}

const total = await strop<string>(createReadStream('orders.csv', 'utf8'))
  .through(lines)
  .drop(1) // the header row
  .map((line) => Number(line.split(',')[1]))
  .filter((amount) => !Number.isNaN(amount))
  .reduce(0, (sum, amount) => sum + amount)
  .toPromise();
```

## Process an SQS batch in Lambda, reporting partial failures

Handle up to 10 messages at a time, and report only the failed ones back to SQS so the
rest are not retried. Failures are captured as [`Result`](#result) values, so a bad
message never stops the batch.

```ts
import { err, ok, strop, toError } from 'strop';

// The parts of the SQS event we use (the full types are in @types/aws-lambda).
interface SQSRecord { messageId: string; body: string }
interface SQSEvent { Records: SQSRecord[] }

// Stand-in for your business logic, e.g. saving the order to a database.
async function handleOrder(order: unknown): Promise<void> {
  console.log('processing', order);
}

export async function handler(event: SQSEvent) {
  const batchItemFailures = await strop(event.Records)
    .map((record) =>
      Promise.try(() => handleOrder(JSON.parse(record.body))).then(
        () => ok(record.messageId),
        (e) => err({ itemIdentifier: record.messageId, error: toError(e) }),
      ),
    )
    .parallel(10)
    .flatMap((result) => {
      if (result.ok) return [];
      console.error(result.error.itemIdentifier, result.error.error);
      return [{ itemIdentifier: result.error.itemIdentifier }];
    })
    .toArray();

  return { batchItemFailures };
}
```

## Paginate an API lazily

A [`Producer`](#producer) fetches one page per call, and only when more items are
wanted, so `take(10)` stops fetching as soon as it has ten matches. (An async generator
works just as well; the producer form suits callback-style APIs.)

```ts
import { strop } from 'strop';

interface Page { keys: string[]; nextToken?: string }

// Stand-in for a paginated API such as S3's ListObjectsV2: 20 pages of 2 keys.
async function listObjects(token?: string): Promise<Page> {
  const page = Number(token ?? 0);
  const keys = [`report-${page}.json`, `image-${page}.png`];
  return page < 19 ? { keys, nextToken: String(page + 1) } : { keys };
}

function allKeys() {
  let token: string | undefined;
  return strop<string>(async (ctl) => {
    const page = await listObjects(token);
    for (const key of page.keys) ctl.push(key);
    token = page.nextToken;
    if (token) ctl.next();
    else ctl.end();
  });
}

const firstTenJson = await allKeys()
  .filter((key) => key.endsWith('.json'))
  .take(10)
  .toArray();
```

## Write in batches with bounded concurrency

Many APIs take writes in batches (DynamoDB's `BatchWriteItem` takes 25). Group the
records, write up to 4 batches at once, and count what was written. Reading pauses
while the writes are busy, so memory stays bounded.

```ts
import { strop } from 'strop';

interface Order { id: string; total: number }

// Stand-in for a data source, e.g. a database cursor or a file of orders.
async function* readOrders(): AsyncGenerator<Order> {
  for (let i = 0; i < 1000; i++) yield { id: `order-${i}`, total: i % 7 };
}

// Stand-in for a batch write, e.g. DynamoDB BatchWriteItem. Returns how many were written.
async function writeBatch(orders: Order[]): Promise<number> {
  return orders.length;
}

const written = await strop(readOrders())
  .filter((order) => order.total > 0)
  .batch(25)
  .map(writeBatch)
  .parallel(4)
  .reduce(0, (sum, n) => sum + n)
  .toPromise();
```

## Read several files at once, keeping their order

[`parallel`](#stream-parallel) reads up to 3 files at a time but emits their contents in
the original order. Use [`merge`](#stream-merge) instead when order does not matter and
you want results as soon as they are ready.

```ts
import { readFile } from 'node:fs/promises';
import { strop } from 'strop';

const paths = ['jan.log', 'feb.log', 'mar.log', 'apr.log'];

const errorLines = await strop(paths)
  .map((path) => strop(readFile(path, 'utf8')).flatMap((text) => text.split('\n')))
  .parallel(3)
  .filter((line) => line.includes('ERROR'))
  .toArray();
```

## Turn events into a stream

A producer that is never asked for more (no `ctl.next()`) is called once, and pushes as
events arrive. `ctl.signal` removes the listeners if the consumer stops early. Event
emitters cannot be paused, so events that arrive faster than they are read are buffered.

```ts
import { EventEmitter } from 'node:events';
import { strop, type Stream } from 'strop';

function fromEvents<T>(emitter: EventEmitter, event: string, endEvent = 'end'): Stream<T> {
  return strop<T>((ctl) => {
    const onValue = (value: T) => ctl.push(value);
    const onError = (error: unknown) => ctl.error(error);
    const onEnd = () => {
      cleanup();
      ctl.end();
    };
    const cleanup = () => {
      emitter.off(event, onValue).off('error', onError).off(endEvent, onEnd);
    };
    emitter.on(event, onValue).on('error', onError).on(endEvent, onEnd);
    ctl.signal.addEventListener('abort', cleanup);
  });
}

const sensor = new EventEmitter();
const firstHot = fromEvents<number>(sensor, 'reading')
  .filter((celsius) => celsius > 30)
  .take(1)
  .toPromise(); // resolves with the first reading over 30, then removes the listeners
sensor.emit('reading', 21);
sensor.emit('reading', 34);
await firstHot; // => 34
```

## Send one stream to two places

[`fork`](#stream-fork) splits a stream so each branch can do something different, while
the source is read only once. Forks share backpressure, so a slow branch (here, the
archive) slows the reading rather than letting values pile up in memory. Start both
branches together, with `Promise.all`.

```ts
import { strop } from 'strop';

interface Reading { sensor: string; celsius: number }

// Stand-in for a data source, e.g. an SQS batch or a file of readings.
async function* readings(): AsyncGenerator<Reading> {
  for (let i = 0; i < 100; i++) yield { sensor: `s${i % 3}`, celsius: 15 + (i % 20) };
}

// Stand-in for a write to storage, e.g. S3 PutObject.
async function archive(batch: Reading[]): Promise<void> {
  console.log(`archived ${batch.length} readings`);
}

const all = strop(readings());

const archiving = all.fork().batch(50).map(archive).parallel(2).toArray();
const hottest = all.fork().reduce(-Infinity, (max, r) => Math.max(max, r.celsius)).toPromise();

const [, max] = await Promise.all([archiving, hottest]); // max => 34
```
