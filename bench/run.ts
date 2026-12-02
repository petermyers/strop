/**
 * Benchmarks: strop vs highland (and native JS where it gives a useful floor).
 *
 *   npm run bench                 # every suite
 *   npm run bench -- errors       # one or more suites: sources, operators, transforms, higher, errors, consumers
 */
import { run } from 'mitata';

const suites = ['sources', 'operators', 'transforms', 'higher', 'errors', 'consumers'];
const selected = process.argv.slice(2);
const unknown = selected.filter((s) => !suites.includes(s));
if (unknown.length) {
  console.error(`Unknown suite(s): ${unknown.join(', ')}. Available: ${suites.join(', ')}`);
  process.exit(1);
}

for (const suite of selected.length ? selected : suites) {
  await import(`./${suite}.ts`);
}
await run();
