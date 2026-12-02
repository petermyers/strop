/**
 * Smoke-test the package as users get it: pack it, install the tarball into a fresh
 * project, typecheck and run a consumer against it, and check the source maps.
 *
 *   npm run smoke
 */
import { execFileSync } from 'node:child_process';
import { existsSync, mkdtempSync, readFileSync, readdirSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { dirname, join, resolve } from 'node:path';

const ROOT = join(import.meta.dirname, '..');
const run = (cmd: string, args: string[], cwd: string) =>
  execFileSync(cmd, args, { cwd, encoding: 'utf8', stdio: ['ignore', 'pipe', 'pipe'] });

const dir = mkdtempSync(join(tmpdir(), 'strop-smoke-'));
try {
  // 1. Pack and install.
  const tarball = run('npm', ['pack', '--silent', '--pack-destination', dir], ROOT).trim().split('\n').at(-1) as string;
  writeFileSync(join(dir, 'package.json'), JSON.stringify({ name: 'consumer', private: true, type: 'module' }));
  run('npm', ['install', '--no-audit', '--no-fund', '--ignore-scripts', join(dir, tarball)], dir);
  const pkg = join(dir, 'node_modules/strop');

  // 2. A consumer, typechecked against the shipped .d.ts files (not src/).
  writeFileSync(
    join(dir, 'consumer.ts'),
    `import { strop, ok, type Result, type Stream } from 'strop';

const doubled: Stream<number> = strop([1, 2, 3]).map((x) => x * 2);
const results: Result<number, Error>[] = await strop([1]).attempt((x) => x).toArray();
const values = await doubled.toArray();
if (values.join() !== '2,4,6' || !results[0]?.ok || !ok(1).ok) throw new Error('wrong result: ' + values.join());

// @ts-expect-error strings are rejected at compile time
void (() => strop('abc'));

// An error thrown inside strop: its stack should map to strop's TypeScript source.
try {
  strop({} as never);
} catch (e) {
  console.log((e as Error).stack);
}
`,
  );
  writeFileSync(
    join(dir, 'tsconfig.json'),
    JSON.stringify({
      compilerOptions: {
        target: 'esnext',
        module: 'nodenext',
        strict: true,
        noEmit: true,
        allowImportingTsExtensions: true,
        skipLibCheck: false,
        types: ['node'],
        typeRoots: [join(ROOT, 'node_modules/@types')],
      },
      files: ['consumer.ts'],
    }),
  );
  try {
    run(join(ROOT, 'node_modules/.bin/tsc'), ['-p', dir], dir);
  } catch (e) {
    throw new Error(`Consumer failed to typecheck against the packed types:\n${(e as { stdout?: string }).stdout}`);
  }

  // 2b. Older projects: TypeScript 5.x with "moduleResolution": "node", which ignores
  // `exports` and needs the top-level `types` field.
  writeFileSync(join(dir, 'legacy.ts'), `import { strop, type Stream } from 'strop';\nexport const s: Stream<number> = strop([1]);\n`);
  writeFileSync(
    join(dir, 'tsconfig.legacy.json'),
    JSON.stringify({
      compilerOptions: { module: 'commonjs', moduleResolution: 'node', target: 'es2022', strict: true, noEmit: true, lib: ['esnext'], types: ['node'], typeRoots: [join(ROOT, 'node_modules/@types')] },
      files: ['legacy.ts'],
    }),
  );
  try {
    run(process.execPath, [join(ROOT, 'node_modules/ts5/bin/tsc'), '-p', 'tsconfig.legacy.json'], dir);
  } catch (e) {
    throw new Error(`Legacy (TS 5, moduleResolution node) consumer failed to typecheck:\n${(e as { stdout?: string }).stdout}`);
  }

  // 3. Run it, with source maps on.
  const stack = run(process.execPath, ['--enable-source-maps', 'consumer.ts'], dir);
  const mapped = /node_modules\/strop\/src\/stream\.ts:\d+/.exec(stack);
  if (!mapped) throw new Error(`Stack trace does not map to strop's source:\n${stack}`);

  // 4. Every map (JS and declaration) points at a file in the package.
  let maps = 0;
  const walk = (d: string): string[] =>
    readdirSync(d, { withFileTypes: true }).flatMap((e) => (e.isDirectory() ? walk(join(d, e.name)) : [join(d, e.name)]));
  for (const file of walk(join(pkg, 'dist')).filter((f) => f.endsWith('.map'))) {
    maps++;
    const map = JSON.parse(readFileSync(file, 'utf8')) as { sources: string[]; sourceRoot?: string };
    for (const source of map.sources) {
      const target = resolve(dirname(file), map.sourceRoot ?? '', source);
      if (!existsSync(target)) throw new Error(`${file} points at a missing file: ${target}`);
    }
  }

  console.log(`Packed ${tarball}: consumer typechecks (also TS 5 legacy resolution) and runs; stack maps to ${mapped[0]}; ${maps} source maps resolve.`);
} finally {
  rmSync(dir, { recursive: true, force: true });
}
