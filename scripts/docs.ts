/**
 * Builds the API docs site from the TSDoc comments in src/, the way Highland builds its
 * docs from lib/index.js. Then typechecks every example against the real source.
 *
 *   npm run docs          # build site/index.html and check examples
 *
 * Documented declarations opt in with `@section <name>`; `@example` blocks become
 * highlighted, typechecked code. `{@link name}` / `{@link Stream.method}` become anchors.
 *
 * Examples that show results (`expr; // => expected`) are also run, and each such line
 * is checked: `expected` is the first JS expression after `=>` (anything after a
 * following `,` or `:` is commentary), compared with `util.isDeepStrictEqual`.
 */
import { execFile, execFileSync } from 'node:child_process';
import { promisify } from 'node:util';
import { mkdirSync, readFileSync, rmSync, writeFileSync } from 'node:fs';
import { join } from 'node:path';
import { Marked } from 'marked';
import { createHighlighter } from 'shiki';
import ts from 'ts5';

const ROOT = join(import.meta.dirname, '..');
const OUT = join(ROOT, 'site');
const CHECK = join(ROOT, '.docs-check');

const FILES = [
  'src/stream.ts',
  'src/sources/producer.ts',
  'src/ops/consume.ts',
  'src/result.ts',
  'src/fp.ts',
  'src/core/pull.ts',
];
const SECTIONS = [
  'Creating streams',
  'Transforms',
  'Higher-order streams',
  'Forking',
  'Time',
  'Errors',
  'Consuming',
  'Types',
  'Advanced',
];
/** Methods whose curried function has a different name. */
const CURRIED_NAME: Record<string, string> = { catch: 'catchError' };

interface Entry {
  id: string;
  title: string;
  section: string;
  signatures: string[];
  curried?: string;
  description: string;
  examples: string[];
}

interface Doc {
  description: string;
  tags: Map<string, string[]>;
}

// --- extraction ----------------------------------------------------------------

function parse(file: string): ts.SourceFile {
  return ts.createSourceFile(file, readFileSync(join(ROOT, file), 'utf8'), ts.ScriptTarget.Latest, true);
}

/** The raw text of a node's last JSDoc block, split into description and tags (formatting preserved). */
function docOf(node: ts.Node, sf: ts.SourceFile): Doc | undefined {
  const jsDocs = (node as { jsDoc?: ts.JSDoc[] }).jsDoc;
  const jsDoc = jsDocs?.at(-1);
  if (!jsDoc) return undefined;
  const lines = sf.text
    .slice(jsDoc.pos, jsDoc.end)
    .replace(/^\/\*\*/, '')
    .replace(/\*\/$/, '')
    .split('\n')
    .map((l) => l.replace(/^\s*\* ?/, ''));
  const description: string[] = [];
  const blocks = new Map<string, string[][]>();
  let current = description;
  for (const line of lines) {
    const m = /^@(\w+)\s?(.*)$/.exec(line);
    if (!m) {
      current.push(line);
      continue;
    }
    const [, tag, rest] = m as unknown as [string, string, string];
    current = rest ? [rest] : [];
    blocks.set(tag, [...(blocks.get(tag) ?? []), current]);
  }
  const tags = new Map<string, string[]>();
  for (const [tag, list] of blocks) tags.set(tag, list.map((block) => block.join('\n').trim()));
  return { description: description.join('\n').trim(), tags };
}

/** Declaration text up to its body, without `export`. */
function signature(node: ts.Node, sf: ts.SourceFile): string {
  const body = (node as { body?: ts.Node }).body;
  const end = body ? body.getStart(sf) : node.end;
  return sf.text
    .slice(node.getStart(sf), end)
    .replace(/^export\s+(declare\s+)?/, '')
    .replace(/[\s;{]+$/, '')
    .replace(/^ {2}/gm, '');
}

/** Interfaces and type aliases are shown whole; other classes as a header. */
function declarationText(node: ts.Node, sf: ts.SourceFile): string {
  if (ts.isClassDeclaration(node)) {
    const head = sf.text.slice(node.getStart(sf), node.members.pos).replace(/^export\s+/, '').trim();
    return `${head.replace(/\{$/, '').trim()} { … }`;
  }
  return sf.text.slice(node.getStart(sf), node.end).replace(/^export\s+/, '');
}

function paramNames(node: ts.SignatureDeclaration): string {
  return node.parameters
    .filter((p) => p.name.getText() !== 'this')
    .map((p) => `${p.dotDotDotToken ? '...' : ''}${p.name.getText()}`)
    .join(', ');
}

/** Signatures to show; long overload lists (e.g. pipeline's arities) are shortened. */
function signatures(decls: ts.Node[], sf: ts.SourceFile): string[] {
  const all = decls.map((d) => signature(d, sf));
  return all.length > 6 ? [...all.slice(0, 3), `// … ${all.length - 3} more overloads, one per additional argument`] : all;
}

function collect(): Entry[] {
  const entries: Entry[] = [];
  const curried = new Map<string, string>();

  const fp = parse('src/fp.ts');
  for (const st of fp.statements) {
    if (ts.isFunctionDeclaration(st) && st.name && st.body) curried.set(st.name.text, signature(st, fp));
  }
  // Overloaded curried functions: show the overload signatures.
  for (const st of fp.statements) {
    if (ts.isFunctionDeclaration(st) && st.name && !st.body) {
      const name = st.name.text;
      const prev = curried.get(`${name}#overloads`);
      curried.set(`${name}#overloads`, prev ? `${prev}\n${signature(st, fp)}` : signature(st, fp));
    }
  }

  const add = (sf: ts.SourceFile, e: Omit<Entry, 'section' | 'description' | 'examples'>, group: ts.Node[]) => {
    const doc = group.map((n) => docOf(n, sf)).find((d) => d?.tags.has('section'));
    if (!doc) return;
    const section = doc.tags.get('section')?.[0] ?? '';
    if (!SECTIONS.includes(section)) throw new Error(`${e.title}: unknown @section "${section}"`);
    entries.push({ ...e, section, description: doc.description, examples: doc.tags.get('example') ?? [] });
  };

  // Curried functions that mirror a Stream method are shown with the method, not on their own.
  const streamClass = parse('src/stream.ts').statements.find(
    (st): st is ts.ClassDeclaration => ts.isClassDeclaration(st) && st.name?.text === 'Stream',
  );
  const curriedOfMethod = new Set<string>();
  for (const m of streamClass?.members ?? []) {
    if (ts.isMethodDeclaration(m)) curriedOfMethod.add(CURRIED_NAME[m.name.getText()] ?? m.name.getText());
  }

  for (const file of FILES) {
    const sf = parse(file);
    const functions = new Map<string, ts.FunctionDeclaration[]>();
    for (const st of sf.statements) {
      if (ts.isFunctionDeclaration(st) && st.name && isExported(st)) {
        functions.set(st.name.text, [...(functions.get(st.name.text) ?? []), st]);
      } else if (ts.isClassDeclaration(st) && st.name?.text === 'Stream') {
        add(sf, { id: 'stream', title: 'Stream', signatures: [declarationText(st, sf)] }, [st]);
        const methods = new Map<string, ts.MethodDeclaration[]>();
        for (const m of st.members) {
          if (ts.isMethodDeclaration(m)) methods.set(m.name.getText(sf), [...(methods.get(m.name.getText(sf)) ?? []), m]);
        }
        for (const [name, group] of methods) {
          const decls = group.some((m) => !m.body) ? group.filter((m) => !m.body) : group;
          const display = name === '[Symbol.asyncIterator]' ? 'for await' : `stream.${name}(${paramNames(group[0] as ts.MethodDeclaration)})`;
          const curriedName = CURRIED_NAME[name] ?? name;
          add(sf, {
            id: `stream-${name.replace(/\W+/g, '')}`,
            title: display,
            signatures: signatures(decls, sf),
            curried: curried.get(`${curriedName}#overloads`) ?? curried.get(curriedName),
          }, group);
        }
      } else if (
        (ts.isInterfaceDeclaration(st) || ts.isTypeAliasDeclaration(st) || ts.isClassDeclaration(st)) &&
        st.name &&
        isExported(st)
      ) {
        add(sf, { id: st.name.text.toLowerCase(), title: st.name.text, signatures: [declarationText(st, sf)] }, [st]);
      } else if (ts.isVariableStatement(st) && isExported(st)) {
        const name = st.declarationList.declarations[0]?.name.getText(sf) ?? '';
        add(sf, { id: name.toLowerCase(), title: name, signatures: [signature(st, sf).replace(/\s*=[^]*$/, '')] }, [st]);
      }
    }
    for (const [name, group] of functions) {
      if (file === 'src/fp.ts' && curriedOfMethod.has(name)) continue; // listed with their methods
      const decls = group.some((f) => !f.body) ? group.filter((f) => !f.body) : group;
      add(sf, {
        id: name.toLowerCase(),
        title: `${name}(${paramNames(group.at(-1) as ts.FunctionDeclaration)})`,
        signatures: signatures(decls, sf),
      }, group);
    }
  }
  return entries;
}

function isExported(node: ts.Node): boolean {
  return ts.getCombinedModifierFlags(node as ts.Declaration) & ts.ModifierFlags.Export ? true : false;
}

// --- rendering -----------------------------------------------------------------

const highlighter = await createHighlighter({ themes: ['github-light', 'github-dark'], langs: ['ts', 'sh'] });
const highlight = (code: string, lang = 'ts') =>
  highlighter.codeToHtml(code, { lang: lang === 'bash' ? 'sh' : lang || 'ts', themes: { light: 'github-light', dark: 'github-dark' } });

const marked = new Marked({
  renderer: {
    code: ({ text, lang }) => highlight(text, lang),
  },
});

function linkify(text: string, ids: Map<string, string>): string {
  return text.replace(/\{@link\s+([\w.]+)\s*\}/g, (_, target: string) => {
    const id = ids.get(target);
    if (!id) throw new Error(`Unresolved {@link ${target}}`);
    const label = target.startsWith('Stream.') ? `stream.${target.slice(7)}` : target;
    return `[\`${label}\`](#${id})`;
  });
}

function escape(s: string): string {
  return s.replace(/&/g, '&amp;').replace(/</g, '&lt;').replace(/>/g, '&gt;').replace(/"/g, '&quot;');
}

interface Recipe {
  id: string;
  title: string;
  markdown: string;
}

/** docs/examples.md: an optional preamble, then one recipe per `## Title`. */
function parseExamples(md: string): { preamble: string; recipes: Recipe[] } {
  const [preamble = '', ...parts] = md.split(/^## /m);
  const recipes = parts.map((part) => {
    const newline = part.indexOf('\n');
    const title = part.slice(0, newline).trim();
    return { id: `example-${slug(title)}`, title, markdown: part.slice(newline + 1) };
  });
  return { preamble: preamble.trim(), recipes };
}

function render(entries: Entry[], intro: string, examples: string, version: string): string {
  const ids = new Map<string, string>();
  for (const e of entries) {
    const key = e.id.startsWith('stream-') ? `Stream.${e.title.replace(/^stream\.(\w+).*/, '$1')}` : e.title.replace(/\(.*$/, '');
    ids.set(key, e.id);
  }

  const bySection = SECTIONS.map((section) => ({ section, items: entries.filter((e) => e.section === section) }));
  const nav = bySection
    .map(
      ({ section, items }) => `
      <li class="nav-section"><a href="#${slug(section)}">${section}</a>
        <ul>${items.map((e) => `<li><a href="#${e.id}">${escape(e.title)}</a></li>`).join('')}</ul>
      </li>`,
    )
    .join('');
  const body = bySection
    .map(
      ({ section, items }) => `
    <section id="${slug(section)}">
      <h2>${section}</h2>
      ${items
        .map(
          (e) => `
      <article id="${e.id}">
        <h3><a class="anchor" href="#${e.id}">${escape(e.title)}</a></h3>
        ${highlight(e.signatures.join('\n'))}
        ${e.curried ? `<p class="curried">Curried form, for <code>through</code>:</p>${highlight(e.curried)}` : ''}
        <div class="description">${marked.parse(linkify(e.description, ids)) as string}</div>
        ${e.examples.map((x) => highlight(x)).join('')}
      </article>`,
        )
        .join('')}
    </section>`,
    )
    .join('');

  const { preamble, recipes } = parseExamples(examples);
  const examplesNav = `
      <li class="nav-section"><a href="#examples">Examples</a>
        <ul>${recipes.map((r) => `<li><a class="example-link" href="#${r.id}">${escape(r.title)}</a></li>`).join('')}</ul>
      </li>`;
  const examplesBody = `
    <section id="examples">
      <h2>Examples</h2>
      <div class="description">${marked.parse(linkify(preamble, ids)) as string}</div>
      ${recipes
        .map(
          (r) => `
      <article id="${r.id}" class="example">
        <h3><a class="anchor" href="#${r.id}">${escape(r.title)}</a></h3>
        <div class="description">${marked.parse(linkify(r.markdown, ids)) as string}</div>
      </article>`,
        )
        .join('')}
    </section>`;

  const template = readFileSync(join(ROOT, 'docs/template.html'), 'utf8');
  return template
    .replaceAll('{{version}}', version)
    .replace('{{nav}}', nav + examplesNav)
    .replace('{{intro}}', marked.parse(linkify(intro, ids)) as string)
    .replace('{{api}}', body + examplesBody)
    .replace('{{style}}', readFileSync(join(ROOT, 'docs/style.css'), 'utf8'));
}

function slug(s: string): string {
  return s.toLowerCase().replace(/[^a-z0-9]+/g, '-');
}

// --- example checking ----------------------------------------------------------

/** Names exported from src/index.ts, split into values and types (for `verbatimModuleSyntax`). */
function publicExports(): { values: string[]; types: string[] } {
  const values = new Set<string>();
  const types = new Set<string>();
  const visit = (file: string) => {
    const sf = parse(file);
    for (const st of sf.statements) {
      if (ts.isExportDeclaration(st)) {
        if (!st.exportClause) {
          visit(join(file, '..', (st.moduleSpecifier as ts.StringLiteral).text));
        } else if (ts.isNamedExports(st.exportClause)) {
          for (const el of st.exportClause.elements) (st.isTypeOnly || el.isTypeOnly ? types : values).add(el.name.text);
        }
      } else if (isExported(st)) {
        const name = (st as ts.DeclarationStatement).name?.getText(sf);
        if (!name) continue;
        (ts.isTypeAliasDeclaration(st) || ts.isInterfaceDeclaration(st) ? types : values).add(name);
      }
    }
  };
  visit('src/index.ts');
  return { values: [...values], types: [...types] };
}

async function checkExamples(snippets: Array<{ name: string; code: string }>): Promise<void> {
  rmSync(CHECK, { recursive: true, force: true });
  mkdirSync(CHECK);
  const { values, types } = publicExports();
  const header = `import { ${values.join(', ')} } from '../src/index.ts';\nimport type { ${types.join(', ')} } from '../src/index.ts';\n`;
  snippets.forEach(({ name, code }, i) => {
    const source = code.includes("from 'strop'")
      ? code.replaceAll("from 'strop'", "from '../src/index.ts'")
      : header + code;
    writeFileSync(join(CHECK, fileName(i, name)), `${source}\nexport {};\n`);
  });
  writeFileSync(
    join(CHECK, 'tsconfig.json'),
    JSON.stringify({
      extends: '../tsconfig.json',
      compilerOptions: { noUnusedLocals: false, noUnusedParameters: false, isolatedDeclarations: false, declaration: false },
      include: ['*.ts'],
    }),
  );
  try {
    execFileSync(join(ROOT, 'node_modules/.bin/tsc'), ['-p', CHECK], { stdio: 'pipe' });
  } catch (e) {
    const out = (e as { stdout?: Buffer }).stdout?.toString() ?? String(e);
    throw new Error(`Doc examples failed to typecheck (see ${CHECK}):\n${out}`);
  }
  console.log(`Typechecked ${snippets.length} examples.`);
  await runExamples(snippets);
  rmSync(CHECK, { recursive: true, force: true });
}

const fileName = (i: number, name: string) => `${String(i).padStart(3, '0')}-${name.replace(/\W+/g, '_')}.ts`;

/** Run every typechecked example that shows a result, asserting each `// =>` line. */
async function runExamples(snippets: Array<{ name: string; code: string }>): Promise<void> {
  const RUN = join(CHECK, 'run');
  mkdirSync(RUN);
  const jobs: Array<{ file: string; name: string; checks: number }> = [];
  snippets.forEach(({ name, code }, i) => {
    if (!code.includes('// =>')) return;
    const file = fileName(i, name);
    const checked = readFileSync(join(CHECK, file), 'utf8').replaceAll("from '../src/index.ts'", "from '../../src/index.ts'");
    const { code: asserted, checks } = withAssertions(checked, name);
    writeFileSync(join(RUN, file), `${EXPECT_HELPER}\n${asserted}`);
    jobs.push({ file, name, checks });
  });
  const run = promisify(execFile);
  const failures = (
    await Promise.all(
      jobs.map(({ file, name }) =>
        run(process.execPath, [file], { cwd: RUN, timeout: 20_000 }).then(
          () => undefined,
          (e: { stderr?: string; message: string }) => `${name} (${file}):\n${e.stderr || e.message}`,
        ),
      ),
    )
  ).filter((f) => f !== undefined);
  if (failures.length > 0) throw new Error(`Doc examples failed when run (see ${RUN}):\n\n${failures.join('\n')}`);
  const total = jobs.reduce((n, j) => n + j.checks, 0);
  console.log(`Ran ${jobs.length} examples, checking ${total} results.`);
}

const EXPECT_HELPER = `import { inspect as __inspect, isDeepStrictEqual as __equal } from 'node:util';
function __expect(actual: unknown, expected: unknown, where: string): void {
  if (!__equal(actual, expected)) {
    console.error(\`\${where}\\n  expected: \${__inspect(expected, { depth: 5 })}\\n  actual:   \${__inspect(actual, { depth: 5 })}\`);
    process.exitCode = 1;
  }
}`;

/** Rewrite each `expr; // => expected` statement into `__expect(expr, expected, where);`. */
function withAssertions(code: string, name: string): { code: string; checks: number } {
  const sf = ts.createSourceFile('example.ts', code, ts.ScriptTarget.Latest, true);
  const edits: Array<{ start: number; end: number; text: string }> = [];
  const visit = (node: ts.Node) => {
    if (ts.isExpressionStatement(node)) {
      const comment = ts.getTrailingCommentRanges(code, node.end)?.[0];
      const text = comment && code.slice(comment.pos, comment.end);
      const m = text && /^\/\/ => (.*)$/.exec(text);
      if (m) {
        const expected = leadingExpression(m[1] as string);
        const where = JSON.stringify(`${name}: ${node.expression.getText(sf).replace(/\s+/g, ' ')}`);
        edits.push({ start: node.getStart(sf), end: node.end, text: `__expect(${node.expression.getText(sf)}, (${expected}), ${where});` });
        return;
      }
    }
    ts.forEachChild(node, visit);
  };
  visit(sf);
  let out = code;
  for (const { start, end, text } of edits.toReversed()) out = out.slice(0, start) + text + out.slice(end);
  return { code: out, checks: edits.length };
}

/** The first JS expression in `text`: up to a top-level `,` or `:`, or the end. */
function leadingExpression(text: string): string {
  let depth = 0;
  let quote: string | undefined;
  for (let i = 0; i < text.length; i++) {
    const c = text[i] as string;
    if (quote) {
      if (c === '\\') i++;
      else if (c === quote) quote = undefined;
    } else if (c === "'" || c === '"' || c === '`') quote = c;
    else if ('([{'.includes(c)) depth++;
    else if (')]}'.includes(c)) depth--;
    else if (depth === 0 && (c === ',' || c === ':')) return text.slice(0, i).trim();
  }
  return text.trim();
}

// --- main --------------------------------------------------------------------

const entries = collect();
const intro = readFileSync(join(ROOT, 'docs/intro.md'), 'utf8');
const examples = readFileSync(join(ROOT, 'docs/examples.md'), 'utf8');
const version = JSON.parse(readFileSync(join(ROOT, 'package.json'), 'utf8')).version as string;

await checkExamples([
  ...entries.flatMap((e) => e.examples.map((code) => ({ name: e.id, code }))),
  ...[...intro.matchAll(/```ts\n([^]*?)```/g)].map((m) => ({ name: 'intro', code: m[1] as string })),
  ...parseExamples(examples).recipes.flatMap((r) =>
    [...r.markdown.matchAll(/```ts\n([^]*?)```/g)].map((m) => ({ name: r.id, code: m[1] as string })),
  ),
]);

mkdirSync(OUT, { recursive: true });
writeFileSync(join(OUT, 'index.html'), render(entries, intro, examples, version));
console.log(`Wrote site/index.html (${entries.length} entries).`);
