import { pathToFileURL } from 'node:url';
import { parseArgs } from 'node:util';
import { messageFor, requireEvidence } from './errors.js';
import { compare, ingest } from './lab.js';
import { audit } from './report/audit.js';
import { Archive } from './report/archive.js';
import { pageOf, pageOfSession, summaryOf, summaryOfSession } from './report/query.js';

const HELP = [
  'Lensline archives and compares local ELF capture evidence.',
  '  ingest --store DIR --capture FILE --catalog FILE --workload NAME',
  '  list --store DIR',
  '  show --store DIR --session ID',
  '  read --store DIR --session ID --view calls|mappings|diagnostics [--lane N] [--after SEQ] [--limit N]',
  '  verify --store DIR --session ID [--expect SHA256] [--capture FILE --catalog FILE]',
  '  compare --store DIR --baseline ID --candidate ID',
].join('\n');

const REQUIRED = {
  ingest: ['store', 'capture', 'catalog', 'workload'],
  list: ['store'],
  show: ['store', 'session'],
  read: ['store', 'session', 'view'],
  verify: ['store', 'session'],
  compare: ['store', 'baseline', 'candidate'],
};

const OPTIONAL = {
  read: ['lane', 'after', 'limit'],
  verify: ['expect', 'capture', 'catalog'],
};

function argsFor(command, args) {
  requireEvidence(Object.hasOwn(REQUIRED, command), 'ARGUMENTS', 'Unknown command');
  const allowed = [...REQUIRED[command], ...(OPTIONAL[command] ?? [])];
  const options = Object.fromEntries(allowed.map(key => [key, { type: 'string' }]));
  let parsed;
  try {
    parsed = parseArgs({ args, options, strict: true, tokens: true });
  } catch (error) {
    requireEvidence(false, 'ARGUMENTS', error.message);
  }
  const seen = new Set();
  for (const token of parsed.tokens) {
    requireEvidence(!seen.has(token.name), 'ARGUMENTS', 'Repeated option --' + token.name);
    seen.add(token.name);
  }
  for (const key of REQUIRED[command]) {
    requireEvidence(parsed.values[key], 'ARGUMENTS', 'Required option --' + key);
  }
  return parsed.values;
}

function optionalInteger(options, key) {
  if (!Object.hasOwn(options, key)) return undefined;
  requireEvidence(/^(0|[1-9][0-9]*)$/u.test(options[key]), 'ARGUMENTS', 'Expected an integer for --' + key);
  return Number(options[key]);
}

export async function run(args) {
  const [command, ...rest] = args;
  if (command === undefined || command === '--help') return HELP;
  const options = argsFor(command, rest);
  const archive = new Archive(options.store);
  switch (command) {
    case 'ingest':
      return ingest(archive, options);
    case 'list':
      return { sessions: await archive.list() };
    case 'show':
      return show(archive, options.session);
    case 'read':
      return read(archive, options);
    case 'verify':
      return audit(archive, options.session, options);
    case 'compare':
      return compare(archive, options.baseline, options.candidate);
  }
}

async function show(archive, session) {
  const item = await archive.read(session);
  try {
    return item.format === 2 ? summaryOfSession(item) : summaryOf(item);
  } finally {
    if (item.format === 2) await item.close();
  }
}

async function read(archive, options) {
  const item = await archive.read(options.session);
  try {
    const paging = {
      lane: optionalInteger(options, 'lane'),
      after: optionalInteger(options, 'after'),
      limit: optionalInteger(options, 'limit'),
    };
    return item.format === 2
      ? pageOfSession(item, options.view, paging)
      : pageOf(item, options.view, paging);
  } finally {
    if (item.format === 2) await item.close();
  }
}

if (process.argv[1] && import.meta.url === pathToFileURL(process.argv[1]).href) {
  try {
    const result = await run(process.argv.slice(2));
    process.stdout.write((typeof result === 'string' ? result : JSON.stringify(result)) + '\n');
  } catch (error) {
    process.stderr.write(JSON.stringify(messageFor(error)) + '\n');
    process.exitCode = 1;
  }
}
