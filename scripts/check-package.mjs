import { execFileSync, spawnSync } from 'node:child_process';
import { copyFileSync, mkdirSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join, resolve } from 'node:path';

// Run after build. Both consumers install the same tarball outside the workspace.
const temporary = mkdtempSync(join(tmpdir(), 'workers-outbox-package-'));
const pkg = JSON.parse(readFileSync('package.json', 'utf8'));
const peerVersions = [
  pkg.peerDependencies['drizzle-orm'].split(' || ')[0].replace(/^>=/, ''),
  pkg.devDependencies['drizzle-orm'],
];
// Reuse the dependencies pinned by the workspace lockfile. Only the other peer
// version needs to come from the npm cache or registry.
const local = (name) => resolve('node_modules', name);
const dependencies = [
  ...Object.keys(pkg.dependencies),
  '@electric-sql/pglite',
  '@types/node',
  '@types/pg',
  'pg',
  'zod',
].map(local);

try {
  const archive = execFileSync(
    'npm',
    ['pack', '--silent', '--ignore-scripts', '--pack-destination', temporary],
    { encoding: 'utf8' },
  ).trim();

  for (const version of peerVersions) {
    console.log(`Checking ${archive} with drizzle-orm@${version}`);
    const cwd = join(temporary, version);
    mkdirSync(cwd);
    writeFileSync(join(cwd, 'package.json'), '{"private":true,"type":"module"}');
    copyFileSync('scripts/package-consumer.mts', join(cwd, 'consumer.mts'));
    execFileSync(
      'npm',
      [
        'install',
        '--ignore-scripts',
        '--no-audit',
        '--no-fund',
        join(temporary, archive),
        version === pkg.devDependencies['drizzle-orm']
          ? local('drizzle-orm')
          : `drizzle-orm@${version}`,
        ...dependencies,
      ],
      { cwd, stdio: 'inherit' },
    );
    checkTypes(cwd);
    execFileSync(process.execPath, ['consumer.mjs'], { cwd, stdio: 'inherit' });
  }
} finally {
  rmSync(temporary, { recursive: true, force: true });
}

function checkTypes(cwd) {
  const args = [
    '--ignoreConfig',
    '--types',
    'node',
    '--strict',
    '--target',
    'ES2023',
    '--module',
    'nodenext',
    '--pretty',
    'false',
    'consumer.mts',
  ];
  execFileSync('tsc', ['--skipLibCheck', ...args], { cwd, stdio: 'inherit' });

  // PGlite and Drizzle reference optional third-party declarations (Emscripten,
  // mysql2, etc.). Still fail for errors in our own .d.mts files and the consumer.
  const result = spawnSync('tsc', ['--noEmit', ...args], { cwd, encoding: 'utf8' });
  if (result.error) throw result.error;
  if (result.status === 0) return;

  const errors = result.stdout.split('\n').filter((line) => line.includes('error TS'));
  const ownErrors = errors.filter((line) => !/^(?:.*\/)?node_modules\/(?!@makerkit\/)/.test(line));
  if (ownErrors.length > 0 || errors.length === 0) {
    throw new Error(ownErrors.join('\n') || result.stderr || result.stdout || 'tsc failed');
  }
}
