// Fails when the npm tarball would ship something it must not (tests, sources, fixtures, env files)
// or miss something it needs (entry points, types, CLI, README, LICENSE).
import { execSync } from 'node:child_process';

const [pack] = JSON.parse(execSync('npm pack --dry-run --json', { encoding: 'utf8' }));
const files = pack.files.map((file) => file.path);
const required = ['dist/index.js', 'dist/index.d.ts', 'dist/cli/bin.js', 'README.md', 'LICENSE', 'package.json'];
const forbidden = [/^src\//, /^test\//, /__tests__/, /\.test\./, /^examples\//, /(^|\/)\.env/];

const missing = required.filter((path) => !files.includes(path));
const leaked = files.filter((path) => forbidden.some((pattern) => pattern.test(path)));
if (missing.length || leaked.length) {
  console.error(
    `package check failed\n  missing: ${missing.join(', ') || '-'}\n  must not ship: ${leaked.join(', ') || '-'}`,
  );
  process.exit(1);
}
console.error(`package ok: ${files.length} files, ${(pack.unpackedSize / 1024).toFixed(0)} kB unpacked`);
