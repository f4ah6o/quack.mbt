import { execFileSync } from 'node:child_process';
import { cpSync, mkdirSync, readdirSync, statSync } from 'node:fs';
import { resolve } from 'node:path';

const out = resolve(process.argv[2] ?? 'dist');
mkdirSync(out, { recursive: true });
for (const name of readdirSync('web')) cpSync(resolve('web', name), resolve(out, name));
for (const [target, suffix] of [['js', 'js'], ['wasm-gc', 'wasm']]) {
  execFileSync('moon', ['build', '--release', '--target', target, 'src/browser'], { stdio: 'inherit' });
  const destination = resolve(out, `quack-core.${suffix}`);
  cpSync(resolve('_build', target, 'release/build/f4ah6o/quack/browser', `browser.${suffix}`), destination);
  console.log(`${target}: ${statSync(destination).size} bytes`);
}
cpSync('conformance/coverage.json', resolve(out, 'coverage.json'));
