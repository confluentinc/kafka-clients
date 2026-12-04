// Copyright 2026 Confluent Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

'use strict';

// The tests of javascript/soak/bootstrap.sh, the box's one-time setup. It is
// dotnet/soak/bootstrap.sh's but for its Node.js and its collector, and these
// test those: that its Node.js is the one CI builds the addon with, that a
// collector already running (another soak's) is left alone, and that it never
// replaces a ~/.node it did not install. They run a copy of it in a temporary
// tree, HOME and TMPDIR there too, every command that would change the
// machine (sudo, systemctl, curl, wget, the checksum, cargo, node, npm and
// build.sh) a stand-in that records its arguments. They need bash and tar.

const assert = require('node:assert/strict');
const fs = require('node:fs');
const os = require('node:os');
const path = require('node:path');
const { spawnSync } = require('node:child_process');

const JS_DIR = path.join(__dirname, '..', '..');
const BOOTSTRAP_SH = path.join(JS_DIR, 'soak', 'bootstrap.sh');
const OTEL_CONFIG = path.join(JS_DIR, 'soak', 'otel-config.yaml');
const CI_SCRIPT = path.join(JS_DIR, '..', '.semaphore', 'build-javascript-native.sh');

/**
 * The values of a shell script's `NAME=value` lines.
 * @param {string} file the script
 * @param {string[]} names the variables
 * @returns {Record<string, string>}
 */
function assignments(file, names) {
  const text = fs.readFileSync(file, 'utf8');
  /** @type {Record<string, string>} */
  const values = {};
  for (const name of names) {
    const match = new RegExp(`^${name}=(\\S+)$`, 'm').exec(text);
    assert.ok(match, `${path.relative(JS_DIR, file)} has no ${name}= line`);
    values[name] = match[1];
  }
  return values;
}

const { NODE_VERSION, NODE_SHA256_X64 } = assignments(BOOTSTRAP_SH, ['NODE_VERSION', 'NODE_SHA256_X64']);
const FILL_IN_TOKENS = ['FILL_IN_REGION_HERE', 'FILL_IN_ROLE_ARN_HERE', 'FILL_IN_REMOTE_WRITE_ENDPOINT_HERE'];

/**
 * Writes a stand-in command that appends `<name> <args>` to $STUB_LOG, then runs `body`.
 * @param {string} dir where
 * @param {string} name the command
 * @param {string} [body] its shell body
 */
function stub(dir, name, body = 'exit 0') {
  fs.mkdirSync(dir, { recursive: true });
  fs.writeFileSync(path.join(dir, name), `#!/bin/sh\necho "${name} $*" >> "$STUB_LOG"\n${body}\n`, { mode: 0o755 });
}

/**
 * A copy of bootstrap.sh in a temporary tree, with its stand-ins and a HOME.
 * @param {{ filled?: boolean, collectorRunning?: boolean, node?: string }} [options] whether
 *   otel-config.yaml's FILL_IN values are filled in, what `systemctl is-active` says, and the
 *   version ~/.node/bin/node reports (no ~/.node if not given)
 */
function sandbox({ filled = false, collectorRunning = false, node } = {}) {
  const root = fs.mkdtempSync(path.join(os.tmpdir(), 'js-soak-bootstrap-'));
  const soakDir = path.join(root, 'repo', 'javascript', 'soak');
  fs.mkdirSync(soakDir, { recursive: true });
  fs.copyFileSync(BOOTSTRAP_SH, path.join(soakDir, 'bootstrap.sh'));
  const config = fs.readFileSync(OTEL_CONFIG, 'utf8');
  fs.writeFileSync(path.join(soakDir, 'otel-config.yaml'), filled ? config.replace(/FILL_IN_[A-Z_]+_HERE/g, 'filled') : config);
  stub(soakDir, 'build.sh');
  const bin = path.join(root, 'bin');
  stub(bin, 'uname', 'echo x86_64');
  stub(bin, 'sudo');
  stub(bin, 'systemctl', collectorRunning ? 'exit 0' : 'exit 3');
  // The download: the file -o names gets $FAKE_TARBALL.
  stub(bin, 'curl', 'while [ $# -gt 0 ]; do [ "$1" = -o ] && out="$2"; shift; done\ncp "$FAKE_TARBALL" "$out"');
  stub(bin, 'wget');
  // The check's input, `<sha256>  <file>`, is recorded, and its verdict is $SHA_EXIT.
  stub(bin, 'sha256sum', 'cat >> "$STUB_LOG"\nexit "${SHA_EXIT:-0}"');
  const home = path.join(root, 'home');
  stub(path.join(home, '.cargo', 'bin'), 'cargo');
  if (node !== undefined) {
    stub(path.join(home, '.node', 'bin'), 'node', `echo ${node}`);
    stub(path.join(home, '.node', 'bin'), 'npm', 'echo 10.9.0');
  }
  return { root, soakDir, home, log: path.join(root, 'calls') };
}

/**
 * A tarball shaped like Node.js's, whose node and npm are stand-ins.
 * @param {{ root: string }} box the sandbox
 */
function fakeNodeTarball(box) {
  const top = `node-v${NODE_VERSION}-linux-x64`;
  stub(path.join(box.root, 'tarball', top, 'bin'), 'node', `echo v${NODE_VERSION}`);
  stub(path.join(box.root, 'tarball', top, 'bin'), 'npm', 'echo 10.9.0');
  const file = path.join(box.root, `${top}.tar.gz`);
  // COPYFILE_DISABLE: no AppleDouble entries from macOS's tar.
  const tar = spawnSync('tar', ['-czf', file, '-C', path.join(box.root, 'tarball'), top], {
    env: { ...process.env, COPYFILE_DISABLE: '1' },
  });
  assert.equal(tar.status, 0, String(tar.stderr));
  return file;
}

/**
 * Runs the sandbox's bootstrap.sh.
 * @param {ReturnType<typeof sandbox>} box the sandbox
 * @param {Record<string, string>} [env] more environment
 * @param {string[]} [args] its arguments
 */
function bootstrap(box, env = {}, args = ['abc123']) {
  const result = spawnSync('bash', [path.join(box.soakDir, 'bootstrap.sh'), ...args], {
    encoding: 'utf8',
    env: { PATH: `${path.join(box.root, 'bin')}:${process.env.PATH}`, HOME: box.home, TMPDIR: box.root, STUB_LOG: box.log, ...env },
  });
  const calls = fs.existsSync(box.log) ? fs.readFileSync(box.log, 'utf8').split('\n').filter(Boolean) : [];
  return { status: result.status, stdout: result.stdout, stderr: result.stderr, calls };
}

/**
 * The calls that would have changed the machine.
 * @param {string[]} calls the recorded calls
 */
function changes(calls) {
  return calls.filter((call) => /^(sudo|curl|wget|cargo|build\.sh) /.test(call));
}

/**
 * What bootstrap.sh left in the sandbox's TMPDIR and HOME.
 * @param {{ root: string, home: string }} box the sandbox
 */
function leftovers(box) {
  return [
    ...fs.readdirSync(box.root).filter((name) => name.startsWith('tmp.')),
    ...fs.readdirSync(box.home).filter((name) => name.startsWith('.node.')),
  ];
}

const APT = [
  'sudo apt-get update',
  'sudo apt-get install -y git curl wget build-essential pkg-config libssl-dev python3 bzip2 libjemalloc2',
];

test("bootstrap.sh's Node.js is the one CI builds the addon with", () => {
  const pin = ['NODE_VERSION', 'NODE_SHA256_X64', 'NODE_SHA256_ARM64'];
  assert.deepEqual(assignments(BOOTSTRAP_SH, pin), assignments(CI_SCRIPT, pin));
});

test('with no collector running, an otel-config.yaml not filled in stops it before anything changes', () => {
  const box = sandbox({ node: `v${NODE_VERSION}` });
  const result = bootstrap(box);
  assert.equal(result.status, 1);
  for (const token of FILL_IN_TOKENS) assert.match(result.stderr, new RegExp(`^ERROR: ${token} is not filled in otel-config.yaml$`, 'm'));
  assert.deepEqual(changes(result.calls), []);
});

test('a collector already running is left alone, and its configuration is not needed', () => {
  const box = sandbox({ collectorRunning: true, node: `v${NODE_VERSION}` });
  const result = bootstrap(box, {}, ['abc123', 'batch-1']);
  assert.equal(result.status, 0, result.stderr);
  assert.match(result.stdout, /^>>> otelcol-contrib is already running: leaving it, and its config, alone$/m);
  assert.doesNotMatch(result.stdout, /Configuration validation/);
  assert.deepEqual(changes(result.calls), [...APT, `build.sh --src ${path.join(box.root, 'repo')} --sha abc123 --label batch-1`]);
  assert.match(result.stdout, new RegExp(`^>>> Node\\.js v${NODE_VERSION} is already in ${box.home}/\\.node$`, 'm'));
  assert.deepEqual(leftovers(box), []);
});

test("with none running, the collector is installed with this directory's configuration", () => {
  const box = sandbox({ filled: true, node: `v${NODE_VERSION}` });
  const result = bootstrap(box);
  assert.equal(result.status, 0, result.stderr);
  assert.match(result.stdout, /^Configuration validation passed\.$/m);
  const calls = changes(result.calls);
  assert.deepEqual(calls.slice(0, 2), APT);
  assert.match(
    calls[2],
    /^wget -O \S+\/otelcol-contrib\.deb https:\/\/github\.com\/\S+\/v0\.130\.0\/otelcol-contrib_0\.130\.0_linux_amd64\.deb$/,
  );
  assert.match(calls[3], /^sudo dpkg -i \S+\/otelcol-contrib\.deb$/);
  assert.deepEqual(calls.slice(4), [
    `sudo cp ${path.join(box.soakDir, 'otel-config.yaml')} /etc/otelcol-contrib/config.yaml`,
    'sudo systemctl restart otelcol-contrib',
    `build.sh --src ${path.join(box.root, 'repo')} --sha abc123 --label bootstrap`,
  ]);
  assert.deepEqual(leftovers(box), []);
});

test('a ~/.node that does not hold its Node.js is refused before anything changes', () => {
  for (const [node, holds] of [
    ['v20.0.0', 'v20.0.0'],
    [undefined, 'no Node.js'],
  ]) {
    const box = sandbox({ filled: true, node });
    if (node === undefined) fs.mkdirSync(path.join(box.home, '.node'));
    const result = bootstrap(box);
    assert.equal(result.status, 1, `${holds}: ${result.stderr}`);
    assert.match(
      result.stderr,
      new RegExp(
        `^ERROR: ${box.home}/\\.node exists but does not hold Node\\.js v${NODE_VERSION} \\(it holds ${holds}\\)\\. Move it aside and re-run; nothing was changed\\.$`,
        'm',
      ),
    );
    assert.deepEqual(changes(result.calls), []);
  }
});

test('Node.js is downloaded, checked against the pinned SHA-256 and moved into ~/.node whole', () => {
  const box = sandbox({ collectorRunning: true });
  const result = bootstrap(box, { FAKE_TARBALL: fakeNodeTarball(box) });
  assert.equal(result.status, 0, result.stderr);
  const tarball = `node-v${NODE_VERSION}-linux-x64.tar.gz`;
  const downloads = result.calls.filter((call) => call.startsWith('curl '));
  assert.equal(downloads.length, 1);
  assert.match(
    downloads[0],
    new RegExp(`^curl --proto =https --tlsv1\\.2 -sSfL -o \\S+/${tarball} https://nodejs\\.org/dist/v${NODE_VERSION}/${tarball}$`),
  );
  assert.ok(
    result.calls.some((call) => call.startsWith(`${NODE_SHA256_X64}  `) && call.endsWith(`/${tarball}`)),
    `no check against the pinned SHA-256 in ${JSON.stringify(result.calls)}`,
  );
  assert.equal(fs.readFileSync(path.join(box.home, '.node', 'bin', 'node'), 'utf8').includes(`echo v${NODE_VERSION}`), true);
  assert.match(result.stdout, new RegExp(`^>>> Node\\.js v${NODE_VERSION}, npm 10\\.9\\.0$`, 'm'));
  assert.deepEqual(leftovers(box), []);
});

test('a download without the pinned SHA-256 installs nothing', () => {
  const box = sandbox({ collectorRunning: true });
  const result = bootstrap(box, { FAKE_TARBALL: fakeNodeTarball(box), SHA_EXIT: '1' });
  assert.equal(result.status, 1);
  assert.match(result.stderr, new RegExp(`^ERROR: node-v${NODE_VERSION}-linux-x64\\.tar\\.gz does not have the pinned SHA-256$`, 'm'));
  assert.equal(fs.existsSync(path.join(box.home, '.node')), false);
  assert.ok(!result.calls.some((call) => call.startsWith('build.sh ')));
  assert.deepEqual(leftovers(box), []);
});
