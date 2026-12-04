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

// The tests of javascript/soak/run.sh, the soak's supervisor on the box. Its
// supervisor logic is python/soak/run.sh's, unchanged, and tested there
// (python/soak/test/test_run_sh.py); these test what this copy changes, and
// that its rotation works here too. They drive the real run.sh with a
// stand-in for node (SOAK_NODE), so what is asserted is what the supervisor
// would hand the soak client (its flags, its configuration, its environment)
// and what it does with each exit code. The stand-in passes the pre-flight
// (`node -e`) and, unless a test gives it another body, records what it was
// given and exits 2 (EXIT_FATAL, never restarted), so run.sh stops after one
// child. One test runs the real soak client under run.sh, against no broker,
// its topic created on the MockAdminClient (_preload_mock_admin.js, through
// NODE_OPTIONS). They need bash, and the perl and bzip2 run.sh itself needs.

const assert = require('node:assert/strict');
const fs = require('node:fs');
const os = require('node:os');
const path = require('node:path');
const { spawn, spawnSync } = require('node:child_process');

const { parseProperties } = require('../_common');
const { EXIT_FATAL, EXIT_OK, EXIT_TRANSIENT_STARTUP, parseArgs } = require('../soak/soakclient');

const RUN_SH = path.join(__dirname, '..', '..', 'soak', 'run.sh');
const SOAKCLIENT = path.join(__dirname, '..', 'soak', 'soakclient.js');
const PRELOAD_MOCK_ADMIN = path.join(__dirname, '_preload_mock_admin.js');

/** The client tuning HI=true appends to a copy of the configuration. */
const HI_TUNING = [
  'consumer.fetch.max.bytes=52428800',
  'consumer.max.partition.fetch.bytes=10485760',
  'producer.batch.size=1048576',
  'producer.compression.type=lz4',
];

/** A fresh directory for one run: run.sh's log directory, and the stand-in's. */
function tmpDir() {
  return fs.mkdtempSync(path.join(os.tmpdir(), 'js-soak-run-'));
}

/**
 * The stand-in for node, which counts its calls in <dir>/calls, answers the
 * pre-flight with `preflight`, and is otherwise the soak client `body`.
 *
 * @param {string} dir where it is written
 * @param {string} body a shell script: the soak client
 * @param {string} [preflight] a shell script: `node -e`, the pre-flight
 * @returns {string} its path
 */
function writeStub(dir, body, preflight = 'exit 0') {
  const stub = path.join(dir, 'stub-node');
  fs.writeFileSync(stub, `#!/bin/sh\necho call >> "$STUB_DIR/calls"\nif [ "$1" = "-e" ]; then ${preflight}; fi\n${body}`, {
    mode: 0o755,
  });
  return stub;
}

/**
 * The soak client that records its argv, the configuration `-f` names (and that
 * file's permissions) and two variables, then exits 2.
 */
const RECORDING_CLIENT = [
  'printf "%s\\n" "$@" > "$STUB_DIR/argv"',
  'printf "%s\\n" "$VERIFIABLE_CLIENT_LOG_LEVEL" "$SOAK_BUILD_MANIFEST" > "$STUB_DIR/env"',
  'while [ $# -gt 0 ]; do',
  '  if [ "$1" = "-f" ]; then cp "$2" "$STUB_DIR/config"; ls -ln "$2" | cut -c1-10 > "$STUB_DIR/config-mode"; fi',
  '  shift',
  'done',
  'exit 2',
  '',
].join('\n');

/**
 * run.sh's environment: this process's, with none of the variables run.sh or
 * the soak client read, then the tests' own settings, then `extra` (an
 * undefined value unsets).
 *
 * @param {string} dir the log directory, and the stand-in's
 * @param {string} node SOAK_NODE
 * @param {Record<string, string | undefined>} [extra]
 * @returns {NodeJS.ProcessEnv}
 */
function supervisorEnv(dir, node, extra = {}) {
  /** @type {NodeJS.ProcessEnv} */
  const env = {};
  for (const [key, value] of Object.entries(process.env)) {
    if (/^(SOAK_|OTEL_)/.test(key) || ['HI', 'VERIFIABLE_CLIENT_LOG_LEVEL', 'NODE_OPTIONS'].includes(key)) continue;
    env[key] = value;
  }
  Object.assign(env, {
    TESTID: 't1',
    SOAK_NODE: node,
    SOAK_LOG_DIR: dir,
    STUB_DIR: dir,
    // The supervisor's liveness poll: 1 s on the box, and these cases should
    // not each pay for it.
    SOAK_POLL_INTERVAL: '0.05',
    // A rotation waits for free space; these tests should not depend on how
    // full the disk of the machine running them is.
    SOAK_LOG_MIN_FREE_BYTES: '0',
  });
  for (const [key, value] of Object.entries(extra)) {
    if (value === undefined) delete env[key];
    else env[key] = value;
  }
  return env;
}

/**
 * The content of <dir>/<name>, or '' when there is none.
 *
 * @param {string} dir
 * @param {string} name
 */
function readOr(dir, name) {
  const file = path.join(dir, name);
  return fs.existsSync(file) ? fs.readFileSync(file, 'utf8') : '';
}

/**
 * Runs run.sh to its end over the soak client `body` (the recording one by
 * default), with `config` as the client configuration, written to `configName`
 * in the run's directory once `setup` has had that directory.
 *
 * @param {Record<string, string | undefined>} [extra] the environment, over supervisorEnv's
 * @param {{ config?: string, configName?: string, body?: string, preflight?: string,
 *   setup?: (dir: string) => void }} [options]
 */
function runSupervisor(
  extra = {},
  { config = 'bootstrap.servers=localhost:9092\n', configName = 'client.config', body = RECORDING_CLIENT, preflight, setup } = {},
) {
  const dir = tmpDir();
  const stub = writeStub(dir, body, preflight);
  setup?.(dir);
  fs.writeFileSync(path.join(dir, configName), config);
  const result = spawnSync('bash', [RUN_SH, configName], {
    cwd: dir,
    env: supervisorEnv(dir, stub, extra),
    encoding: 'utf8',
    timeout: 60_000,
  });
  const lines = (/** @type {string} */ name) => readOr(dir, name).split('\n').slice(0, -1);
  return {
    dir,
    stub,
    result,
    argv: lines('argv'),
    config: readOr(dir, 'config'),
    configMode: readOr(dir, 'config-mode').trim(),
    env: lines('env'),
    calls: lines('calls').length,
  };
}

/**
 * The value following `flag` in `argv`.
 *
 * @param {string[]} argv
 * @param {string} flag
 */
function argValue(argv, flag) {
  const at = argv.indexOf(flag);
  return at < 0 ? undefined : argv[at + 1];
}

/**
 * Waits for `condition`, failing after `timeoutMs`.
 *
 * @param {() => boolean} condition
 * @param {string} what what is waited for, for the failure
 * @param {number} [timeoutMs]
 */
async function waitFor(condition, what, timeoutMs = 30_000) {
  const deadline = Date.now() + timeoutMs;
  while (!condition()) {
    if (Date.now() > deadline) throw new Error(`timed out waiting for ${what}`);
    await new Promise((resolve) => setTimeout(resolve, 50));
  }
}

/** A rotated log, compressed or not: not a copy or a compression in progress. */
const ROTATED_PART = /^t1-848-normal\.log\.\d{8}T\d{6}Z(\.bz2)?$/;

/**
 * The rotated logs' names, whether each is compressed yet or not.
 *
 * @param {string} dir
 */
function rotatedParts(dir) {
  const names = fs
    .readdirSync(dir)
    .filter((name) => ROTATED_PART.test(name))
    .map((name) => name.replace(/\.bz2$/, ''));
  return [...new Set(names)].sort();
}

/**
 * Whether nothing is left to compress, and no copy or compression is in progress.
 *
 * @param {string} dir
 */
function compressionFinished(dir) {
  return fs.readdirSync(dir).every((name) => !name.startsWith('t1-848-normal.log.') || name.endsWith('.bz2'));
}

test("run.sh starts the soak client with the Python soak's flags", () => {
  const { dir, result, argv, config, configMode, calls } = runSupervisor();
  assert.equal(result.status, EXIT_FATAL, result.stdout + result.stderr);
  // The pre-flight, then one start: exit 2 is never restarted.
  assert.equal(calls, 2);
  assert.equal(fs.realpathSync(argv[0]), fs.realpathSync(SOAKCLIENT));
  const conffile = String(argValue(argv, '-f'));
  assert.deepEqual(argv.slice(1), [
    ...['-i', 't1', '-t', 'rustsoak-t1-848-normal', '-r', '80', '-f', conffile],
    ...['--variant', '848-normal', '--payload-size', '50', '--partitions', '2', '--replication-factor', '-1'],
    ...['--metrics-file', path.join(dir, 'soak-metrics-848-normal-t1.jsonl')],
  ]);
  // A copy of the configuration beside it, not in TMPDIR (which a box empties
  // during a soak), readable by its owner only, and removed when run.sh exits.
  assert.equal(config, 'bootstrap.servers=localhost:9092\n');
  assert.equal(path.basename(conffile), '.t1-848-normal.config');
  assert.equal(fs.realpathSync(path.dirname(conffile)), fs.realpathSync(dir));
  assert.equal(configMode, '-rw-------');
  assert.equal(fs.existsSync(conffile), false);
  assert.match(readOr(dir, 't1-848-normal.FAILED'), /^reason: {2}child exited 2 \(fatal: /m);
});

test('a copy of the configuration that a killed run.sh left behind is replaced, not reused', () => {
  const leftBehind = (/** @type {string} */ dir) =>
    fs.writeFileSync(path.join(dir, '.t1-848-normal.config'), 'bootstrap.servers=stale:9092\n', { mode: 0o644 });
  const { dir, config, configMode } = runSupervisor({}, { setup: leftBehind });
  assert.equal(config, 'bootstrap.servers=localhost:9092\n');
  assert.equal(configMode, '-rw-------');
  assert.equal(fs.existsSync(path.join(dir, '.t1-848-normal.config')), false);
});

test('run.sh refuses a configuration with the name of its copy, and leaves it as it was', () => {
  const own = 'bootstrap.servers=localhost:9092\n';
  const { dir, result, calls } = runSupervisor({}, { config: own, configName: '.t1-848-normal.config' });
  assert.equal(result.status, EXIT_FATAL, result.stdout + result.stderr);
  assert.match(result.stderr, /has the name run\.sh gives its copy/);
  assert.equal(calls, 0);
  assert.equal(readOr(dir, '.t1-848-normal.config'), own);
});

test('run.sh removes its copy of the configuration when it stops before starting the soak client', () => {
  // SOAK_JEMALLOC=true, and an ldconfig that knows no libjemalloc: run.sh
  // stops after writing the copy, before the pre-flight.
  const bin = tmpDir();
  fs.writeFileSync(path.join(bin, 'ldconfig'), '#!/bin/sh\nexit 0\n', { mode: 0o755 });
  const { dir, result, calls } = runSupervisor({
    SOAK_JEMALLOC: 'true',
    PATH: `${bin}${path.delimiter}${process.env.PATH}`,
  });
  assert.equal(result.status, EXIT_FATAL, result.stdout + result.stderr);
  assert.match(result.stderr, /no libjemalloc/);
  assert.equal(calls, 0);
  assert.equal(fs.existsSync(path.join(dir, '.t1-848-normal.config')), false);
});

test('the flags run.sh passes are flags the soak client takes', () => {
  for (const extra of [{}, { HI: 'true', SOAK_BROKERS: 'b:9092', SOAK_EXTRA_ARGS: '--commit-interval 5 --runtime-seconds 60' }]) {
    const { dir, argv } = runSupervisor(extra);
    const args = /** @type {Record<string, unknown>} */ (parseArgs(argv.slice(1)));
    assert.equal(args.testid, 't1');
    assert.equal(args.topic, extra.HI === undefined ? 'rustsoak-t1-848-normal' : 'rustsoak-t1-848-hi-throughput');
    assert.deepEqual([args.partitions, args.replicationFactor], [2, -1]);
    assert.equal(args.metricsFile, path.join(dir, `soak-metrics-${args.variant}-t1.jsonl`));
    if (extra.HI !== undefined) {
      assert.deepEqual([args.rate, args.payloadSize, args.brokers], [1000, 10240, 'b:9092']);
      assert.deepEqual([args.commitInterval, args.runtimeSeconds], [5, 60]);
    }
  }
});

test('HI=true sets the rate and the payload, and appends the tuning to a copy of the configuration', () => {
  const own = 'bootstrap.servers=localhost:9092\nacks=all\n';
  const { dir, argv, config } = runSupervisor({ HI: 'true' }, { config: own });
  assert.deepEqual(
    ['-r', '--payload-size', '--variant'].map((flag) => argValue(argv, flag)),
    ['1000', '10240', '848-hi-throughput'],
  );
  assert.ok(config.startsWith(own), config);
  // The soak client reads the appended lines as it reads the operator's.
  const parsed = /** @type {Record<string, string>} */ (parseProperties(config));
  for (const line of HI_TUNING) {
    const [key, value] = line.split('=');
    assert.equal(parsed[key], value, config);
  }
  assert.equal(parsed.acks, 'all');
  // The operator's own file is left as it was.
  assert.equal(readOr(dir, 'client.config'), own);
});

test('the tunables are taken from the environment', () => {
  const { argv } = runSupervisor({
    SOAK_RATE: '200',
    SOAK_PAYLOAD_SIZE: '1000',
    SOAK_VARIANT: 'rolled',
    SOAK_TOPIC: 'my-topic',
    SOAK_PARTITIONS: '6',
    SOAK_REPLICATION_FACTOR: '3',
    SOAK_BROKERS: 'b1:9092,b2:9092',
    SOAK_EXTRA_ARGS: '--commit-interval 5 --poll-timeout 1.0',
  });
  const flags = ['-r', '--payload-size', '--variant', '-t', '--partitions', '--replication-factor', '-b'];
  assert.deepEqual(
    flags.map((flag) => argValue(argv, flag)),
    ['200', '1000', 'rolled', 'my-topic', '6', '3', 'b1:9092,b2:9092'],
  );
  // SOAK_EXTRA_ARGS is a flag string, appended last, word by word.
  assert.deepEqual(argv.slice(-4), ['--commit-interval', '5', '--poll-timeout', '1.0']);
});

test('the soak client logs at INFO and reads the manifest beside run.sh, unless told otherwise', () => {
  const defaults = runSupervisor();
  assert.equal(defaults.env[0], 'INFO');
  assert.equal(path.basename(defaults.env[1]), 'build-manifest.json');
  assert.equal(fs.realpathSync(path.dirname(defaults.env[1])), fs.realpathSync(path.dirname(RUN_SH)));
  const set = runSupervisor({ VERIFIABLE_CLIENT_LOG_LEVEL: 'DEBUG', SOAK_BUILD_MANIFEST: '/elsewhere/m.json' });
  assert.deepEqual(set.env, ['DEBUG', '/elsewhere/m.json']);
});

test("run.sh's EXIT_FATAL is the soak client's", () => {
  const match = /^EXIT_FATAL=(\d+)$/m.exec(fs.readFileSync(RUN_SH, 'utf8'));
  assert.ok(match);
  assert.equal(Number(match[1]), EXIT_FATAL);
});

test("a soak client that does not load stops run.sh before it starts, with node's own error", () => {
  const error = "Error: Cannot find module '@confluentinc/kafka-javascript/admin'";
  const { dir, stub, result, calls } = runSupervisor({}, { preflight: `echo "${error}" >&2; exit 1` });
  assert.equal(result.status, EXIT_FATAL, result.stdout + result.stderr);
  // The pre-flight only: the soak client was never started.
  assert.equal(calls, 1);
  assert.ok(result.stdout.includes(`Pre-flight failed: ${stub} cannot load `), result.stdout);
  assert.ok(result.stdout.includes(error), result.stdout);
  // In the log too, which an operator tails.
  assert.ok(readOr(dir, 't1-848-normal.log').includes(error));
  assert.match(readOr(dir, 't1-848-normal.FAILED'), /^reason: {2}the soak client could not be loaded by /m);
});

test('a transient startup failure is restarted, until the crash-loop limit', () => {
  const { dir, result, calls } = runSupervisor(
    { SOAK_RESTART_DELAY: '0', SOAK_MAX_RAPID_FAILURES: '3' },
    { body: `exit ${EXIT_TRANSIENT_STARTUP}\n` },
  );
  assert.equal(result.status, EXIT_TRANSIENT_STARTUP, result.stdout + result.stderr);
  // The pre-flight, then three starts.
  assert.equal(calls, 4);
  assert.ok(result.stdout.includes('Rapid failure 3/3'), result.stdout);
  assert.match(readOr(dir, 't1-848-normal.FAILED'), /^reason: {2}3 consecutive restarts each lasting under 60s \(last exit status 3\)/m);
});

test('the log is rotated under a soak client that keeps running, and nothing is lost', async () => {
  const dir = tmpDir();
  const stub = writeStub(
    dir,
    [
      'i=0',
      `trap 'echo "pid=$$ last=$i"; exit 0' TERM`,
      'while :; do',
      '  echo "pid=$$ seq=$i padding-padding-padding-padding"',
      '  i=$((i + 1))',
      '  sleep 0.01',
      'done',
      '',
    ].join('\n'),
  );
  fs.writeFileSync(path.join(dir, 'client.config'), 'bootstrap.servers=localhost:9092\n');
  const supervisor = spawn('bash', [RUN_SH, 'client.config'], {
    cwd: dir,
    env: supervisorEnv(dir, stub, { SOAK_LOG_LIMIT_BYTES: '4096', SOAK_ROTATE_RETRY_SECONDS: '1' }),
    stdio: ['ignore', 'pipe', 'pipe'],
  });
  let output = '';
  supervisor.stdout.setEncoding('utf8').on('data', (chunk) => {
    output += chunk;
  });
  supervisor.stderr.setEncoding('utf8').on('data', (chunk) => {
    output += chunk;
  });
  const closed = new Promise((resolve) => supervisor.on('close', resolve));
  try {
    await waitFor(() => rotatedParts(dir).length >= 3, 'three rotations');
  } finally {
    supervisor.kill('SIGTERM');
    await closed;
  }
  await waitFor(() => compressionFinished(dir), 'the compression');

  // Never restarted: one start, and every rotation said the client kept running.
  assert.equal(output.split('Soak client started').length - 1, 1, output);
  const parts = rotatedParts(dir);
  assert.equal(output.split('kept running').length - 1, parts.length, output);

  /** @type {number[]} */
  const seqs = [];
  const pids = new Set();
  let stoppedCleanly = false;
  for (const name of [...parts, 't1-848-normal.log']) {
    const file = path.join(dir, name);
    const data = name.endsWith('.log') ? fs.readFileSync(file) : spawnSync('bzip2', ['-dc', `${file}.bz2`]).stdout;
    // The child's `>>` is what makes truncating the log under it safe: with
    // `>`, the live log would fill with NULs.
    assert.equal(data.includes(0), false, `${name} has NULs`);
    for (const line of data.toString('utf8').split('\n')) {
      const match = /^pid=(\d+) (seq|last)=(\d+)/.exec(line);
      if (match === null) continue;
      pids.add(match[1]);
      if (match[2] === 'seq') seqs.push(Number(match[3]));
      else stoppedCleanly = true;
    }
  }
  assert.equal(pids.size, 1, [...pids].join(' '));
  assert.ok(stoppedCleanly, "the client's own shutdown line is missing");
  // In order, with no duplicates, across every part boundary...
  assert.deepEqual(
    seqs,
    [...new Set(seqs)].sort((a, b) => a - b),
  );
  // ...and nothing missing. Copy-then-truncate can lose only a write landing
  // between rotate_log's last read and its truncate, so allow one line per
  // rotation rather than make this test flaky.
  const seen = new Set(seqs);
  const missing = Array.from({ length: seqs[seqs.length - 1] + 1 }, (_, i) => i).filter((i) => !seen.has(i));
  assert.ok(missing.length <= parts.length, missing.join(' '));
}, 60_000);

test('the soak client runs under run.sh at INFO, and logs its build manifest', () => {
  const dir = tmpDir();
  fs.writeFileSync(path.join(dir, 'client.config'), 'bootstrap.servers=localhost:1\nproducer.max.block.ms=200\n');
  const manifest = path.join(dir, 'build-manifest.json');
  fs.writeFileSync(manifest, JSON.stringify({ traceable: true, git_sha: 'abc123' }));
  const result = spawnSync('bash', [RUN_SH, 'client.config'], {
    cwd: dir,
    env: supervisorEnv(dir, process.execPath, {
      // The topic is created on a MockAdminClient; the run is against no broker.
      NODE_OPTIONS: `--require ${JSON.stringify(PRELOAD_MOCK_ADMIN)}`,
      SOAK_BUILD_MANIFEST: manifest,
      SOAK_RATE: '10',
      SOAK_EXTRA_ARGS: '--runtime-seconds 2 --metrics-interval 0.5',
      // A run of 2 s is a rapid failure: with a limit of one, run.sh stops
      // after it rather than restart it.
      SOAK_MAX_RAPID_FAILURES: '1',
    }),
    encoding: 'utf8',
    timeout: 60_000,
  });
  const log = readOr(dir, 't1-848-normal.log');
  assert.equal(result.status, EXIT_OK, result.stdout + result.stderr + log);
  assert.match(result.stdout, /Soak client exited with status 0 after \d+s/);
  assert.match(log, /INFO build manifest: \{"git_sha":"abc123","traceable":true\}/);
  assert.match(log, /INFO Created topic rustsoak-t1-848-normal \(partitions=2, rf=-1\)/);
  assert.match(log, /^SUMMARY .* verdict=PASS$/m);
  // Every window of the run's metrics, in the file run.sh named.
  assert.ok(readOr(dir, 'soak-metrics-848-normal-t1.jsonl').split('\n').length > 2);
}, 60_000);
