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

// An A/B of the producer's send path, reported and not acted on, run by hand
// against a broker (the producer notes' A/B, javascript/CLAUDE.md rule 5):
//
//   make -C javascript build
//   node javascript/tools/producer-measurements/measure.js <bootstrap> \
//     [--workload none|undefined|async] [--node-flag <flag>]... \
//     [--runs 11] [--records 3000000] <name>=<dist> <name>=<dist> [...]
//
// Each <dist> is a compiled `dist/` folder: the arms differ only there and
// load the same addon and core. Each run is a fresh Node process (on Node 22,
// AsyncLocalStorage stays on once a process has used it, so arms never share
// one), given the --node-flag flags, and the arms are interleaved: A, B, A, B,
// and so on. A run creates a fresh one-partition topic, then, timed, awaits
// `send()` for each of `records` records of a 100-byte value and no key,
// `linger.ms` 5, then `flush()`. The workload says what each send carries:
//
// - none: no callback;
// - undefined: a callback returning undefined, on every record;
// - async: an `async () => {}` callback, on every record.
//
// It prints one JSON object: the machine, the settings, each run, and per arm
// the median and mean of the records per second (from the first send to the
// end of flush()), the GC time (a PerformanceObserver on 'gc') and the final
// RSS, with each later arm's regression against the first, (first - arm) /
// first, by median and by mean.

const assert = require('node:assert/strict');
const { spawnSync } = require('node:child_process');
const os = require('node:os');
const path = require('node:path');

const VALUE_BYTES = 100;

/** The median of `xs`. */
function median(xs) {
  const s = [...xs].sort((a, b) => a - b);
  const mid = Math.floor(s.length / 2);
  return s.length % 2 === 1 ? s[mid] : (s[mid - 1] + s[mid]) / 2;
}

/** The mean of `xs`. */
function mean(xs) {
  return xs.reduce((a, b) => a + b, 0) / xs.length;
}

/** One timed run, in this process: prints its JSON result on stdout. */
async function child(bootstrap, dist, workload, records) {
  const { PerformanceObserver } = require('node:perf_hooks');
  const { KafkaProducer, ProducerRecord } = require(path.join(dist, 'producer'));
  const { createTopic } = require(path.join(__dirname, '..', '..', 'test', 'integration', '_fetch_records'));
  const topic = `js-measure-producer-${process.pid}-${Date.now()}`;
  await createTopic(bootstrap, topic);
  const producer = new KafkaProducer({ 'bootstrap.servers': bootstrap, 'linger.ms': 5 });
  const value = Buffer.alloc(VALUE_BYTES, 7);
  const callback = workload === 'undefined' ? () => {} : workload === 'async' ? async () => {} : null;
  let gcMs = 0;
  const observer = new PerformanceObserver((list) => {
    for (const entry of list.getEntries()) gcMs += entry.duration;
  });
  observer.observe({ entryTypes: ['gc'] });
  const start = process.hrtime.bigint();
  if (callback === null) {
    for (let i = 0; i < records; i++) await producer.send(new ProducerRecord({ topic, value }));
  } else {
    for (let i = 0; i < records; i++) await producer.send({ record: new ProducerRecord({ topic, value }), callback });
  }
  await producer.flush();
  const seconds = Number(process.hrtime.bigint() - start) / 1e9;
  // The observer's entries come in a later turn.
  await new Promise((resolve) => setImmediate(resolve));
  observer.disconnect();
  const rssMiB = process.memoryUsage().rss / 1024 / 1024;
  await producer.close();
  console.log(JSON.stringify({ recordsPerSecond: records / seconds, seconds, gcMs, rssMiB }));
}

/** Runs the arms interleaved, each run in a fresh process, and prints the report. */
function parent(argv) {
  const usage =
    'usage: node measure.js <bootstrap> [--workload none|undefined|async] [--node-flag <flag>]... [--runs 11] [--records 3000000] <name>=<dist> <name>=<dist> [...]';
  const [bootstrap, ...rest] = argv;
  assert.ok(bootstrap, usage);
  let workload = 'none';
  let runs = 11;
  let records = 3_000_000;
  const nodeFlags = [];
  const arms = [];
  for (let i = 0; i < rest.length; i++) {
    const a = rest[i];
    if (a === '--workload') workload = rest[++i];
    else if (a === '--node-flag') nodeFlags.push(rest[++i]);
    else if (a === '--runs') runs = Number(rest[++i]);
    else if (a === '--records') records = Number(rest[++i]);
    else {
      const eq = a.indexOf('=');
      assert.ok(eq > 0, usage);
      arms.push({ name: a.slice(0, eq), dist: path.resolve(a.slice(eq + 1)) });
    }
  }
  assert.ok(['none', 'undefined', 'async'].includes(workload), usage);
  assert.ok(arms.length >= 2 && Number.isInteger(runs) && runs > 0 && Number.isInteger(records) && records > 0, usage);
  const results = Object.fromEntries(arms.map((arm) => [arm.name, []]));
  for (let run = 0; run < runs; run++) {
    for (const arm of arms) {
      const r = spawnSync(
        process.execPath,
        [...nodeFlags, '--no-warnings', __filename, '--child', bootstrap, arm.dist, workload, String(records)],
        { encoding: 'utf8', maxBuffer: 16 * 1024 * 1024 },
      );
      assert.equal(r.status, 0, `run ${run} of ${arm.name} failed: ${r.stderr}`);
      const result = JSON.parse(r.stdout.trim().split('\n').pop());
      results[arm.name].push(result);
      console.error(`run ${run + 1}/${runs} ${arm.name}: ${Math.round(result.recordsPerSecond)} records/s`);
    }
  }
  const summary = {};
  const first = arms[0].name;
  for (const arm of arms) {
    const rps = results[arm.name].map((r) => r.recordsPerSecond);
    summary[arm.name] = {
      medianRecordsPerSecond: median(rps),
      meanRecordsPerSecond: mean(rps),
      medianGcMs: median(results[arm.name].map((r) => r.gcMs)),
      meanGcMs: mean(results[arm.name].map((r) => r.gcMs)),
      medianRssMiB: median(results[arm.name].map((r) => r.rssMiB)),
    };
  }
  for (const arm of arms.slice(1)) {
    const base = summary[first];
    summary[arm.name].regressionByMedian =
      (base.medianRecordsPerSecond - summary[arm.name].medianRecordsPerSecond) / base.medianRecordsPerSecond;
    summary[arm.name].regressionByMean = (base.meanRecordsPerSecond - summary[arm.name].meanRecordsPerSecond) / base.meanRecordsPerSecond;
  }
  const report = {
    machine: {
      cpu: os.cpus()[0].model,
      cpus: os.cpus().length,
      memoryGiB: Math.round(os.totalmem() / 1024 ** 3),
      platform: `${os.platform()} ${os.release()} ${os.arch()}`,
      node: process.version,
    },
    settings: { workload, records, valueBytes: VALUE_BYTES, lingerMs: 5, runs, nodeFlags, arms },
    summary,
    runs: results,
  };
  console.log(JSON.stringify(report, null, 2));
}

if (process.argv[2] === '--child') {
  const [bootstrap, dist, workload, records] = process.argv.slice(3);
  child(bootstrap, dist, workload, Number(records)).catch((e) => {
    console.error(e);
    process.exitCode = 1;
  });
} else {
  parent(process.argv.slice(2));
}
