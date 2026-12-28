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

// Use case: a short-lived script, such as a CLI tool, a cron job or a
// serverless function, writes a few records and ends
// (test/integration/_use_case_script.js). It awaits each record's delivery,
// closes the producer and returns, and Node exits by itself, code 0, within
// moments of close(): the producer leaves nothing behind that holds Node.
// From the start of the process to its exit takes a few seconds at most,
// which a serverless platform's timeout allows. A script that forgets
// close() never exits on its own: a producer keeps Node running until it is
// closed, so that no pending send is cut off (README, "Close every
// producer"), where Java's client threads are daemon threads and let the
// program end. Its records are delivered all the same; a serverless function
// that forgets close() runs until its platform's timeout stops it.

const assert = require('node:assert/strict');

const { TIMEOUT, clientConfigs, newTopic, readPartition, sleep, startProcess, useCaseTests } = require('./_use_cases');

const it = useCaseTests('short-lived script');

const COUNT = 20;

/** @param {string} topic */
async function storedKeys(topic) {
  return (await readPartition(topic)).map(({ key }) => key);
}

const JOBS = Array.from({ length: COUNT }, (_, i) => `job-${i}`);

it(
  'the script writes its records, closes its producer and Node exits by itself, code 0, moments after close() and within seconds of its start; Kafka has every record once, in order',
  async () => {
    const topic = await newTopic('jobs');
    const started = Date.now();
    const script = startProcess('_use_case_script.js', [JSON.stringify(clientConfigs()), topic, String(COUNT), 'close']);
    const code = await Promise.race([script.exited, sleep(30000).then(() => 'still running after 30 s')]);
    const ranMs = Date.now() - started;
    assert.equal(code, 0, `exit: ${code}; stderr: ${script.stderr()}`);
    const closed = script.events.find(({ event }) => event === 'closed');
    assert.ok(closed, `no 'closed' report: ${JSON.stringify(script.events)}`);
    console.log(`the script ran ${ranMs} ms, closed at ${closed.ms} ms of its own clock`);
    assert.ok(ranMs < 10000, `the script ran ${ranMs} ms`);
    // The time from close() to the end of the process is all Node's: the
    // producer holds nothing once closed. (The reports' clock starts with the
    // process, a little after spawn().)
    assert.ok(ranMs - Number(closed.ms) < 2000, `Node exited ${ranMs - Number(closed.ms)} ms after close()`);
    assert.deepEqual(await storedKeys(topic), JOBS);
  },
  TIMEOUT,
);

it(
  'a script that forgets close() does not exit on its own, as the README says, unlike Java, whose client threads let a program end; its records are delivered all the same',
  async () => {
    const topic = await newTopic('jobs');
    const script = startProcess('_use_case_script.js', [JSON.stringify(clientConfigs()), topic, String(COUNT), 'no-close']);
    await script.waitFor(({ event }) => event === 'delivered', 'every delivery');
    const code = await Promise.race([script.exited, sleep(5000).then(() => 'running')]);
    assert.equal(code, 'running', `the script exited with ${code} without close(); stderr: ${script.stderr()}`);
    assert.deepEqual(await storedKeys(topic), JOBS);
    script.child.kill('SIGKILL');
    await script.exited;
  },
  TIMEOUT,
);
