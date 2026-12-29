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

// Use case: an exactly-once application runs for a long time, and now and
// then a lookup for one input fails. It sends each batch's results at once,
// as Node applications do. When a lookup fails, it aborts the transaction,
// goes back to the batch's start and handles the batch again. Here the first
// batch and about a third of the others fail once, at a random input. The
// application waits for every send (Promise.allSettled), throws the first
// failure and only then aborts: each input's result is there once, with
// plain strings, with a new topic for each batch and with a serializer that
// waits. Two ways to get it wrong:
// - Promise.all rejects at the first failure, while other sends still wait
//   for the topic's metadata or for the serializer. abortTransaction() does
//   not wait for them, so the next transaction commits their records, and
//   those results are there twice. Java's send() has handed over its record
//   when it returns, so this is a known issue of this client, which
//   knownIssue() expects to fail until the fix. With plain strings only the
//   first batch to a topic is hit: a test that fails a later batch, or sends
//   one record at a time, does not see it.
// - Promise.allSettled alone never rejects: the batch is committed without
//   the input that failed. Its result is lost, and the application sees no
//   error.

const assert = require('node:assert/strict');

const { StringSerializer } = require('@confluentinc/kafka-javascript/common/serialization');
const { KafkaProducer, ProducerRecord } = require('@confluentinc/kafka-javascript/producer');
const {
  DEADLINE_MS,
  TIMEOUT,
  appConfigs,
  clientConfigs,
  freshName,
  knownIssue,
  newTopic,
  nextBatch,
  produce,
  readTopic,
  sleep,
  stringConsumer,
  tp,
  useCaseTests,
} = require('./_use_cases');

/** @typedef {{ name: string, batches: number, newTopics?: boolean, slowSerializer?: boolean }} Kind */
/** @typedef {(sends: Promise<unknown>[]) => Promise<void>} Wait */

const it = useCaseTests('random failures');

const PER_BATCH = 20;

/** @type {Kind[]} */
const KINDS = [
  { name: 'plain strings', batches: 60 },
  { name: 'a new topic for each batch', batches: 20, newTopics: true },
  { name: 'a serializer that waits', batches: 60, slowSerializer: true },
];

/**
 * Pseudo-random numbers from 0 to 1, the same ones on every run.
 *
 * @param {number} seed
 */
function random(seed) {
  let x = seed;
  return () => (x = (x * 48_271) % 2_147_483_647) / 2_147_483_647;
}

/** Waits for up to 20 ms for each value, as one that looks up a schema does. */
class SlowSerializer {
  #random = random(7);

  /** @param {{ data: string | null }} options */
  async serialize({ data }) {
    await sleep(this.#random() * 20);
    return data === null ? null : Buffer.from(data);
  }
}

/**
 * The inputs whose lookup fails once: one in the first batch, and one in
 * about a third of the others.
 *
 * @param {number} batches
 */
function failingInputs(batches) {
  const next = random(20_261_229);
  /** @type {Set<number>} */
  const failing = new Set();
  for (let batch = 0; batch < batches; batch++) {
    if (batch === 0 || next() < 0.35) failing.add(batch * PER_BATCH + Math.floor(next() * PER_BATCH));
  }
  return failing;
}

/**
 * Runs the application over every input of `kind`, with `wait` for the sends
 * of a batch. Returns how many batches it aborted, the inputs whose results a
 * read_committed reader finds more than once, and those it does not find.
 *
 * @param {Kind} kind
 * @param {Wait} wait
 * @param {{ skipsFailures?: boolean }} [options] `skipsFailures`: `wait` lets a batch through without its failed input
 */
async function run({ batches, newTopics = false, slowSerializer = false }, wait, { skipsFailures = false } = {}) {
  const inputs = batches * PER_BATCH;
  const input = await newTopic('inputs');
  await produce(
    input,
    Array.from({ length: inputs }, (_, n) => ({ value: String(n) })),
  );
  const outputs = await Promise.all(Array.from({ length: newTopics ? batches : 1 }, (_, i) => newTopic(`results-${i}`)));
  /** @param {number} n */
  const outputOf = (n) => outputs[newTopics ? Math.floor(n / PER_BATCH) : 0];
  const failing = failingInputs(batches);
  const toFail = new Set(failing);

  const consumer = stringConsumer(appConfigs(freshName('group'), { 'max.poll.records': PER_BATCH }));
  const producer = new KafkaProducer({
    configs: { ...clientConfigs(), 'transactional.id': freshName('txn') },
    keySerializer: new StringSerializer(),
    valueSerializer: slowSerializer ? new SlowSerializer() : new StringSerializer(),
  });
  /** @param {string | null} value */
  const handle = async (value) => {
    if (toFail.delete(Number(value))) throw new Error('the lookup failed');
    await producer.send(new ProducerRecord({ topic: outputOf(Number(value)), value }));
  };
  let aborts = 0;
  const deadline = Date.now() + DEADLINE_MS;
  try {
    await producer.initTransactions();
    await consumer.subscribe([input]);
    for (let done = 0; done < inputs;) {
      assert.ok(Date.now() < deadline, `every input within ${DEADLINE_MS / 1000} s`);
      const batch = await nextBatch(consumer);
      const records = [...batch];
      await producer.beginTransaction();
      try {
        await wait(records.map((record) => handle(record.value)));
        await producer.sendOffsetsToTransaction({ offsets: batch.nextOffsets(), groupMetadata: consumer.groupMetadata() });
        await producer.commitTransaction();
        done += records.length;
      } catch (e) {
        if (!(e instanceof Error) || e.message !== 'the lookup failed') throw e;
        await producer.abortTransaction();
        aborts++;
        await consumer.seek({ partition: tp(input), offset: records[0].offset });
      }
    }
  } finally {
    await consumer.close();
    await producer.close();
  }

  /** @type {Map<number, number>} */
  const found = new Map();
  await Promise.all(
    outputs.map(async (output, i) => {
      const own = Array.from({ length: inputs }, (_, n) => n).filter((n) => outputOf(n) === output);
      const expected = own.length - (skipsFailures ? own.filter((n) => failing.has(n)).length : 0);
      assert.ok(expected > 0, `results in topic ${i}`);
      for (const { value } of await readTopic(output, 'read_committed', expected))
        found.set(Number(value), (found.get(Number(value)) ?? 0) + 1);
    }),
  );
  return {
    aborts,
    failing: [...failing],
    twice: [...found].filter(([, times]) => times > 1).map(([n]) => n),
    lost: Array.from({ length: inputs }, (_, n) => n).filter((n) => !found.has(n)),
  };
}

it(
  'batches that fail at random inputs, sent at once and all waited for before the abort: each result is there once',
  async () => {
    /** @type {Wait} */
    const wait = async (sends) => {
      const failed = (await Promise.allSettled(sends)).find((outcome) => outcome.status === 'rejected');
      if (failed) throw failed.reason;
    };
    const results = await Promise.all(KINDS.map((kind) => run(kind, wait)));
    for (const [i, { aborts, failing, twice, lost }] of results.entries()) {
      const { name, batches } = KINDS[i];
      console.log(`${name}: ${aborts} of ${batches} batches aborted and handled again; ${twice.length} results twice, ${lost.length} lost`);
      assert.equal(aborts, failing.length, `${name}: an abort for each failure`);
      assert.deepEqual({ twice, lost }, { twice: [], lost: [] }, name);
    }
  },
  TIMEOUT,
);

it(
  'the same with Promise.all: sends still waiting at the abort are committed with the next transaction, so their results are there twice (known issue)',
  async () => {
    const results = await Promise.all(KINDS.map((kind) => run(kind, async (sends) => void (await Promise.all(sends)))));
    for (const [i, { lost }] of results.entries()) assert.deepEqual(lost, [], `${KINDS[i].name}: nothing lost`);
    const counts = results.map(({ twice }, i) => `${KINDS[i].name}: ${twice.length} of ${KINDS[i].batches * PER_BATCH}`);
    const twice = results.flatMap((result) => result.twice).length;
    await knownIssue('abortTransaction() does not wait for sends in progress', () =>
      assert.equal(twice, 0, `results that are there twice: ${counts.join(', ')}`),
    );
  },
  TIMEOUT,
);

it(
  'the same with Promise.allSettled and no look at its outcomes: each failed input is committed as done, and its result is lost',
  async () => {
    const [kind] = KINDS;
    const { aborts, failing, twice, lost } = await run(kind, async (sends) => void (await Promise.allSettled(sends)), {
      skipsFailures: true,
    });
    console.log(`${lost.length} of ${kind.batches * PER_BATCH} results lost, ${aborts} aborts`);
    assert.equal(aborts, 0, 'the application sees no failure');
    assert.deepEqual(twice, []);
    assert.deepEqual(lost, failing, 'the inputs whose lookup failed');
  },
  TIMEOUT,
);
