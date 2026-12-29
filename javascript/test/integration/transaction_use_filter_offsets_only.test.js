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

// Use case: an exactly-once filter, picking out of a stream of events the
// few that need an alert, writes nothing for most batches. It still runs
// each batch's transaction, which then holds only the batch's offsets, sent
// with sendOffsetsToTransaction() and no record: the progress is saved
// whether the batch had output or not. It crashes in a batch with no
// output and restarts right after its last batch, not after its last
// output, and once it has read everything its group's lag is zero: the
// group's committed offset is the input's end. Readers at read_committed see
// each alert once. transaction_fail_skip_empty_batches leaves such
// transactions out.

const assert = require('node:assert/strict');

const { ProducerRecord } = require('@confluentinc/kafka-javascript/producer');
const {
  DEADLINE_MS,
  TIMEOUT,
  appConfigs,
  committedOffset,
  endOffset,
  freshName,
  newTopic,
  produce,
  readTopic,
  stringConsumer,
  tp,
  transactionalProducer,
  useCaseTests,
  values,
} = require('./_use_cases');

const it = useCaseTests('filter with offsets-only transactions');

const EVENTS = 100;

/** @param {string} event */
function needsAlert(event) {
  return Number(event.split('-')[1]) % 40 === 7;
}

/** The filter. */
class Filter {
  /** @param {{ group: string, transactionalId: string, input: string, output: string }} names */
  constructor(names) {
    this.names = names;
    this.consumer = stringConsumer(appConfigs(names.group, { 'max.poll.records': 10 }));
    this.producer = transactionalProducer({ 'transactional.id': names.transactionalId });
    this.transactions = 0;
    this.offsetsOnly = 0;
    this.crashed = false;
    /** @type {bigint | null} */
    this.firstOffset = null;
    this.position = 0n;
  }

  async start() {
    await this.producer.initTransactions();
    await this.consumer.subscribe([this.names.input]);
  }

  /**
   * @param {{ crashWithoutOutput?: boolean }} [options] die in a batch with
   *   no output, before its commit
   */
  async step({ crashWithoutOutput = false } = {}) {
    const batch = await this.consumer.poll(200);
    if (batch.isEmpty()) return;
    for (const record of batch) this.firstOffset ??= record.offset;
    await this.producer.beginTransaction();
    let alerts = 0;
    for (const record of batch) {
      if (!needsAlert(String(record.value))) continue;
      await this.producer.send(new ProducerRecord({ topic: this.names.output, key: record.key, value: `alert for ${record.value}` }));
      alerts++;
    }
    if (crashWithoutOutput && alerts === 0) {
      await this.producer.close({ timeout: 0 });
      await this.consumer.close();
      this.crashed = true;
      return;
    }
    await this.producer.sendOffsetsToTransaction({ offsets: batch.nextOffsets(), groupMetadata: this.consumer.groupMetadata() });
    await this.producer.commitTransaction();
    this.transactions++;
    if (alerts === 0) this.offsetsOnly++;
    this.position = batch.nextOffsets().get(tp(this.names.input))?.offset ?? this.position;
  }

  async close() {
    await this.consumer.close();
    await this.producer.close();
  }
}

it(
  'a filter that writes nothing for most batches, each batch in a transaction of its own, with only its offsets when it has no output; a crash in such a batch: the restart begins after the last batch, and the lag ends at zero',
  async () => {
    const input = await newTopic('events');
    const output = await newTopic('alerts');
    await produce(input, values('event', EVENTS));
    const names = { group: freshName('filter'), transactionalId: freshName('filter'), input, output };

    const first = new Filter(names);
    await first.start();
    const deadline = Date.now() + DEADLINE_MS;
    while (first.position < 20n) {
      assert.ok(Date.now() < deadline, `20 events filtered within ${DEADLINE_MS / 1000} s`);
      await first.step();
    }
    while (!first.crashed) {
      assert.ok(Date.now() < deadline, `a batch with no output to crash in within ${DEADLINE_MS / 1000} s`);
      await first.step({ crashWithoutOutput: true });
    }
    const committedAtCrash = await committedOffset(names.group, tp(input));
    const second = new Filter(names);
    await second.start();
    try {
      while (second.position < BigInt(EVENTS)) {
        assert.ok(Date.now() < deadline, `every event filtered within ${DEADLINE_MS / 1000} s`);
        await second.step();
      }
    } finally {
      await second.close();
    }

    const expected = values('event', EVENTS)
      .map(({ value }) => String(value))
      .filter(needsAlert)
      .map((event) => `alert for ${event}`);
    const alerts = await readTopic(output, 'read_committed', expected.length);
    const lastOutputBefore = expected.filter((alert) => Number(alert.split('-')[1]) < Number(committedAtCrash)).at(-1);
    console.log(
      `${first.transactions + second.transactions} transactions, ${first.offsetsOnly + second.offsetsOnly} with only offsets; committed at the crash ${committedAtCrash}, the last alert before it "${lastOutputBefore}"; the restart began at ${second.firstOffset}`,
    );
    assert.deepEqual(
      alerts.map((record) => record.value),
      expected,
      'each alert once, in order',
    );
    assert.equal(second.firstOffset, committedAtCrash, 'the restart begins after the last committed batch');
    assert.ok(Number(committedAtCrash) > Number(lastOutputBefore?.split('-')[1]) + 1, 'past the last output');
    assert.equal(await committedOffset(names.group, tp(input)), await endOffset(input, 'read_committed'), 'no lag');
  },
  TIMEOUT,
);
