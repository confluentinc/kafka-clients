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

// Failure: an exactly-once filter, picking out of a stream of events the
// few that need an alert, skips the transaction of a batch with no output,
// to save the round trips: with nothing to write, it does not begin one.
// But the batch's offsets would have gone in that transaction, so they are
// never saved: the group's offset moves only with a batch that has an
// alert. A restart begins after the last batch with an alert and reads
// again everything since, here 30 events, in a real stream hours of them;
// and once the filter has read everything, its group's lag stays above zero
// until the next alert, so lag alarms go off for an application that is
// caught up. Readers still see each alert once: the work is redone, not
// its output. The fix is a transaction for every batch, with only the
// offsets when there is no output (transaction_use_filter_offsets_only).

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

const it = useCaseTests('skipped empty batches');

const EVENTS = 100;

/** @param {string} event */
function needsAlert(event) {
  return Number(event.split('-')[1]) % 40 === 7;
}

/** The filter, which commits only batches with an alert. */
class Filter {
  /** @param {{ group: string, transactionalId: string, input: string, output: string }} names */
  constructor(names) {
    this.names = names;
    this.consumer = stringConsumer(appConfigs(names.group, { 'max.poll.records': 10 }));
    this.producer = transactionalProducer({ 'transactional.id': names.transactionalId });
    this.read = 0;
    this.skipped = 0;
    /** @type {bigint | null} */
    this.firstOffset = null;
    this.position = 0n;
  }

  async start() {
    await this.producer.initTransactions();
    await this.consumer.subscribe([this.names.input]);
  }

  async step() {
    const batch = await this.consumer.poll(200);
    if (batch.isEmpty()) return;
    for (const record of batch) this.firstOffset ??= record.offset;
    this.read += batch.count();
    this.position = batch.nextOffsets().get(tp(this.names.input))?.offset ?? this.position;
    const alerts = [...batch].filter((record) => needsAlert(String(record.value)));
    if (alerts.length === 0) {
      // Nothing to write, so no transaction: and no offsets saved.
      this.skipped++;
      return;
    }
    await this.producer.beginTransaction();
    for (const record of alerts) {
      await this.producer.send(new ProducerRecord({ topic: this.names.output, key: record.key, value: `alert for ${record.value}` }));
    }
    await this.producer.sendOffsetsToTransaction({ offsets: batch.nextOffsets(), groupMetadata: this.consumer.groupMetadata() });
    await this.producer.commitTransaction();
  }

  /** @param {bigint} position */
  async runTo(position) {
    const deadline = Date.now() + DEADLINE_MS;
    while (this.position < position) {
      assert.ok(Date.now() < deadline, `${position} events within ${DEADLINE_MS / 1000} s`);
      await this.step();
    }
  }

  async close() {
    await this.consumer.close();
    await this.producer.close();
  }
}

it(
  'a filter that skips the transaction of a batch with no output: a restart reads again everything since the last alert, and the lag stays above zero once all is read',
  async () => {
    const input = await newTopic('events');
    const output = await newTopic('alerts');
    await produce(input, values('event', EVENTS));
    const names = { group: freshName('filter'), transactionalId: freshName('filter'), input, output };

    const first = new Filter(names);
    await first.start();
    await first.runTo(40n);
    const committedAtStop = await committedOffset(names.group, tp(input));
    // The filter stops, as in a deploy or a crash, after 40 events.
    await first.close();

    const second = new Filter(names);
    await second.start();
    try {
      await second.runTo(BigInt(EVENTS));
    } finally {
      await second.close();
    }
    const committed = await committedOffset(names.group, tp(input));
    const end = await endOffset(input, 'read_committed');
    console.log(
      `the first run read ${first.read} events and skipped ${first.skipped} transactions; the group's offset when it stopped ${committedAtStop}, so the restart began at ${second.firstOffset} and read ${second.read} events; after reading everything the group's offset is ${committed} of ${end}: a lag of ${end - (committed ?? 0n)}`,
    );
    assert.equal(committedAtStop, 10n, 'saved only with the batch that had an alert');
    assert.equal(second.firstOffset, committedAtStop, 'the restart goes back to it');
    assert.equal(second.read, EVENTS - Number(committedAtStop), 'and reads on from there to the end');
    assert.equal(first.position - committedAtStop, 30n, 'so 30 events are read twice');
    assert.ok(committed !== null && committed < end, 'the lag stays above zero');

    const expected = values('event', EVENTS)
      .map(({ value }) => String(value))
      .filter(needsAlert)
      .map((event) => `alert for ${event}`);
    assert.deepEqual(
      (await readTopic(output, 'read_committed', expected.length)).map((record) => record.value),
      expected,
      'each alert once, all the same',
    );
  },
  TIMEOUT,
);
