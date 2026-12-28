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

// Use case: a service handles commands from a topic, as a step of a saga or a
// request-reply API over Kafka does. Each command names the topic to reply
// to and a correlation id in its headers. An accepted command produces an
// event for the rest of the system and an "accepted" reply; a refused one
// only a "refused" reply with the reason. The event, the reply and the
// command's offset go in one transaction: when the service crashes having
// sent a command's event but not its reply, the next instance, with the same
// transactional.id, handles the command again, and the requester at
// read_committed gets exactly one reply per command, the system exactly one
// event per accepted command.

const assert = require('node:assert/strict');

const { ProducerRecord } = require('@confluentinc/kafka-javascript/producer');
const {
  TIMEOUT,
  appConfigs,
  freshName,
  newTopic,
  nextBatch,
  produce,
  readTopic,
  stringConsumer,
  transactionalProducer,
  useCaseTests,
} = require('./_use_cases');

const it = useCaseTests('command handler');

/** @typedef {import('@confluentinc/kafka-javascript/consumer').ConsumerRecord<string, string>} Command */

const COMMANDS = 12;

/**
 * The value of `record`'s header `key` as a string, or null.
 *
 * @param {Command} record
 * @param {string} key
 */
function header(record, key) {
  return record.headers.lastHeader(key)?.value()?.toString() ?? null;
}

/** An instance of the service. */
class Handler {
  /**
   * @param {{ group: string, transactionalId: string, commands: string, events: string }} names
   */
  constructor(names) {
    this.names = names;
    this.consumer = stringConsumer(appConfigs(names.group, { 'isolation.level': 'read_committed', 'max.poll.records': 4 }));
    this.producer = transactionalProducer({ 'transactional.id': names.transactionalId });
    this.handled = 0;
  }

  async start() {
    await this.producer.initTransactions();
    await this.consumer.subscribe([this.names.commands]);
  }

  /**
   * Handles the next batch of commands; with `crashAfterEvent`, the instance
   * dies once the batch's first event reached the brokers, before its reply.
   *
   * @param {{ crashAfterEvent?: boolean }} [options]
   */
  async handleBatch({ crashAfterEvent = false } = {}) {
    const batch = await nextBatch(this.consumer);
    await this.producer.beginTransaction();
    for (const command of batch) {
      const { item, quantity } = JSON.parse(String(command.value));
      const replyTo = header(command, 'reply-to');
      const correlation = Buffer.from(String(header(command, 'correlation-id')));
      assert.ok(replyTo);
      if (quantity > 5) {
        await this.producer.send(
          new ProducerRecord({
            topic: replyTo,
            partition: null,
            key: command.key,
            value: `refused: at most 5 of ${item}`,
            headers: [['correlation-id', correlation]],
          }),
        );
        continue;
      }
      await this.producer.send(
        new ProducerRecord({ topic: this.names.events, key: item, value: `reserved ${quantity} for ${command.key}` }),
      );
      if (crashAfterEvent) {
        await this.producer.flush();
        await this.consumer.close();
        await this.producer.close({ timeout: 0 });
        return;
      }
      await this.producer.send(
        new ProducerRecord({
          topic: replyTo,
          partition: null,
          key: command.key,
          value: 'accepted',
          headers: [['correlation-id', correlation]],
        }),
      );
    }
    await this.producer.sendOffsetsToTransaction({ offsets: batch.nextOffsets(), groupMetadata: this.consumer.groupMetadata() });
    await this.producer.commitTransaction();
    this.handled += batch.count();
  }

  async close() {
    await this.consumer.close();
    await this.producer.close();
  }
}

it(
  'a crash after the event for a command, before its reply: the next instance handles the command again, and the requester gets one reply per command, matched by correlation id, the system one event per accepted command',
  async () => {
    const commands = await newTopic('commands');
    const events = await newTopic('events');
    const replies = await newTopic('replies');
    await produce(
      commands,
      Array.from({ length: COMMANDS }, (_, i) => ({
        key: `customer-${i % 4}`,
        value: JSON.stringify({ item: `item-${i}`, quantity: i % 3 === 2 ? 9 : 1 + (i % 3) }),
        headers: [
          ['reply-to', Buffer.from(replies)],
          ['correlation-id', Buffer.from(`cmd-${i}`)],
        ],
      })),
    );
    const names = { group: freshName('group'), transactionalId: freshName('handler-0'), commands, events };

    const crashed = new Handler(names);
    await crashed.start();
    await crashed.handleBatch();
    await crashed.handleBatch({ crashAfterEvent: true });
    const restarted = new Handler(names);
    try {
      await restarted.start();
      while (crashed.handled + restarted.handled < COMMANDS) await restarted.handleBatch();
    } finally {
      await restarted.close();
    }

    const got = await readTopic(replies, 'read_committed', COMMANDS);
    const byCorrelation = new Map(got.map((reply) => [header(reply, 'correlation-id'), reply.value]));
    assert.equal(got.length, COMMANDS, 'one reply per command');
    for (let i = 0; i < COMMANDS; i++) {
      assert.equal(byCorrelation.get(`cmd-${i}`), i % 3 === 2 ? `refused: at most 5 of item-${i}` : 'accepted', `cmd-${i}`);
    }
    const accepted = Array.from({ length: COMMANDS }, (_, i) => i).filter((i) => i % 3 !== 2);
    assert.deepEqual(
      (await readTopic(events, 'read_committed', accepted.length)).map((event) => event.key).sort(),
      accepted.map((i) => `item-${i}`).sort(),
      'one event per accepted command',
    );
    const crashedEvents = (await readTopic(events, 'read_uncommitted', accepted.length + 1)).length;
    assert.equal(crashedEvents, accepted.length + 1, "the crashed attempt's event is in the log, aborted");
  },
  TIMEOUT,
);
