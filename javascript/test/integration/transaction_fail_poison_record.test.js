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

// Failure: one result of a batch is larger than its topic accepts
// (max.message.bytes), a poison record. Its send fails with
// RecordTooLargeError, and the transaction can no longer commit:
// sendOffsetsToTransaction() or commitTransaction(), whichever comes after
// the failure, rejects, as in Java, and abortTransaction() throws the batch's
// results away. An application that aborts and retries the batch as it is
// fails the same way each time and makes no progress, its committed offset
// stuck before the batch. Nor can it trust its send callbacks to name the
// poison record: once a send in a transaction fails, every record still
// waiting to go out fails with the same error, by the same rule as in Java's
// client, so the callbacks can blame records that were fine. (In 30 tries of
// this batch, with the offsets sent before the commit, the callbacks blamed
// the five records after the poison one 17 times here and never in Java,
// whose client mostly sent the poison record later, after the offsets.) One
// that redoes the failed batch a record to a transaction finds the poison
// record for sure, sets it aside in a dead-letter topic, as a pointer to it,
// and commits each other result once.

const assert = require('node:assert/strict');

const { TopicPartitionMap } = require('@confluentinc/kafka-javascript/common');
const { RecordTooLargeError } = require('@confluentinc/kafka-javascript/common/errors');
const { OffsetAndMetadata } = require('@confluentinc/kafka-javascript/consumer');
const { ProducerRecord } = require('@confluentinc/kafka-javascript/producer');
const {
  TIMEOUT,
  appConfigs,
  committedOffset,
  freshName,
  newTopic,
  nextBatch,
  produce,
  readTopic,
  stringConsumer,
  tp,
  transactionalProducer,
  useCaseTests,
} = require('./_use_cases');

const it = useCaseTests('poison record in a transaction');

/** @typedef {import('@confluentinc/kafka-javascript/consumer').ConsumerRecord<string, string>} Document */
/** @typedef {{ input: string, output: string, dead: string, group: string }} Names */

/** Ten documents to render, the fifth of which renders too large. */
function documents() {
  return Array.from({ length: 10 }, (_, i) => ({ key: `doc-${i}`, value: i === 4 ? 'render:huge' : 'render:small' }));
}

/** @param {string | null} value */
function render(value) {
  return value === 'render:huge' ? 'x'.repeat(30000) : 'rendered';
}

/**
 * The application's renderer: a consumer of the documents, a transactional
 * producer of their results, and what the send callbacks of its last failed
 * transaction blamed.
 */
class Renderer {
  /** @param {Names} names */
  constructor(names) {
    this.names = names;
    this.consumer = stringConsumer(appConfigs(names.group, { 'isolation.level': 'read_committed' }));
    this.producer = transactionalProducer();
    /** @type {bigint[]} the offsets of the documents whose sends failed with RecordTooLargeError */
    this.blamed = [];
  }

  async start() {
    await this.producer.initTransactions();
    await this.consumer.subscribe([this.names.input]);
  }

  async close() {
    await this.consumer.close();
    await this.producer.close();
  }

  /**
   * Renders `documents` in one transaction, with the offset after the last
   * of them, and commits; on failure, aborts. Whether it committed.
   *
   * @param {Document[]} documents
   */
  async renderInTransaction(documents) {
    /** @type {bigint[]} */
    const blamed = [];
    await this.producer.beginTransaction();
    for (const document of documents) {
      await this.producer.send({
        record: new ProducerRecord({ topic: this.names.output, partition: 0, key: document.key, value: render(document.value) }),
        callback: ({ exception }) => {
          if (exception instanceof RecordTooLargeError) blamed.push(document.offset);
        },
      });
    }
    if (await this.commit(documents)) return true;
    this.blamed = blamed;
    return false;
  }

  /**
   * Sends `document` to the dead-letter topic, as a pointer to it, in a
   * transaction with the offset after it, and commits.
   *
   * @param {Document} document
   */
  async setAside(document) {
    await this.producer.beginTransaction();
    await this.producer.send(
      new ProducerRecord({
        topic: this.names.dead,
        key: document.key,
        value: `too large to render: ${document.topic}-${document.partition}@${document.offset}`,
      }),
    );
    assert.ok(await this.commit([document]), `${document.key} set aside`);
  }

  /**
   * Sends the offset after the last of `documents` to the transaction and
   * commits it; on failure, aborts. Whether it committed.
   *
   * @param {Document[]} documents
   */
  async commit(documents) {
    const last = documents.at(-1);
    assert.ok(last);
    try {
      // Once a send has failed, either call may be the one that rejects.
      await this.producer.sendOffsetsToTransaction({
        offsets: new TopicPartitionMap([[tp(last.topic, last.partition), new OffsetAndMetadata(last.offset + 1n)]]),
        groupMetadata: this.consumer.groupMetadata(),
      });
      await this.producer.commitTransaction();
      return true;
    } catch {
      await this.producer.abortTransaction();
      return false;
    }
  }
}

/** New topics for a run, the output accepting records of up to 20000 bytes. */
async function topics() {
  const input = await newTopic('documents');
  await produce(input, documents());
  return {
    input,
    output: await newTopic('rendered', 1, { configs: { 'max.message.bytes': '20000' } }),
    dead: await newTopic('rendered-dead'),
    group: freshName('renderer'),
  };
}

it(
  'a batch with a result larger than its topic accepts, retried as it is: every attempt fails to commit, and the committed offset stays before the batch',
  async () => {
    const names = await topics();
    const renderer = new Renderer(names);
    /** @type {boolean[]} */
    const outcomes = [];
    try {
      await renderer.start();
      for (let attempt = 1; attempt <= 3; attempt++) {
        const batch = [...(await nextBatch(renderer.consumer))];
        outcomes.push(await renderer.renderInTransaction(batch));
        const [first] = batch;
        assert.ok(first);
        await renderer.consumer.seek({ partition: tp(names.input), offset: first.offset });
      }
    } finally {
      await renderer.close();
    }
    assert.deepEqual(outcomes, [false, false, false]);
    assert.equal(await committedOffset(names.group, tp(names.input)), null, 'no progress');
  },
  TIMEOUT,
);

it(
  'the application that redoes a failed batch a record to a transaction finds the poison record, whichever records the send callbacks blamed, sets it aside in a dead-letter topic and commits each other result once',
  async () => {
    const names = await topics();
    const renderer = new Renderer(names);
    /** @type {string[]} */
    const setAside = [];
    try {
      await renderer.start();
      const batch = [...(await nextBatch(renderer.consumer))];
      assert.equal(await renderer.renderInTransaction(batch), false, 'the batch fails');
      // A record to a transaction: the one that fails alone is the poison record.
      for (const document of batch) {
        if (await renderer.renderInTransaction([document])) continue;
        await renderer.setAside(document);
        setAside.push(String(document.key));
      }
    } finally {
      await renderer.close();
    }
    console.log(`the send callbacks of the failed batch blamed the documents at offsets ${renderer.blamed.join(', ')}`);
    assert.deepEqual(setAside, ['doc-4']);
    const rendered = await readTopic(names.output, 'read_committed', 9);
    assert.deepEqual(
      rendered.map((record) => record.key),
      documents()
        .map((document) => document.key)
        .filter((key) => key !== 'doc-4'),
    );
    const dead = await readTopic(names.dead, 'read_committed', 1);
    assert.deepEqual(
      dead.map((record) => [record.key, record.value]),
      [['doc-4', `too large to render: ${names.input}-0@4`]],
    );
    assert.equal(await committedOffset(names.group, tp(names.input)), 10n);
  },
  TIMEOUT,
);
