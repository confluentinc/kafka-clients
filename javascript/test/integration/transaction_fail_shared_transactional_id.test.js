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

// Failure: an exactly-once application is scaled to two replicas with one
// configuration, so both have the same transactional.id, as when it is
// hard-coded in a deployment's settings. The group gives each replica a
// partition of its own, but the transaction coordinator sees one producer:
// each replica's initTransactions() fences the other, whose transaction is
// aborted and whose next call fails with ProducerFencedError, or
// InvalidProducerEpochError, or, when its commit crosses the other's start,
// InvalidTxnStateError, which Java's client also takes as fatal to the
// producer. A replica that makes a new producer whenever abortTransaction()
// fails after an error, as an application restarting on a fatal error does,
// fences the other in turn, and the two go on fencing each other for as long
// as both run. As each new producer's start aborts the other's open
// transaction, hardly a transaction gets through while both have work: in one
// run each replica restarted its producer 14 times in 5 s and they committed
// 3 records between them, against 205 with one transactional.id each. No
// record is lost or doubled: scaled back to one replica, the application
// finishes the work. With a transactional.id of its own for each replica, as
// from the host name, nothing is fenced.

const assert = require('node:assert/strict');

const { ProducerRecord } = require('@confluentinc/kafka-javascript/producer');
const {
  TIMEOUT,
  appConfigs,
  clientConfigs,
  freshName,
  newTopic,
  readTopic,
  sleep,
  stringConsumer,
  stringProducer,
  transactionalProducer,
  useCaseTests,
  values,
  waitUntil,
} = require('./_use_cases');

const it = useCaseTests('shared transactional.id');

/** The time between one input record for each partition and the next. */
const WRITE_EVERY_MS = 50;
/** The time each batch's work takes. */
const WORK_MS = 50;
/** How long the two replicas are watched at work side by side. */
const SIDE_BY_SIDE_MS = 5000;

/**
 * The name of the error class that `e` is, or that caused it when it is
 * Java's "error state" KafkaError.
 *
 * @param {unknown} e
 */
function errorName(e) {
  const error = e instanceof Error && e.cause instanceof Error ? e.cause : e;
  return error instanceof Error ? error.constructor.name : String(error);
}

/** A replica of the application. */
class Replica {
  /**
   * @param {{ group: string, transactionalId: string, input: string, output: string }} names
   */
  constructor(names) {
    this.names = names;
    this.consumer = stringConsumer(appConfigs(names.group, { 'isolation.level': 'read_committed', 'max.poll.records': 5 }));
    this.producer = transactionalProducer({ 'transactional.id': names.transactionalId });
    this.polled = 0;
    this.committed = 0;
    /** The times its producer was fenced, or failed otherwise for good, and made anew. */
    this.restarts = 0;
    /** @type {Map<string, number>} the errors that made it restart its producer, by class */
    this.fatal = new Map();
    this.stopping = false;
    /** @type {unknown} */
    this.failure = null;
    /** @type {Promise<void>} */
    this.running = Promise.resolve();
    /** @type {Promise<void> | null} */
    this.stopped = null;
  }

  async start() {
    await this.producer.initTransactions();
    await this.consumer.subscribe([this.names.input]);
    this.running = this.loop().catch((e) => {
      this.failure = e;
    });
  }

  async loop() {
    while (!this.stopping) {
      const batch = await this.consumer.poll(200);
      if (batch.isEmpty()) continue;
      this.polled += batch.count();
      try {
        await this.producer.beginTransaction();
        for (const record of batch) {
          await this.producer.send(
            new ProducerRecord({ topic: this.names.output, partition: record.partition, key: null, value: String(record.value) }),
          );
        }
        await sleep(WORK_MS);
        await this.producer.sendOffsetsToTransaction({ offsets: batch.nextOffsets(), groupMetadata: this.consumer.groupMetadata() });
        await this.producer.commitTransaction();
        this.committed += batch.count();
      } catch (e) {
        try {
          await this.producer.abortTransaction();
        } catch {
          // Fatal to the producer, as fencing is: a new one, whose
          // initTransactions() fences the other replica in turn.
          this.restarts++;
          this.fatal.set(errorName(e), (this.fatal.get(errorName(e)) ?? 0) + 1);
          await this.producer.close({ timeout: 0 });
          this.producer = transactionalProducer({ 'transactional.id': this.names.transactionalId });
          await this.producer.initTransactions();
        }
        for (const partition of batch.partitions()) {
          const first = batch.records(partition)[0];
          assert.ok(first);
          await this.consumer.seek({ partition, offset: first.offset });
        }
      }
    }
  }

  /** Stops the replica, once however often it is called. */
  stop() {
    this.stopped ??= (async () => {
      this.stopping = true;
      await this.running;
      await this.consumer.close();
      await this.producer.close();
    })();
    return this.stopped;
  }
}

/**
 * Runs two replicas over two partitions, with one transactional.id between
 * them or one each, while records arrive steadily, one for each partition
 * every 50 ms: watches the two at work side by side for 5 s, stops the input,
 * scales back to the first replica and waits until every record is
 * committed. How often each replica restarted its producer and what each
 * committed side by side, the errors that made them restart, the records
 * written for each partition, the time it all took and the results at
 * read_committed.
 *
 * @param {boolean} shared
 */
async function runReplicas(shared) {
  const input = await newTopic('in', 2);
  const output = await newTopic('out', 2);
  const group = freshName('group');
  const sharedId = freshName('orders-app');
  const replicas = [0, 1].map(
    (i) => new Replica({ group, transactionalId: shared ? sharedId : freshName(`orders-app-${i}`), input, output }),
  );
  const healthy = () => {
    for (const replica of replicas) if (replica.failure) throw replica.failure;
    return true;
  };
  const source = stringProducer(clientConfigs());
  let written = 0;
  let writing = true;
  const writer = (async () => {
    while (writing) {
      for (const partition of [0, 1])
        await source.send(new ProducerRecord({ topic: input, partition, key: null, value: `p${partition}-${written}` }));
      written++;
      await sleep(WRITE_EVERY_MS);
    }
    await source.flush();
  })();
  const started = Date.now();
  /** @type {{ restarts: number, committed: number }[]} */
  let sideBySide = [];
  try {
    for (const replica of replicas) await replica.start();
    await waitUntil(() => healthy() && replicas.every((replica) => replica.polled > 0), 'both replicas at work');
    const before = replicas.map((replica) => ({ restarts: replica.restarts, committed: replica.committed }));
    const until = Date.now() + SIDE_BY_SIDE_MS;
    await waitUntil(() => healthy() && Date.now() >= until, 'side by side');
    sideBySide = replicas.map((replica, i) => ({
      restarts: replica.restarts - before[i].restarts,
      committed: replica.committed - before[i].committed,
    }));
    writing = false;
    await writer;
    await replicas[1].stop();
    await waitUntil(() => healthy() && replicas[0].committed + replicas[1].committed >= 2 * written, 'every record committed');
  } finally {
    writing = false;
    await writer;
    await source.close();
    for (const replica of replicas) await replica.stop();
  }
  const ms = Date.now() - started;
  const results = await readTopic(output, 'read_committed', 2 * written);
  /** @type {Map<string, number>} */
  const fatal = new Map();
  for (const replica of replicas) for (const [name, count] of replica.fatal) fatal.set(name, (fatal.get(name) ?? 0) + count);
  return { sideBySide, fatal, written, ms, results };
}

/**
 * How often each replica of `run` restarted its producer and what it
 * committed side by side, and the errors that made them restart.
 *
 * @param {{ sideBySide: { restarts: number, committed: number }[], fatal: Map<string, number>, written: number, ms: number }} run
 */
function summary(run) {
  const restarts = run.sideBySide.map((counts) => counts.restarts).join(' + ');
  const commits = run.sideBySide.map((counts) => counts.committed).join(' + ');
  const errors = [...run.fatal].map(([name, count]) => `${name} ${count}`).join(', ');
  return (
    `restarted ${restarts} times and committed ${commits} records in ${SIDE_BY_SIDE_MS / 1000} s side by side, ` +
    `${2 * run.written} records done in ${run.ms} ms${errors ? `, restarted for ${errors}` : ''}`
  );
}

/**
 * Records committed side by side by the two replicas of `run`.
 *
 * @param {{ sideBySide: { committed: number }[] }} run
 */
function committedSideBySide(run) {
  return run.sideBySide.reduce((sum, counts) => sum + counts.committed, 0);
}

/**
 * Asserts that `results` hold each of the `written` records for each
 * partition once, in its partition's order.
 *
 * @param {{ written: number, results: import('@confluentinc/kafka-javascript/consumer').ConsumerRecord<string, string>[] }} run
 */
function eachOnce({ written, results }) {
  for (const partition of [0, 1]) {
    assert.deepEqual(
      results.filter((record) => record.partition === partition).map((record) => record.value),
      values(`p${partition}`, written).map((record) => record.value),
      `partition ${partition}`,
    );
  }
}

it(
  'two replicas with one transactional.id, each making a new producer when an error is fatal to it, fence each other again and again and commit next to nothing while both run; scaled back to one, the work finishes with no record lost or doubled; with one transactional.id each, nothing is fenced',
  async () => {
    const shared = await runReplicas(true);
    const own = await runReplicas(false);
    console.log(`one transactional.id: ${summary(shared)}; one each: ${summary(own)}`);
    eachOnce(shared);
    eachOnce(own);
    assert.ok(
      shared.sideBySide.every((counts) => counts.restarts >= 2),
      `each replica fenced again and again: ${summary(shared)}`,
    );
    assert.ok(
      committedSideBySide(shared) < committedSideBySide(own) / 2,
      `next to nothing committed: ${committedSideBySide(shared)} records with one transactional.id, ${committedSideBySide(own)} with one each`,
    );
    assert.deepEqual(
      own.sideBySide.map((counts) => counts.restarts),
      [0, 0],
      summary(own),
    );
    assert.ok(
      own.sideBySide.every((counts) => counts.committed > 0),
      summary(own),
    );
  },
  TIMEOUT,
);
