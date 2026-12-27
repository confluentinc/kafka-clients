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

// Use case: a stateful application, such as running totals per account. Each
// partition's state lives in the memory of the instance that owns the
// partition. When the group takes a partition away, onPartitionsRevoked saves
// its state to a store and commits its offset, both at the same point; the
// instance that gets it loads that state in onPartitionsAssigned and starts at
// that commit. The totals stay right while instances join and leave: no record
// is counted twice or missed. An instance that dies saves nothing, and the
// one that takes over goes back to the last state saved and the commit saved
// with it, so the records since are counted again from that state: still once.
// The store is an in-memory stand-in for a database.

const assert = require('node:assert/strict');

const { TopicPartitionMap } = require('@confluentinc/kafka-javascript/common');
const { OffsetAndMetadata } = require('@confluentinc/kafka-javascript/consumer');
const { TIMEOUT, appConfigs, committedOffset, freshName, newTopic, produce, stringConsumer, tp, useCaseTests } = require('./_use_cases');

/** @typedef {import('@confluentinc/kafka-javascript/consumer').ConsumerRecord<string, string>} StringRecord */
/** @typedef {import('@confluentinc/kafka-javascript/common').TopicPartition} TopicPartition */
/** A partition's state: each account's total, and the offset of its next record. */
/** @typedef {{ totals: Map<string, number>, next: bigint }} PartitionState */

const it = useCaseTests('state per partition');

const ACCOUNTS = 8;
const PARTITIONS = 4;

/**
 * `count` deposits from number `from` on: account `i % 8` gets `i + 1`, and
 * each account always goes to the same partition, as a key does.
 *
 * @param {number} from
 * @param {number} count
 */
function deposits(from, count) {
  return Array.from({ length: count }, (_, n) => {
    const i = from + n;
    const account = i % ACCOUNTS;
    return { key: `account-${account}`, value: String(i + 1), partition: account % PARTITIONS };
  });
}

/**
 * An instance of the application.
 *
 * @param {string} name
 * @param {string} group
 * @param {string} topic
 * @param {Map<number, PartitionState>} store the saved state of each partition
 */
async function startInstance(name, group, topic, store) {
  const consumer = stringConsumer(appConfigs(group, { 'max.poll.records': 10, 'client.id': name }));
  /** @type {Map<number, PartitionState>} */
  const owned = new Map();
  /** @type {{ assigned: number[], revoked: number[] }} */
  const moves = { assigned: [], revoked: [] };
  // A process that dies runs no listener: nothing is saved.
  let crashed = false;

  /**
   * Saves the state of `partitions` and commits their offsets, together.
   *
   * @param {Iterable<TopicPartition>} partitions
   */
  const save = async (partitions) => {
    const offsets = new TopicPartitionMap();
    for (const partition of partitions) {
      const state = owned.get(partition.partition);
      if (state === undefined) continue;
      store.set(partition.partition, { totals: new Map(state.totals), next: state.next });
      offsets.set(partition, new OffsetAndMetadata(state.next));
    }
    if (offsets.size > 0) await consumer.commitSync(offsets);
  };

  await consumer.subscribe({
    topics: [topic],
    callback: {
      onPartitionsAssigned: ({ partitions }) => {
        for (const partition of partitions) {
          const saved = store.get(partition.partition);
          owned.set(partition.partition, { totals: new Map(saved?.totals ?? []), next: saved?.next ?? 0n });
          moves.assigned.push(partition.partition);
        }
      },
      onPartitionsRevoked: async ({ partitions }) => {
        if (!crashed) await save(partitions);
        for (const partition of partitions) {
          owned.delete(partition.partition);
          moves.revoked.push(partition.partition);
        }
      },
    },
  });

  /** @param {StringRecord} record */
  const apply = (record) => {
    const state = owned.get(record.partition);
    assert.ok(state !== undefined, `${name} got a record of partition ${record.partition}, which it does not own`);
    assert.equal(record.offset, state.next, `${name}, partition ${record.partition}: offset ${record.offset} after ${state.next - 1n}`);
    const account = String(record.key);
    state.totals.set(account, (state.totals.get(account) ?? 0) + Number(record.value));
    state.next = record.offset + 1n;
  };
  return {
    name,
    consumer,
    owned,
    moves,
    apply,
    /** Saves every owned partition's state, a checkpoint. */
    checkpoint: () => save([...owned.keys()].map((partition) => tp(topic, partition))),
    /** From now on the instance behaves as a process that died: it saves nothing. */
    crash: () => {
      crashed = true;
    },
  };
}

/** @typedef {Awaited<ReturnType<typeof startInstance>>} Instance */

/**
 * Polls each of `instances` in turn until `done()` holds.
 *
 * @param {Instance[]} instances
 * @param {() => boolean} done
 * @param {string} what
 */
async function pollAll(instances, done, what) {
  const deadline = Date.now() + 60_000;
  while (!done()) {
    assert.ok(Date.now() < deadline, `${what}: not within 60 s`);
    for (const instance of instances) for (const record of await instance.consumer.poll(100)) instance.apply(record);
  }
}

/**
 * The records the instances have applied: the sum of their next offsets.
 *
 * @param {Instance[]} instances
 * @param {Map<number, PartitionState>} store
 */
function applied(instances, store) {
  let sum = 0n;
  for (let partition = 0; partition < PARTITIONS; partition++) {
    const owner = instances.find((instance) => instance.owned.has(partition));
    sum += owner?.owned.get(partition)?.next ?? store.get(partition)?.next ?? 0n;
  }
  return Number(sum);
}

it(
  'state saved on revoke and loaded on assign: the totals stay right while a second instance joins and the first one leaves',
  async () => {
    const topic = await newTopic('deposits', PARTITIONS);
    const group = freshName('group');
    /** @type {Map<number, PartitionState>} */
    const store = new Map();

    await produce(topic, deposits(0, 40));
    const a = await startInstance('a', group, topic, store);
    await pollAll([a], () => applied([a], store) >= 40, 'the first deposits');

    // A second instance joins: a gives up partitions, with their state.
    const b = await startInstance('b', group, topic, store);
    await pollAll([a, b], () => b.owned.size > 0 && a.owned.size + b.owned.size === PARTITIONS, 'the partition move');
    assert.deepEqual(a.moves.revoked.sort(), b.moves.assigned.sort(), 'b got what a gave up');
    await produce(topic, deposits(40, 40));
    await pollAll([a, b], () => applied([a, b], store) >= 80, 'the second deposits');

    // The first instance leaves: close() runs its onPartitionsRevoked.
    await a.consumer.close();
    await pollAll([b], () => b.owned.size === PARTITIONS, 'b taking every partition');
    await produce(topic, deposits(80, 40));
    await pollAll([b], () => applied([b], store) >= 120, 'the third deposits');
    await b.consumer.close();

    assert.deepEqual(totalsOf(store), expectedTotals(120));
  },
  TIMEOUT,
);

it(
  'an instance dies without saving: the one that takes over loads the last saved state and starts at the commit saved with it, so the records since are counted once, not twice',
  async () => {
    const topic = await newTopic('deposits', PARTITIONS);
    const group = freshName('group');
    /** @type {Map<number, PartitionState>} */
    const store = new Map();

    await produce(topic, deposits(0, 40));
    const a = await startInstance('a', group, topic, store);
    await pollAll([a], () => applied([a], store) >= 40, 'the first deposits');
    await a.checkpoint();
    await produce(topic, deposits(40, 40));
    await pollAll([a], () => applied([a], store) >= 80, 'the second deposits');
    a.crash();
    await a.consumer.close();
    for (let partition = 0; partition < PARTITIONS; partition++) {
      assert.equal(await committedOffset(group, tp(topic, partition)), store.get(partition)?.next, 'the commit is the checkpoint');
    }

    // The second deposits are handled again, from the checkpoint's state.
    const b = await startInstance('b', group, topic, store);
    await pollAll([b], () => b.owned.size === PARTITIONS && applied([b], store) >= 80, 'b catching up');
    await b.consumer.close();
    assert.deepEqual(totalsOf(store), expectedTotals(80));
  },
  TIMEOUT,
);

/**
 * Each account's total in `store`, sorted by account.
 *
 * @param {Map<number, PartitionState>} store
 */
function totalsOf(store) {
  /** @type {[string, number][]} */
  const totals = [];
  for (const state of store.values()) totals.push(...state.totals);
  return new Map(totals.sort());
}

/**
 * Each account's total after the first `count` deposits, sorted by account.
 *
 * @param {number} count
 */
function expectedTotals(count) {
  /** @type {Map<string, number>} */
  const totals = new Map();
  for (const deposit of deposits(0, count)) totals.set(deposit.key, (totals.get(deposit.key) ?? 0) + Number(deposit.value));
  return new Map([...totals].sort());
}
