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

// The transaction calls' native state is freed once (native/producer.c, the
// transactions section): each call's context in its completion, and the C
// implementation of ConsumerGroupMetadata that sendOffsetsToTransaction
// registers once both the registration's handle is destroyed and the call
// has completed, as the core may read its fields from its own thread until
// then. Each probe runs in a child with --expose-gc and the allocator's
// poisoning, so a field read after its free reads garbage and a double free
// aborts.

const assert = require('node:assert/strict');

const { NO_LEAKS, probeResult } = require('./_probe');

const SETUP = `
  const { KafkaProducer, MockProducer } = require(D + '/producer');
  const { TopicPartition, TopicPartitionMap } = require(D + '/common');
  const { OffsetAndMetadata, MockConsumer } = require(D + '/consumer');
  const offsets = () => {
    const m = new TopicPartitionMap();
    m.set(new TopicPartition({ topic: 'mem-txn', partition: 0 }), new OffsetAndMetadata({ offset: 5n, leaderEpoch: 2, metadata: 'm' }));
    return m;
  };
  const swallow = () => {};
`;

test('many sendOffsetsToTransaction calls with collections between them free every group metadata once', () => {
  const result = probeResult(`${SETUP}
    (async () => {
      let made;
      await (async () => {
        const consumer = new MockConsumer({ offsetResetStrategy: 'earliest' });
        const groupMetadata = consumer.groupMetadata();
        await consumer.close();
        // A transactional producer never initialized: the core reads the
        // group metadata, then answers IllegalStateError.
        const p = new KafkaProducer({ configs: { 'bootstrap.servers': '127.0.0.1:1', 'transactional.id': 'mem', 'max.block.ms': 100 } });
        const m = new MockProducer();
        await m.initTransactions();
        await m.beginTransaction();
        let refused = 0;
        for (let i = 0; i < 200; i++) {
          await p.sendOffsetsToTransaction({ offsets: offsets(), groupMetadata }).catch(() => refused++);
          await m.sendOffsetsToTransaction({ offsets: offsets(), groupMetadata });
          // Not awaited: the completion frees it later.
          p.sendOffsetsToTransaction({ offsets: offsets(), groupMetadata }).catch(swallow);
          if (i % 20 === 0) await settle(1);
        }
        await m.commitTransaction();
        made = native.producerStats().groupMetadataMade;
        await p.close();
        await m.close();
        if (refused !== 200) throw new Error('refused ' + refused);
      })();
      await settle();
      console.log(JSON.stringify({ made, leaks: leaks() }));
    })().catch((e) => {
      console.error(e);
      process.exit(1);
    });
  `);
  assert.deepEqual(result, { made: 600, leaks: NO_LEAKS });
});

test('a producer closed while sendOffsetsToTransaction is pending settles it and frees its group metadata', () => {
  const result = probeResult(`${SETUP}
    (async () => {
      let outstanding;
      let outcome;
      await (async () => {
        const consumer = new MockConsumer({ offsetResetStrategy: 'earliest' });
        const groupMetadata = consumer.groupMetadata();
        await consumer.close();
        const p = new KafkaProducer({ configs: { 'bootstrap.servers': '127.0.0.1:1', 'transactional.id': 'mem-close', 'max.block.ms': 60000 } });
        // After the sender's first metadata request, a topic the producer has
        // never seen makes the call wait for its metadata.
        await new Promise((resolve) => setTimeout(resolve, 300));
        const pending = p.sendOffsetsToTransaction({ offsets: offsets(), groupMetadata })
          .then(() => 'resolved', (e) => e.constructor.name + ': ' + e.message);
        await new Promise((resolve) => setTimeout(resolve, 100));
        // The premise: the call is still pending, its group metadata held.
        const s = native.producerStats();
        outstanding = s.groupMetadataMade - s.groupMetadataFreed;
        await p.close({ timeout: 0 });
        outcome = await pending;
      })();
      await settle();
      console.log(JSON.stringify({ outstanding, outcome, leaks: leaks() }));
    })().catch((e) => {
      console.error(e);
      process.exit(1);
    });
  `);
  assert.deepEqual(result, { outstanding: 1, outcome: 'KafkaError: Requested metadata update after close', leaks: NO_LEAKS });
});

// A mock's records are counted (mockRecordsMade, mockRecordsFreed): a record
// freed twice makes the count go negative or aborts under the poisoning, one
// never freed leaves it above zero, and one freed while the mock still hands
// it out reads garbage. The records an abort drops stay held until clear()
// (README, the mock's transactions); each record's collection is watched too,
// so a reference the addon never lets go of keeps it alive.
test("a mock's transaction records, committed, aborted and still open at close, are each freed once", () => {
  const result = probeResult(`${SETUP}
    const { ProducerRecord } = require(D + '/producer');
    (async () => {
      const collected = [];
      const registry = new FinalizationRegistry((name) => collected.push(name));
      const counts = {};
      const held = () => {
        const s = native.producerStats();
        return s.mockRecordsMade - s.mockRecordsFreed;
      };
      const values = (records) => records.map((r) => r.value.toString());
      const names = (prefix) => Array.from({ length: 10 }, (_, i) => prefix + i);
      await (async () => {
        const m = new MockProducer({ autoComplete: true, partitioner: null, keySerializer: null, valueSerializer: null });
        // Each record is made in a function of its own, so no frame keeps it.
        const send = (name) => {
          const record = new ProducerRecord({ topic: 'mem-txn', key: Buffer.from('k'), value: Buffer.from(name) });
          registry.register(record, name);
          return m.send(record);
        };
        await m.initTransactions();
        await m.beginTransaction();
        for (const name of names('c')) await send(name);
        await m.commitTransaction();
        await m.beginTransaction();
        for (const name of names('a')) await send(name);
        await m.abortTransaction();
        let reads = true;
        for (let i = 0; i < 20; i++) {
          reads = reads && JSON.stringify(values(m.history())) === JSON.stringify(names('c')) && m.uncommittedRecords().length === 0;
          await settle(2);
        }
        counts.readsBeforeClear = reads;
        counts.heldBeforeClear = held();
        counts.collectedBeforeClear = collected.length;
        m.clear();
        counts.heldAfterClear = held();
        await settle();
        counts.collectedAfterClear = collected.slice().sort();
        await m.beginTransaction();
        for (const name of names('o')) await send(name);
        reads = true;
        for (let i = 0; i < 20; i++) {
          reads = reads && JSON.stringify(values(m.uncommittedRecords())) === JSON.stringify(names('o')) && m.history().length === 0;
          await settle(2);
        }
        counts.readsOpen = reads;
        counts.heldOpen = held();
        await m.close();
      })();
      await settle(20);
      counts.made = native.producerStats().mockRecordsMade;
      counts.collectedEnd = collected.length;
      console.log(JSON.stringify({ counts, leaks: leaks() }));
    })().catch((e) => {
      console.error(e);
      process.exit(1);
    });
  `);
  assert.deepEqual(result.counts, {
    readsBeforeClear: true,
    heldBeforeClear: 20,
    collectedBeforeClear: 0,
    heldAfterClear: 0,
    collectedAfterClear: [...Array.from({ length: 10 }, (_, i) => `a${i}`), ...Array.from({ length: 10 }, (_, i) => `c${i}`)].sort(),
    readsOpen: true,
    heldOpen: 10,
    made: 30,
    collectedEnd: 30,
  });
  assert.deepEqual(result.leaks, NO_LEAKS);
});

// Nothing counts a transaction call's own context (TxnCtx), so a missing free
// of it can't be seen here. What the probe sees: each call's Promise is
// collected once settled, which it is not while the context's reference to
// its completion is kept; the core's error of each rejected call is freed
// (the errors count); a completion never run leaves its awaited call pending,
// and a counted call never ended keeps the child running, both of which the
// time limit kills; and a completion run twice, as any double free, aborts
// under the poisoning (a Promise settles once, so the counts can't show it).
test('thousands of transaction calls, resolved and rejected, settle once and keep no Promise, error or call alive', () => {
  const result = probeResult(
    `${SETUP}
    (async () => {
      const collected = { count: 0 };
      const registry = new FinalizationRegistry(() => collected.count++);
      const counts = { made: 0, resolved: 0, rejected: 0 };
      const call = (promise) => {
        counts.made++;
        registry.register(promise, null);
        return promise.then(() => counts.resolved++, () => counts.rejected++);
      };
      await (async () => {
        const m = new MockProducer();
        await call(m.initTransactions());
        for (let i = 0; i < 1000; i++) {
          await call(m.beginTransaction());
          await call(m.beginTransaction());
          await call(m.commitTransaction());
          await call(m.commitTransaction());
          await call(m.beginTransaction());
          await call(m.abortTransaction());
          await call(m.abortTransaction());
          await call(m.initTransactions());
          if (i % 100 === 0) await settle(1);
        }
        await m.close();
        for (let i = 0; i < 200; i++) await call(m.commitTransaction());

        const p = new KafkaProducer({ configs: { 'bootstrap.servers': '127.0.0.1:1', 'transactional.id': 'mem-calls', 'max.block.ms': 5 } });
        // Before initTransactions(): each is the transaction manager's
        // invalid transition, answered at once.
        for (let i = 0; i < 1000; i++) {
          await call(p.beginTransaction());
          await call(p.commitTransaction());
          await call(p.abortTransaction());
          if (i % 100 === 0) await settle(1);
        }
        // Timed out, then retried.
        for (let i = 0; i < 50; i++) await call(p.initTransactions());
        await p.close({ timeout: 0 });
        for (let i = 0; i < 200; i++) {
          await call(p.initTransactions());
          await call(p.beginTransaction());
          await call(p.commitTransaction());
          await call(p.abortTransaction());
        }
      })();
      await settle(30);
      console.log(JSON.stringify({ counts, collected: collected.count, leaks: leaks() }));
    })().catch((e) => {
      console.error(e);
      process.exit(1);
    });
  `,
    { timeout: 90_000 },
  );
  const { made, resolved, rejected } = result.counts;
  // On the mock: per round two begins, a commit and an abort resolve.
  assert.equal(made, 1 + 8000 + 200 + 3000 + 50 + 800);
  assert.equal(resolved, 1 + 4000);
  assert.equal(rejected, made - resolved);
  assert.equal(result.collected, made);
  assert.deepEqual(result.leaks, NO_LEAKS);
});
