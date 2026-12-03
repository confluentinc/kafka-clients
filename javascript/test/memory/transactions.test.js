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
