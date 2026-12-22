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

// The mark of a send callback holds a token, not the producer
// (src/internal/callback_mark.ts; JS conventions, Threads and callbacks):
// AsyncLocalStorage copies the mark onto every timer made under it, so a
// long-lived setInterval the callback started must not keep a closed producer
// alive.

const assert = require('node:assert/strict');

const { NO_LEAKS, probeResult } = require('./_probe');

test('a closed producer whose callback started a long-lived setInterval is still collected', () => {
  const result = probeResult(`
    const { KafkaProducer, ProducerRecord } = require(D + '/producer');
    (async () => {
      let interval;
      let ticks = 0;
      let ref;
      await (async () => {
        const p = new KafkaProducer({ configs: { 'bootstrap.servers': '127.0.0.1:1', 'max.block.ms': 200, 'linger.ms': 0 } });
        ref = new WeakRef(p);
        let started;
        const ran = new Promise((resolve) => (started = resolve));
        const future = await p.send({
          record: new ProducerRecord({ topic: 'mark-retention', value: Buffer.from('v') }),
          callback: () => {
            // Made under the mark: the interval's async context carries it.
            interval = setInterval(() => ticks++, 5);
            started();
          },
        });
        await ran;
        await future.get().catch(() => {});
        await p.close();
      })();
      await settle();
      const tickedWhileCollected = ticks;
      const collected = ref.deref() === undefined;
      clearInterval(interval);
      await settle();
      console.log(JSON.stringify({ collected, ticking: tickedWhileCollected > 0, leaks: leaks() }));
    })().catch((e) => {
      console.error(e);
      process.exit(1);
    });
  `);
  assert.deepEqual(result, { collected: true, ticking: true, leaks: NO_LEAKS });
});
