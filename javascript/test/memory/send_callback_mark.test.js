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

// A send callback's mark (javascript/CLAUDE.md, JavaScript Binding
// Conventions, Threads and callbacks) is carried by everything the callback
// starts, as AsyncLocalStorage carries its store. Work that outlives the
// callback and never names the producer must not keep a closed producer from
// being collected, nor its native struct from being freed.

const assert = require('node:assert/strict');

const { NO_LEAKS, probeResult: probe } = require('./_probe');

/** Producers each closed and dropped after one send. */
const N = 10;

for (const [what, callback] of [
  // A timer from the callback's synchronous part.
  ['a timer started in a synchronous callback', '() => { work.push(setInterval(() => {}, 60000)); }'],
  // A Promise that stays pending, made after the callback's await.
  [
    'a pending Promise made after an await in an async callback',
    'async () => { await Promise.resolve(); work.push(new Promise(() => {}).then(() => {})); }',
  ],
]) {
  test(`a closed producer is collected while ${what} is alive`, () => {
    const out = probe(`
      const { KafkaProducer, ProducerRecord } = require(D + '/producer');
      let collected = 0;
      const registry = new FinalizationRegistry(() => collected++);
      const work = [];
      (async () => {
        for (let i = 0; i < ${N}; i++) {
          let producer = new KafkaProducer({ configs: { 'bootstrap.servers': '127.0.0.1:1', 'max.block.ms': 20 } });
          registry.register(producer, i);
          const future = await producer.send({
            record: new ProducerRecord({ topic: 'mark', value: Buffer.from('v') }),
            callback: ${callback},
          });
          await future.get().catch(() => undefined);
          await producer.close();
          producer = null;
        }
        await settle(30);
        console.log(JSON.stringify({ collected, alive: work.length, leaks: leaks() }));
        for (const w of work) if (typeof w === 'object' && w !== null && 'unref' in w) clearInterval(w);
      })();
    `);
    assert.equal(out.alive, N);
    assert.equal(out.collected, N);
    assert.deepEqual(out.leaks, NO_LEAKS);
  });
}
