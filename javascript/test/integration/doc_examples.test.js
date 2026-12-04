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

// The README's examples against a broker (JS conventions, Documentation:
// the docs carry the contract): the Example, the Headers and Errors
// blocks, and examples/producer.js, which "`send` in two steps" describes,
// each run as a user runs it, and what they wrote read back; then the
// consumer's: its example, its create(), listener, wakeup() and
// MockConsumer blocks, and examples/consumer.js, each reading back records
// the producer wrote; then examples/transactional_producer.js,
// examples/exactly_once.js and the Transactions block, whose records a
// read_committed consumer reads back; then the admin client's blocks, as its
// producer blocks are run. test/unit/producer/index.test.js runs the
// producer's blocks without a broker.

const assert = require('node:assert/strict');
const { spawn } = require('node:child_process');
const path = require('node:path');

const { TopicPartition } = require('@confluentinc/kafka-javascript/common');
const { StringDeserializer } = require('@confluentinc/kafka-javascript/common/serialization');
const { CloseOptions, KafkaConsumer } = require('@confluentinc/kafka-javascript/consumer');
const { KafkaProducer, ProducerRecord } = require('@confluentinc/kafka-javascript/producer');
const { jsBlock, runBlock } = require('../_doc_snippets');
const { createTopic, fetchRecords, waitForBroker } = require('./_fetch_records');

const BOOTSTRAP = /** @type {string} */ (process.env.KAFKA_BOOTSTRAP_SERVERS);
const SKIP = BOOTSTRAP ? false : 'KAFKA_BOOTSTRAP_SERVERS is not set: no broker to produce to';
if (SKIP) console.log(`skipping the integration tests: ${SKIP}`);

// The broker `make test-integration` has just started may not listen yet, and
// this file may be the first to run.
beforeAll(async () => {
  if (!SKIP) await waitForBroker(BOOTSTRAP);
}, 90_000);

let topicCount = 0;
/** @param {string} what */
function freshTopic(what) {
  return `js-it-docs-${what}-${process.pid}-${Date.now()}-${topicCount++}`;
}

(SKIP ? test.skip : test)(
  "README's Example delivers its record and prints its metadata",
  async () => {
    const topic = freshTopic('example');
    await createTopic(BOOTSTRAP, topic);
    const { run, error } = await runBlock(jsBlock('README.md', 'Example'), {
      replace: [
        ["'bootstrap.servers': 'localhost:9092'", `'bootstrap.servers': ${JSON.stringify(BOOTSTRAP)}`],
        ["topic: 'demo'", `topic: ${JSON.stringify(topic)}`],
      ],
    });
    assert.equal(error, undefined);
    assert.equal(run.created.length, 1);
    assert.equal(run.printed.length, 1);
    assert.match(run.printed[0], new RegExp(`^${topic} 0 0n \\d+n$`));
    const { records } = await fetchRecords(BOOTSTRAP, topic, 0);
    assert.deepEqual(
      records.map((r) => [r.key?.toString(), r.value?.toString()]),
      [['k1', 'hello']],
    );
  },
  60_000,
);

(SKIP ? test.skip : test)(
  "README's Headers: the record built there is sent with its three headers",
  async () => {
    const topic = freshTopic('headers');
    await createTopic(BOOTSTRAP, topic);
    const { StringSerializer } = require('@confluentinc/kafka-javascript/common/serialization');
    const built = await runBlock(jsBlock('README.md', 'Headers', 'new RecordHeader'), {
      scope: { ProducerRecord },
      replace: [["topic: 'demo'", `topic: ${JSON.stringify(topic)}`]],
      result: 'record',
    });
    assert.equal(built.error, undefined);
    const producer = new KafkaProducer({
      configs: { 'bootstrap.servers': BOOTSTRAP },
      keySerializer: new StringSerializer(),
      valueSerializer: new StringSerializer(),
    });
    try {
      const record = /** @type {import('@confluentinc/kafka-javascript/producer').ProducerRecord<string, string>} */ (built.value);
      await (await producer.send(record)).get();
    } finally {
      await producer.close();
    }
    const {
      records: [fetched],
    } = await fetchRecords(BOOTSTRAP, topic, 0);
    assert.deepEqual(
      fetched.headers.map((h) => [h.key, h.value]),
      [
        ['trace', Buffer.from('abc')],
        ['flag', null],
        ['more', Buffer.from([1])],
      ],
    );
  },
  60_000,
);

(SKIP ? test.skip : test)(
  "README's Errors: a record the broker takes completes the block without an error",
  async () => {
    const topic = freshTopic('errors');
    await createTopic(BOOTSTRAP, topic);
    const producer = new KafkaProducer({ 'bootstrap.servers': BOOTSTRAP });
    try {
      const record = new ProducerRecord({ topic, key: null, value: Buffer.from('v') });
      const { error } = await runBlock(jsBlock('README.md', 'Errors', 'RetriableError'), { scope: { producer, record } });
      assert.equal(error, undefined);
    } finally {
      await producer.close();
    }
    assert.deepEqual(
      (await fetchRecords(BOOTSTRAP, topic, 0)).records.map((r) => r.value?.toString()),
      ['v'],
    );
  },
  60_000,
);

/**
 * Runs `node examples/<script>` with `args`, and gives its exit code and output.
 *
 * @param {string[]} args the example's arguments
 * @param {string} [script] the example
 * @returns {Promise<{ code: number | null, stdout: string, stderr: string }>} how it ended
 */
function runExample(args, script = 'producer.js') {
  return new Promise((resolve, reject) => {
    const child = spawn(process.execPath, [path.join(__dirname, '..', '..', 'examples', script), ...args], {
      env: { ...process.env, NODE_NO_WARNINGS: '1' },
    });
    let stdout = '';
    let stderr = '';
    child.stdout.on('data', (d) => (stdout += d));
    child.stderr.on('data', (d) => (stderr += d));
    child.on('error', reject);
    child.on('close', (code) => resolve({ code, stdout, stderr }));
  });
}

(SKIP ? test.skip : test)(
  'examples/producer.js produces its record, prints its metadata and exits',
  async () => {
    const topic = freshTopic('example-script');
    await createTopic(BOOTSTRAP, topic);
    const { code, stdout, stderr } = await runExample([BOOTSTRAP, topic, 'k1', 'hello-from-node']);
    assert.equal(code, 0, stderr);
    assert.match(stdout, new RegExp(`^RecordMetadata topic=${topic} partition=0 offset=0 timestamp=\\d+\\n$`));
    const {
      records: [record],
    } = await fetchRecords(BOOTSTRAP, topic, 0);
    assert.equal(record.key?.toString(), 'k1');
    assert.equal(record.value?.toString(), 'hello-from-node');
    assert.deepEqual(
      record.headers.map((h) => [h.key, h.value?.toString()]),
      [['source', 'examples/producer.js']],
    );
  },
  60_000,
);

(SKIP ? test.skip : test)(
  'examples/producer.js without its arguments prints its usage and exits with 2',
  async () => {
    const { code, stdout, stderr } = await runExample([]);
    assert.equal(code, 2);
    assert.equal(stdout, '');
    assert.equal(stderr, 'usage: node examples/producer.js <bootstrap-servers> <topic> [key] [value]\n');
  },
  60_000,
);

/**
 * A topic holding `values`, in order, on partition 0, each with the key
 * `k<i>`, written by the producer.
 *
 * @param {string} what
 * @param {string[]} values
 * @returns {Promise<string>} the topic
 */
async function topicWith(what, values) {
  const topic = freshTopic(what);
  await createTopic(BOOTSTRAP, topic);
  const producer = new KafkaProducer({ 'bootstrap.servers': BOOTSTRAP });
  try {
    for (const [i, value] of values.entries()) {
      await (await producer.send(new ProducerRecord({ topic, partition: 0, key: Buffer.from(`k${i}`), value: Buffer.from(value) }))).get();
    }
  } finally {
    await producer.close();
  }
  return topic;
}

(SKIP ? test.skip : test)(
  "README's consumer example reads the producer's record, prints it and commits",
  async () => {
    const topic = await topicWith('consumer-example', ['hello']);
    const group = `${topic}-group`;
    const { run, error } = await runBlock(jsBlock('README.md', 'The consumer', 'new KafkaConsumer'), {
      replace: [
        ["'bootstrap.servers': 'localhost:9092'", `'bootstrap.servers': ${JSON.stringify(BOOTSTRAP)}`],
        ["'group.id': 'demo-group'", `'group.id': ${JSON.stringify(group)}`],
        ["subscribe(['demo'])", `subscribe([${JSON.stringify(topic)}])`],
      ],
    });
    assert.equal(error, undefined);
    assert.deepEqual(run.printed, [`${topic} 0 0n k0 hello`]);
    // The commit is read back by another member of the group.
    const reader = new KafkaConsumer({ 'bootstrap.servers': BOOTSTRAP, 'group.protocol': 'consumer', 'group.id': group });
    try {
      const committed = await reader.committed([new TopicPartition({ topic, partition: 0 })]);
      assert.deepEqual(
        [...committed.values()].map((o) => o?.offset),
        [1n],
      );
    } finally {
      await reader.close();
    }
  },
  90_000,
);

(SKIP ? test.skip : test)(
  "README's create(), listener and wakeup() blocks: a consumer made by create(), whose revoke commits, and a poll loop that wakeup() ends",
  async () => {
    const topic = await topicWith('consumer-blocks', ['v0', 'v1']);
    const configs = {
      'bootstrap.servers': BOOTSTRAP,
      'group.protocol': 'consumer',
      'group.id': `${topic}-group`,
      'auto.offset.reset': 'earliest',
    };
    const made = await runBlock(jsBlock('README.md', 'Deserializers', 'KafkaConsumer.create'), {
      scope: { configs, KafkaConsumer, StringDeserializer },
      result: 'typed',
    });
    assert.equal(made.error, undefined);
    const consumer = /** @type {KafkaConsumer<string, string>} */ (made.value);
    try {
      const subscribed = await runBlock(jsBlock('README.md', 'The rebalance listener', 'onPartitionsRevoked'), {
        scope: { consumer },
        replace: [["topics: ['orders']", `topics: [${JSON.stringify(topic)}]`]],
      });
      assert.equal(subscribed.error, undefined);
      /** @type {unknown[]} */
      const handled = [];
      const looped = await runBlock(jsBlock('README.md', '`wakeup()` and stopping the poll loop', 'WakeupError'), {
        scope: {
          consumer,
          handle: (/** @type {{ key: string, value: string }} */ record) => {
            handled.push([record.key, record.value]);
            if (handled.length === 2) consumer.wakeup();
          },
        },
        replace: [["process.once('SIGINT', () => consumer.wakeup());\n", '']],
      });
      assert.equal(looped.error, undefined);
      assert.deepEqual(handled, [
        ['k0', 'v0'],
        ['k1', 'v1'],
      ]);
      // The block closed the consumer: a second close() resolves.
    } finally {
      await consumer.close({ option: CloseOptions.timeout({ timeout: 0 }) });
    }
  },
  90_000,
);

(SKIP ? test.skip : test)(
  "README's MockConsumer block polls the record it added",
  async () => {
    const { run, error } = await runBlock(jsBlock('README.md', 'MockConsumer', 'new MockConsumer'));
    assert.equal(error, undefined);
    assert.deepEqual(run.printed, ['1 v']);
  },
  30_000,
);

(SKIP ? test.skip : test)(
  'examples/consumer.js reads the records, prints them, commits and exits',
  async () => {
    const topic = await topicWith('consumer-script', ['one', 'two']);
    const group = `${topic}-group`;
    const { code, stdout, stderr } = await runExample([BOOTSTRAP, topic, group, '2'], 'consumer.js');
    assert.equal(code, 0, stderr);
    assert.equal(
      stdout,
      `ConsumerRecord topic=${topic} partition=0 offset=0 key=k0 value=one\n` +
        `ConsumerRecord topic=${topic} partition=0 offset=1 key=k1 value=two\n`,
    );
    const reader = new KafkaConsumer({ 'bootstrap.servers': BOOTSTRAP, 'group.protocol': 'consumer', 'group.id': group });
    try {
      const committed = await reader.committed([new TopicPartition({ topic, partition: 0 })]);
      assert.deepEqual(
        [...committed.values()].map((o) => o?.offset),
        [2n],
      );
    } finally {
      await reader.close();
    }
  },
  90_000,
);

(SKIP ? test.skip : test)(
  'examples/consumer.js without its arguments prints its usage and exits with 2',
  async () => {
    const { code, stdout, stderr } = await runExample([], 'consumer.js');
    assert.equal(code, 2);
    assert.equal(stdout, '');
    assert.equal(stderr, 'usage: node examples/consumer.js <bootstrap-servers> <topic> <group-id> [max-records]\n');
  },
  60_000,
);

/**
 * The `[key, value]` of the first `n` records of partition 0 of `topic` a
 * read_committed consumer reads.
 *
 * @param {string} topic
 * @param {number} n
 * @returns {Promise<[string | null, string | null][]>}
 */
async function readCommitted(topic, n) {
  const consumer = new KafkaConsumer({
    configs: { 'bootstrap.servers': BOOTSTRAP, 'group.protocol': 'consumer', 'isolation.level': 'read_committed' },
    keyDeserializer: new StringDeserializer(),
    valueDeserializer: new StringDeserializer(),
  });
  try {
    const tp = new TopicPartition({ topic, partition: 0 });
    await consumer.assign([tp]);
    await consumer.seek({ partition: tp, offset: 0 });
    /** @type {[string | null, string | null][]} */
    const out = [];
    const deadline = Date.now() + 60_000;
    while (out.length < n && Date.now() < deadline) {
      for (const r of await consumer.poll({ timeout: 500 })) out.push([r.key, r.value]);
    }
    return out;
  } finally {
    await consumer.close();
  }
}

(SKIP ? test.skip : test)(
  'examples/transactional_producer.js commits its records in one transaction and exits',
  async () => {
    const topic = freshTopic('transactional-script');
    await createTopic(BOOTSTRAP, topic);
    const { code, stdout, stderr } = await runExample([BOOTSTRAP, topic, `${topic}-txn`, '3'], 'transactional_producer.js');
    assert.equal(code, 0, stderr);
    assert.equal(stdout, `Committed a transaction of 3 records to topic ${topic}\n`);
    // The sends are awaited together, so their order is not promised.
    assert.deepEqual((await readCommitted(topic, 3)).sort(), [
      ['key-0', 'value-0'],
      ['key-1', 'value-1'],
      ['key-2', 'value-2'],
    ]);
  },
  90_000,
);

(SKIP ? test.skip : test)(
  'examples/transactional_producer.js without its arguments prints its usage and exits with 2',
  async () => {
    const { code, stdout, stderr } = await runExample([], 'transactional_producer.js');
    assert.equal(code, 2);
    assert.equal(stdout, '');
    assert.equal(stderr, 'usage: node examples/transactional_producer.js <bootstrap-servers> <topic> <transactional-id> [count]\n');
  },
  60_000,
);

(SKIP ? test.skip : test)(
  "examples/exactly_once.js writes each record upper-cased and commits the group's offsets with them",
  async () => {
    const input = await topicWith('eos-script-in', ['one', 'two']);
    const output = freshTopic('eos-script-out');
    await createTopic(BOOTSTRAP, output);
    const group = `${input}-group`;
    const { code, stdout, stderr } = await runExample([BOOTSTRAP, input, output, group, `${input}-txn`, '2'], 'exactly_once.js');
    assert.equal(code, 0, stderr);
    assert.equal(stdout, `${input}-0@0 one -> ${output}\n${input}-0@1 two -> ${output}\n`);
    // The example awaits its sends together, so their order is not promised.
    assert.deepEqual((await readCommitted(output, 2)).sort(), [
      ['k0', 'ONE'],
      ['k1', 'TWO'],
    ]);
    const reader = new KafkaConsumer({ 'bootstrap.servers': BOOTSTRAP, 'group.protocol': 'consumer', 'group.id': group });
    try {
      const committed = await reader.committed([new TopicPartition({ topic: input, partition: 0 })]);
      assert.deepEqual(
        [...committed.values()].map((o) => o?.offset),
        [2n],
      );
    } finally {
      await reader.close();
    }
  },
  120_000,
);

(SKIP ? test.skip : test)(
  'examples/exactly_once.js without its arguments prints its usage and exits with 2',
  async () => {
    const { code, stdout, stderr } = await runExample([], 'exactly_once.js');
    assert.equal(code, 2);
    assert.equal(stdout, '');
    assert.equal(
      stderr,
      'usage: node examples/exactly_once.js <bootstrap-servers> <input-topic> <output-topic> <group-id> <transactional-id> [max-records]\n',
    );
  },
  60_000,
);

(SKIP ? test.skip : test)(
  "README's Transactions block commits its three records, which read_committed reads back",
  async () => {
    const topic = freshTopic('transactions-block');
    await createTopic(BOOTSTRAP, topic);
    const { run, error } = await runBlock(jsBlock('README.md', 'Transactions', 'initTransactions'), {
      replace: [
        ["'bootstrap.servers': 'localhost:9092'", `'bootstrap.servers': ${JSON.stringify(BOOTSTRAP)}`],
        ["'transactional.id': 'demo-txn'", `'transactional.id': ${JSON.stringify(`${topic}-txn`)}`],
        ["topic: 'demo'", `topic: ${JSON.stringify(topic)}`],
      ],
    });
    assert.equal(error, undefined);
    assert.equal(run.created.length, 1);
    assert.deepEqual(run.printed, ['committed 3 records']);
    // The sends are awaited together, so their order is not promised.
    assert.deepEqual((await readCommitted(topic, 3)).sort(), [
      ['a', 'value-a'],
      ['b', 'value-b'],
      ['c', 'value-c'],
    ]);
  },
  90_000,
);

// ---- the README's admin blocks --------------------------------------------------------

(SKIP ? test.skip : test)(
  "README's admin client block creates its topic, lists it, and a second run reports that it already exists",
  async () => {
    const topic = freshTopic('admin');
    const block = jsBlock('README.md', 'The admin client', 'Admin.create');
    const replace = /** @type {[string, string][]} */ ([
      ["'bootstrap.servers': 'localhost:9092'", `'bootstrap.servers': ${JSON.stringify(BOOTSTRAP)}`],
      ["name: 'orders'", `name: ${JSON.stringify(topic)}`],
    ]);
    const first = await runBlock(block, { replace });
    assert.equal(first.error, undefined);
    assert.equal(first.run.printed.length, 2);
    assert.equal(first.run.printed[0], `created ${topic}`);
    // The block prints every topic on the broker, which util.format cuts after
    // 100 names, so the print is only checked to be an array's, and the
    // topic's presence is read with a call of the test's own.
    assert.match(first.run.printed[1], /^\[[^]*\]$/);
    const { Admin } = require('@confluentinc/kafka-javascript/admin');
    const admin = Admin.create({ 'bootstrap.servers': BOOTSTRAP });
    try {
      assert.ok((await admin.listTopics().names().get()).has(topic));
    } finally {
      await admin.close();
    }
    const second = await runBlock(block, { replace });
    assert.equal(second.error, undefined);
    assert.equal(second.run.printed[0], `${topic} already exists`);
  },
  60_000,
);

(SKIP ? test.skip : test)(
  "README's ConfigResourceMap block builds the map incrementalAlterConfigs takes, and the broker applies it",
  async () => {
    const topic = freshTopic('admin-configs');
    await createTopic(BOOTSTRAP, topic);
    const { error, value } = await runBlock(jsBlock('README.md', 'Maps and sets keyed by value classes', 'ConfigResourceMap'), {
      replace: [["name: 'orders'", `name: ${JSON.stringify(topic)}`]],
      result: 'configs',
    });
    assert.equal(error, undefined);
    const { Admin } = require('@confluentinc/kafka-javascript/admin');
    const { ConfigResource } = require('@confluentinc/kafka-javascript/common/config');
    const admin = Admin.create({ 'bootstrap.servers': BOOTSTRAP });
    try {
      const configs =
        /** @type {import('@confluentinc/kafka-javascript/common/config').ConfigResourceMap<import('@confluentinc/kafka-javascript/admin').AlterConfigOp[]>} */ (
          value
        );
      assert.equal(await admin.incrementalAlterConfigs(configs).all().get(), null);
      const resource = new ConfigResource({ type: ConfigResource.Type.TOPIC, name: topic });
      let retention = null;
      for (let i = 0; i < 40 && retention !== '86400000'; i++) {
        const config = await admin.describeConfigs([resource]).all().get();
        retention = config.get(resource)?.get('retention.ms')?.value() ?? null;
        if (retention !== '86400000') await new Promise((resolve) => setTimeout(resolve, 250));
      }
      assert.equal(retention, '86400000');
    } finally {
      await admin.close();
    }
  },
  60_000,
);

(SKIP ? test.skip : test)(
  "README's MockAdminClient block prints the topic it added",
  async () => {
    const { error, run } = await runBlock(jsBlock('README.md', 'MockAdminClient', 'new MockAdminClient'));
    assert.equal(error, undefined);
    assert.deepEqual(run.printed, ["[ 'orders' ]"]);
  },
  60_000,
);

// `await using` needs Node.js 24; on Node.js 22 the block cannot be parsed.
const USING = Number(process.versions.node.split('.')[0]) >= 24;
(SKIP || !USING ? test.skip : test)(
  "README's `await using` block closes the admin client when the block ends",
  async () => {
    const { error } = await runBlock(jsBlock('README.md', 'Creating and closing the admin client', 'await using'), {
      replace: [["'bootstrap.servers': 'localhost:9092'", `'bootstrap.servers': ${JSON.stringify(BOOTSTRAP)}`]],
      scope: { Admin: require('@confluentinc/kafka-javascript/admin').Admin },
    });
    assert.equal(error, undefined);
  },
  60_000,
);
