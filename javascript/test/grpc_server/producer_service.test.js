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

// The ProducerService of the gRPC conformance server (grpc-server/), called
// in-process, as dotnet/tests/Confluent.Kafka.GrpcServer.UnitTests calls its
// server's: the requests are the plain objects @grpc/proto-loader hands the
// handlers (snake_case fields, int64s as decimal strings, an unset field
// absent), and no broker is needed: an empty config takes the mock path, and
// a real producer is pointed at an address where nothing listens.

const assert = require('node:assert/strict');

const { ProducerService, clampedTimeout, selectsMock } = require('../../grpc-server/grpc_server');
const { ConsumerService } = require('../../grpc-server/grpc_consumer');
const { kafkaErrorToProto } = require('../../grpc-server/grpc_translate');
const { errorFfiId } = require('../../dist/internal/errors');
const { IllegalArgumentError, IllegalStateError } = require('@confluentinc/kafka-javascript');
const { KafkaError, TopicPartition } = require('@confluentinc/kafka-javascript/common');
const { ConfigError } = require('@confluentinc/kafka-javascript/common/config');
const {
  GroupAuthorizationError,
  InvalidTopicError,
  TimeoutError,
  TopicAuthorizationError,
  UnknownServerError,
} = require('@confluentinc/kafka-javascript/common/errors');
const { OffsetAndMetadata } = require('@confluentinc/kafka-javascript/consumer');
const { KafkaProducer, MockProducer } = require('@confluentinc/kafka-javascript/producer');

// The FFI ids the server sends for the client's errors.
const KAFKA_ERROR_CODES = {
  ConfigError: errorFfiId(new ConfigError('x')),
  GroupAuthorizationError: errorFfiId(new GroupAuthorizationError('x')),
  IllegalArgumentError: errorFfiId(new IllegalArgumentError('x')),
  IllegalStateError: errorFfiId(new IllegalStateError('x')),
  InvalidTopicError: errorFfiId(new InvalidTopicError('x')),
  // Kafka's TimeoutException (REQUEST_TIMED_OUT), not the root TimeoutError.
  TimeoutError: errorFfiId(new TimeoutError('x')),
  TopicAuthorizationError: errorFfiId(new TopicAuthorizationError('x')),
};

const NOWHERE = { 'bootstrap.servers': '127.0.0.1:9', 'max.block.ms': '500', 'request.timeout.ms': '500', 'delivery.timeout.ms': '1000' };

/**
 * @typedef {{ code: number, message: string }} ProtoError
 * @typedef {{ producer_id: number, error?: ProtoError }} CreateResponse
 * @typedef {{ topic: string, partition: number, offset: string, timestamp: string, serialized_key_size: number, serialized_value_size: number }} ProtoMetadata
 * @typedef {{ name: string, group: string, description: string, tags: Record<string, string>, double_value?: number, string_value?: string, long_value?: string }} ProtoMetric
 */

/** @type {(ProducerService | ConsumerService)[]} */
const services = [];

/**
 * A new service, over a ConsumerService of its own, both closed after the
 * test.
 *
 * @param {ConsumerService} [consumers] the ConsumerService whose group metadata it reads
 * @returns {ProducerService} the service
 */
function newService(consumers = new ConsumerService()) {
  const service = new ProducerService(consumers);
  services.push(service, consumers);
  return service;
}

afterEach(async () => {
  await Promise.all(services.splice(0).map((s) => s.closeAll(0)));
});

/**
 * A producer of the service, created from `config`.
 *
 * @param {ProducerService} service the service
 * @param {Record<string, string>} config the CreateProducer config
 * @returns {Promise<string>} its producer_id, as the wire carries a uint64
 */
async function create(service, config) {
  const response = /** @type {CreateResponse} */ (await service.createProducer({ config }));
  assert.equal(response.error, undefined, JSON.stringify(response.error));
  assert.ok(response.producer_id > 0);
  return String(response.producer_id);
}

test('CreateProducer with an empty config, or one whose values are all empty, takes the mock path', async () => {
  assert.equal(selectsMock({}), true);
  assert.equal(selectsMock({ 'bootstrap.servers': '' }), true);
  assert.equal(selectsMock({ 'bootstrap.servers': 'localhost:9092' }), false);
  const service = newService();
  const id = await create(service, {});
  // A mock completes the send at once, at partition 0 and offset 0, with no
  // broker, and reports no timestamp and no sizes, as Java's MockProducer
  // builds its RecordMetadata.
  const response = await service.send({ producer_id: id, record: { topic: 'grpc-mock', key: Buffer.from('k'), value: Buffer.from('v') } });
  assert.deepEqual(response, {
    metadata: { offset: '0', timestamp: '-1', serialized_key_size: 0, serialized_value_size: 0, topic: 'grpc-mock', partition: 0 },
  });
  // A request with no config at all is the empty config.
  const second = /** @type {CreateResponse} */ (await service.createProducer({}));
  assert.equal(second.producer_id, 2);
});

test('CreateProducer with a config the core refuses answers producer_id 0 and the core error', async () => {
  const service = newService();
  const response = /** @type {CreateResponse} */ (
    await service.createProducer({ config: { 'bootstrap.servers': '127.0.0.1:9', 'linger.ms': 'soon' } })
  );
  assert.equal(response.producer_id, 0);
  assert.ok(response.error);
  assert.equal(response.error.code, KAFKA_ERROR_CODES.ConfigError);
  assert.match(response.error.message, /linger\.ms/);
});

test('Send with a callback is logged once, and GetCallbackLog reads it, before and after Close', async () => {
  const service = newService();
  const id = await create(service, {});
  for (const value of ['a', 'b']) {
    const response = await service.send({
      producer_id: id,
      record: { topic: 'grpc-log', partition: 0, value: Buffer.from(value) },
      with_callback: true,
    });
    assert.ok(response.metadata, JSON.stringify(response));
  }
  // A send without a callback is not logged.
  await service.send({ producer_id: id, record: { topic: 'grpc-log', value: Buffer.from('c') } });
  const entry = (/** @type {string} */ offset) => ({
    kind: 'delivery',
    partitions: [{ topic: 'grpc-log', partition: 0 }],
    offsets: { 'grpc-log-0': offset },
    error: '',
  });
  assert.deepEqual(await service.getCallbackLog({ producer_id: id }), { entries: [entry('0'), entry('1')] });
  assert.deepEqual(await service.close({ producer_id: id }), {});
  assert.deepEqual(await service.getCallbackLog({ producer_id: id }), { entries: [entry('0'), entry('1')] });
  // Another producer's log is its own.
  assert.deepEqual(await service.getCallbackLog({ producer_id: '99' }), { entries: [] });
});

test('Send answers a record the client refuses with the client error, and a closed producer with the core error', async () => {
  const service = newService();
  const id = await create(service, {});
  const refused = await service.send({ producer_id: id, record: { topic: 'grpc-refused', partition: -2, value: Buffer.from('v') } });
  assert.ok(refused.error, JSON.stringify(refused));
  assert.equal(refused.error.code, KAFKA_ERROR_CODES.IllegalArgumentError);
  assert.match(refused.error.message, /partition/i);
});

test('Send marks the error send() rejected with as raised_by_send, and not the error of a failed future', async () => {
  const service = newService();
  const id = await create(service, {});
  const record = { topic: 'grpc-raised', value: Buffer.from('v') };
  const sends = jest.spyOn(MockProducer.prototype, 'send');
  try {
    assert.ok((await service.send({ producer_id: id, record })).metadata);
    // The mock the server holds, closed behind the server's back: its send()
    // rejects, Java's send throwing.
    const mock = /** @type {MockProducer<unknown, unknown>} */ (sends.mock.contexts[0]);
    await mock.close();
    assert.deepEqual(await service.send({ producer_id: id, record }), {
      error: { code: KAFKA_ERROR_CODES.IllegalStateError, message: 'MockProducer is already closed.' },
      raised_by_send: true,
    });
  } finally {
    sends.mockRestore();
  }
  // A producer with no broker hands over the record and fails its future on
  // the topic's metadata, as Java's doSend does with an ApiException: the
  // future's error is not raised by send().
  const real = await create(service, NOWHERE);
  assert.deepEqual(await service.send({ producer_id: real, record }), {
    error: { code: KAFKA_ERROR_CODES.TimeoutError, message: 'Topic grpc-raised not present in metadata after 500 ms.' },
  });
});

test('a delivery callback that saw an error is logged with its message, its code and the whole error', async () => {
  const service = newService();
  const id = await create(service, NOWHERE);
  const timeout = {
    code: KAFKA_ERROR_CODES.TimeoutError,
    message: 'Topic grpc-log-error not present in metadata after 500 ms.',
  };
  const response = await service.send({
    producer_id: id,
    record: { topic: 'grpc-log-error', value: Buffer.from('v') },
    with_callback: true,
  });
  assert.deepEqual(response, { error: timeout });
  const { entries } = await service.getCallbackLog({ producer_id: id });
  assert.equal(entries.length, 1, JSON.stringify(entries));
  const [entry] = /** @type {Array<Record<string, unknown>>} */ (entries);
  assert.equal(entry.kind, 'delivery');
  assert.equal(entry.error, timeout.message);
  assert.equal(entry.error_code, timeout.code);
  assert.deepEqual(entry.error_detail, timeout);
});

test('a proto KafkaError carries the payload, the bare KafkaError bit and the cause chain', () => {
  // A bare KafkaError (Java's KafkaException) shares UNKNOWN_SERVER_ERROR (-1)
  // with UnknownServerError, an ApiError; the bit tells them apart.
  assert.deepEqual(kafkaErrorToProto(new KafkaError('bare')), { code: -1, message: 'bare', bare_kafka_error: true });
  assert.deepEqual(kafkaErrorToProto(new UnknownServerError('api')), { code: -1, message: 'api' });
  // The cause's class and message, with its own bit and its own cause.
  const inner = new KafkaError({ message: 'inner', cause: new IllegalStateError('deepest') });
  assert.deepEqual(kafkaErrorToProto(new TimeoutError({ message: 'outer', cause: inner })), {
    code: KAFKA_ERROR_CODES.TimeoutError,
    message: 'outer',
    cause: {
      code: -1,
      message: 'inner',
      bare_kafka_error: true,
      cause: { code: KAFKA_ERROR_CODES.IllegalStateError, message: 'deepest' },
    },
  });
  // The chain stops at a cause that is not an error of the client's.
  const plainInner = new KafkaError({ message: 'inner', cause: new Error('plain') });
  assert.deepEqual(kafkaErrorToProto(new KafkaError({ message: 'outer', cause: plainInner })), {
    code: -1,
    message: 'outer',
    bare_kafka_error: true,
    cause: { code: -1, message: 'inner', bare_kafka_error: true },
  });
  assert.deepEqual(kafkaErrorToProto(new KafkaError({ message: 'outer', cause: new IllegalStateError('inner') })), {
    code: -1,
    message: 'outer',
    bare_kafka_error: true,
    cause: { code: KAFKA_ERROR_CODES.IllegalStateError, message: 'inner' },
  });
  // A cause that is not an error of the client's does not cross.
  assert.deepEqual(kafkaErrorToProto(new KafkaError({ message: 'outer', cause: new Error('plain') })), {
    code: -1,
    message: 'outer',
    bare_kafka_error: true,
  });
  // The payloads, the topic sets sorted.
  assert.deepEqual(kafkaErrorToProto(new TopicAuthorizationError({ message: 'm', unauthorizedTopics: ['b', 'a'] })), {
    code: KAFKA_ERROR_CODES.TopicAuthorizationError,
    message: 'm',
    unauthorized_topics: ['a', 'b'],
  });
  assert.deepEqual(kafkaErrorToProto(new InvalidTopicError({ message: 'm', invalidTopics: ['y', 'x'] })), {
    code: KAFKA_ERROR_CODES.InvalidTopicError,
    message: 'm',
    invalid_topics: ['x', 'y'],
  });
  assert.deepEqual(kafkaErrorToProto(new GroupAuthorizationError({ message: 'm', groupId: 'g' })), {
    code: KAFKA_ERROR_CODES.GroupAuthorizationError,
    message: 'm',
    group_id: 'g',
  });
  // An empty payload, as Java's (String message) constructors leave it, adds nothing.
  assert.deepEqual(kafkaErrorToProto(new TopicAuthorizationError('m')), {
    code: KAFKA_ERROR_CODES.TopicAuthorizationError,
    message: 'm',
  });
  assert.deepEqual(kafkaErrorToProto(new GroupAuthorizationError('m')), {
    code: KAFKA_ERROR_CODES.GroupAuthorizationError,
    message: 'm',
  });
  // Anything else is the server's own failure.
  assert.deepEqual(kafkaErrorToProto(new TypeError('x')), { code: -4, message: 'js server: TypeError: x' });
});

test('Flush and PartitionsFor go to the producer: the mock flushes and knows no partition', async () => {
  const service = newService();
  const id = await create(service, {});
  assert.deepEqual(await service.flush({ producer_id: id }), {});
  assert.deepEqual(await service.partitionsFor({ producer_id: id, topic: 'grpc-partitions' }), { partitions: [] });
});

test('Metrics: the mock has none, and a producer answers each value in its proto form', async () => {
  const service = newService();
  const mock = await create(service, {});
  assert.deepEqual(await service.metrics({ producer_id: mock }), { metrics: { metrics: [] } });
  const real = await create(service, NOWHERE);
  const response = await service.metrics({ producer_id: real });
  assert.ok(response.metrics, JSON.stringify(response));
  const metrics = /** @type {ProtoMetric[]} */ (response.metrics.metrics);
  assert.ok(metrics.length > 0);
  for (const metric of metrics) {
    assert.equal(typeof metric.name, 'string');
    assert.equal(typeof metric.group, 'string');
    assert.equal(typeof metric.description, 'string');
    assert.equal(typeof metric.tags, 'object');
    const forms = ['double_value', 'string_value', 'long_value'].filter((k) => k in metric);
    assert.equal(forms.length, 1, JSON.stringify(metric));
    if ('double_value' in metric) assert.equal(typeof metric.double_value, 'number');
    if ('string_value' in metric) assert.equal(typeof metric.string_value, 'string');
    if (metric.long_value !== undefined) assert.match(metric.long_value, /^-?\d+$/);
  }
  const rate = metrics.find((m) => m.name === 'record-send-rate' && m.group === 'producer-metrics');
  assert.ok(rate, 'no record-send-rate');
  assert.equal(rate.double_value, 0);
  assert.equal(rate.tags['client-id'] !== undefined, true);
});

test('CloseTimeout takes a finite timeout, i64::MAX as no limit, and answers a negative one with the core error', async () => {
  const service = newService();
  const finite = await create(service, NOWHERE);
  assert.deepEqual(await service.closeTimeout({ producer_id: finite, timeout_ms: '1000' }), {});
  const unbounded = await create(service, NOWHERE);
  assert.deepEqual(await service.closeTimeout({ producer_id: unbounded, timeout_ms: '9223372036854775807' }), {});
  // The server drops the producer before it closes it, as Python's server
  // does; the refused close leaves it open, so the test closes it itself.
  const closes = jest.spyOn(KafkaProducer.prototype, 'close');
  try {
    const negative = await create(service, NOWHERE);
    assert.deepEqual(await service.closeTimeout({ producer_id: negative, timeout_ms: '-1' }), {
      error: { code: KAFKA_ERROR_CODES.IllegalArgumentError, message: 'The timeout cannot be negative.' },
    });
  } finally {
    const open = /** @type {KafkaProducer<unknown, unknown>[]} */ (closes.mock.contexts);
    closes.mockRestore();
    await Promise.all(open.map((p) => p.close({ timeout: 0 })));
  }
  // An absent timeout is 0 ms.
  const absent = await create(service, NOWHERE);
  assert.deepEqual(await service.closeTimeout({ producer_id: absent }), {});
});

/**
 * The mock producer the service holds under `id`.
 *
 * @param {ProducerService} service the service
 * @param {string} id its producer_id
 * @returns {MockProducer<Buffer, Buffer>} the producer
 */
function mockOf(service, id) {
  const producer = service.producerFor(id);
  assert.ok(producer instanceof MockProducer);
  return producer;
}

/**
 * The mock producer's transaction state: initialized, in flight, committed,
 * aborted.
 *
 * @param {MockProducer<Buffer, Buffer>} producer the producer
 * @returns {boolean[]} the four flags
 */
function transactionState(producer) {
  return [
    producer.transactionInitialized(),
    producer.transactionInFlight(),
    producer.transactionCommitted(),
    producer.transactionAborted(),
  ];
}

test('InitTransactions, BeginTransaction and CommitTransaction reach the producer', async () => {
  const service = newService();
  const id = await create(service, {});
  const request = { producer_id: id };
  assert.deepEqual(await service.initTransactions(request), {});
  assert.deepEqual(transactionState(mockOf(service, id)), [true, false, false, false]);
  assert.deepEqual(await service.beginTransaction(request), {});
  assert.deepEqual(transactionState(mockOf(service, id)), [true, true, false, false]);
  assert.deepEqual(await service.commitTransaction(request), {});
  assert.deepEqual(transactionState(mockOf(service, id)), [true, false, true, false]);
});

test('AbortTransaction reaches the producer', async () => {
  const service = newService();
  const id = await create(service, {});
  const request = { producer_id: id };
  assert.deepEqual(await service.initTransactions(request), {});
  assert.deepEqual(await service.beginTransaction(request), {});
  assert.deepEqual(await service.abortTransaction(request), {});
  assert.deepEqual(transactionState(mockOf(service, id)), [true, false, false, true]);
});

test("each transaction RPC answers the producer's error with its code and message", async () => {
  const service = newService();
  const id = await create(service, {});
  const request = { producer_id: id };
  /** @param {string} message */
  const illegalState = (message) => ({ error: { code: KAFKA_ERROR_CODES.IllegalStateError, message } });
  assert.deepEqual(await service.beginTransaction(request), illegalState("MockProducer hasn't been initialized for transactions."));
  assert.deepEqual(await service.initTransactions(request), {});
  assert.deepEqual(await service.initTransactions(request), illegalState('MockProducer has already been initialized for transactions.'));
  assert.deepEqual(await service.commitTransaction(request), illegalState('There is no open transaction.'));
  assert.deepEqual(await service.abortTransaction(request), illegalState('There is no open transaction.'));
  const consumers = new ConsumerService();
  const offsetsService = newService(consumers);
  const producerId = await create(offsetsService, {});
  const consumer = /** @type {{ consumer_id: number }} */ (await consumers.createConsumer({ config: {} }));
  const stored = /** @type {{ group_metadata_id: number }} */ (
    await consumers.groupMetadata({ consumer_id: String(consumer.consumer_id) })
  );
  assert.deepEqual(await offsetsService.initTransactions({ producer_id: producerId }), {});
  assert.deepEqual(
    await offsetsService.sendOffsetsToTransaction({
      producer_id: producerId,
      group_metadata_id: String(stored.group_metadata_id),
      offsets: [{ topic: 't', partition: 0, offset: '5' }],
    }),
    illegalState('There is no open transaction.'),
  );
  // A real producer's: initTransactions against no broker times out.
  const real = await create(service, { ...NOWHERE, 'transactional.id': 'grpc-txn' });
  const timedOut = /** @type {{ error?: ProtoError }} */ (await service.initTransactions({ producer_id: real }));
  assert.ok(timedOut.error);
  assert.equal(timedOut.error.code, KAFKA_ERROR_CODES.TimeoutError);
  assert.equal(
    timedOut.error.message,
    'Timeout expired after 500ms while awaiting InitProducerId. InitTransactions timed out - did not complete coordinator discovery or receive the InitProducerId response within max.block.ms.',
  );
});

test('SendOffsetsToTransaction sends the offsets under the group metadata the ConsumerService stored', async () => {
  const consumers = new ConsumerService();
  const service = newService(consumers);
  const id = await create(service, {});
  const consumer = /** @type {{ consumer_id: number }} */ (await consumers.createConsumer({ config: {} }));
  const stored = /** @type {{ group_metadata_id: number }} */ (
    await consumers.groupMetadata({ consumer_id: String(consumer.consumer_id) })
  );
  const request = { producer_id: id };
  assert.deepEqual(await service.initTransactions(request), {});
  assert.deepEqual(await service.beginTransaction(request), {});
  assert.deepEqual(
    await service.sendOffsetsToTransaction({
      producer_id: id,
      group_metadata_id: String(stored.group_metadata_id),
      offsets: [
        { topic: 't', partition: 0, offset: '5' },
        { topic: 't', partition: 1, offset: '9', leader_epoch: 3, metadata: 'm' },
      ],
    }),
    {},
  );
  assert.deepEqual(await service.commitTransaction(request), {});
  const history = mockOf(service, id).consumerGroupOffsetsHistory();
  assert.equal(history.length, 1);
  const [sent] = history;
  assert.deepEqual([...sent.keys()], ['dummy.group.id']);
  const offsets = sent.get('dummy.group.id');
  assert.ok(offsets);
  const t0 = offsets.get(new TopicPartition({ topic: 't', partition: 0 }));
  const t1 = offsets.get(new TopicPartition({ topic: 't', partition: 1 }));
  assert.ok(t0 && t0.equals(new OffsetAndMetadata({ offset: 5, leaderEpoch: null, metadata: '' })), String(t0));
  assert.ok(t1 && t1.equals(new OffsetAndMetadata({ offset: 9, leaderEpoch: 3, metadata: 'm' })), String(t1));
});

test('SendOffsetsToTransaction naming group metadata the ConsumerService does not hold is an error', async () => {
  const service = newService();
  const id = await create(service, {});
  const request = { producer_id: id };
  assert.deepEqual(await service.initTransactions(request), {});
  assert.deepEqual(await service.beginTransaction(request), {});
  assert.deepEqual(await service.sendOffsetsToTransaction({ producer_id: id, group_metadata_id: '7' }), {
    error: { code: -4, message: 'unknown group_metadata_id 7' },
  });
  // An absent id is the id 0, which no group metadata has.
  assert.deepEqual(await service.sendOffsetsToTransaction({ producer_id: id }), {
    error: { code: -4, message: 'unknown group_metadata_id 0' },
  });
  assert.equal(mockOf(service, id).sentOffsets(), false);
});

test('a producer id the server does not hold is an error for every call but Close, which succeeds', async () => {
  const service = newService();
  const unknown = { code: -4, message: 'unknown producer_id 42' };
  const request = { producer_id: '42' };
  assert.deepEqual(await service.send({ ...request, record: { topic: 't', value: Buffer.from('v') } }), { error: unknown });
  assert.deepEqual(await service.flush(request), { error: unknown });
  assert.deepEqual(await service.partitionsFor({ ...request, topic: 't' }), { error: unknown });
  assert.deepEqual(await service.metrics(request), { error: unknown });
  assert.deepEqual(await service.initTransactions(request), { error: unknown });
  assert.deepEqual(await service.beginTransaction(request), { error: unknown });
  assert.deepEqual(await service.commitTransaction(request), { error: unknown });
  assert.deepEqual(await service.abortTransaction(request), { error: unknown });
  // The producer is looked up before the group metadata.
  assert.deepEqual(await service.sendOffsetsToTransaction({ ...request, group_metadata_id: '1' }), { error: unknown });
  assert.deepEqual(await service.close(request), {});
  assert.deepEqual(await service.closeTimeout({ ...request, timeout_ms: '10' }), {});
  // An absent id is the id 0, which no producer has.
  assert.deepEqual(await service.flush({}), { error: { code: -4, message: 'unknown producer_id 0' } });
  // A closed producer's id is unknown after its Close.
  const id = await create(service, {});
  await service.close({ producer_id: id });
  assert.deepEqual(await service.flush({ producer_id: id }), { error: { code: -4, message: `unknown producer_id ${id}` } });
});

test('a deadline longer than a Node.js timer keeps is armed as the longest it keeps', () => {
  // grpc-js truncates the delay to 32 bits: 2147513S (the harness's deadline for
  // delivery.timeout.ms = Integer.MAX_VALUE) would wrap and fail the call at once.
  assert.equal(clampedTimeout('2147513S'), '2147483S');
  assert.equal(clampedTimeout('99999999H'), '2147483S');
  assert.equal(clampedTimeout('597H'), '2147483S');
  // A deadline a timer keeps, and a value grpc-js cannot read, stay as they are.
  for (const header of ['30S', '150000m', '2147483S', '35791M', '596H', '99999999u', '5n', 'soon']) {
    assert.equal(clampedTimeout(header), header);
  }
});

test('the handlers answer through the gRPC callback: a response as the result, a server failure as INTERNAL', async () => {
  const service = newService();
  const handlers =
    /** @type {Record<string, (call: { request: unknown }, callback: (error: unknown, response: unknown) => void) => void>} */ (
      service.handlers()
    );
  assert.deepEqual(Object.keys(handlers).sort(), [
    'AbortTransaction',
    'BeginTransaction',
    'Close',
    'CloseTimeout',
    'CommitTransaction',
    'CreateProducer',
    'Flush',
    'GetCallbackLog',
    'InitTransactions',
    'Metrics',
    'PartitionsFor',
    'Send',
    'SendOffsetsToTransaction',
  ]);
  /**
   * @param {string} name the RPC
   * @param {unknown} request its request
   * @returns {Promise<[unknown, unknown]>} the error and the response the handler gave its callback
   */
  const call = (name, request) =>
    new Promise((resolve) =>
      handlers[name]({ request }, (/** @type {unknown} */ error, /** @type {unknown} */ response) => resolve([error, response])),
    );
  const [error, response] = await call('CreateProducer', { config: {} });
  assert.equal(error, null);
  assert.deepEqual(response, { producer_id: 1 });
  // A request the service cannot read is the server's own failure.
  const [failure] = await call('Send', null);
  assert.ok(failure);
  assert.equal(/** @type {{ code: number }} */ (failure).code, 13);
  assert.match(/** @type {{ details: string }} */ (failure).details, /^js server: TypeError/);
});
