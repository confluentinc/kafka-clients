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

// The ConsumerService of the gRPC conformance server (grpc-server/), called
// in-process, as dotnet/tests/Confluent.Kafka.GrpcServer.UnitTests's
// ConsumerServiceTests calls its server's: the requests are the plain objects
// @grpc/proto-loader hands the handlers (snake_case fields, int64s as decimal
// strings, an unset field absent), and the consumers are mocks, so no broker
// is needed. Each of .NET's cases is here once, as this server has one
// consumer flavour, with its assertions checked against this client.

const assert = require('node:assert/strict');

const { ConsumerService } = require('../../grpc-server/grpc_consumer');
const t = require('../../grpc-server/grpc_consumer_translate');
const { kafkaErrorToProto } = require('../../grpc-server/grpc_translate');
const { IllegalArgumentError } = require('@confluentinc/kafka-javascript');
const { TopicPartition, TopicPartitionMap } = require('@confluentinc/kafka-javascript/common');
const {
  CloseOptions,
  ConsumerGroupMetadata,
  ConsumerRecord,
  KafkaConsumer,
  MockConsumer,
  NoOffsetForPartitionError,
  OffsetOutOfRangeError,
} = require('@confluentinc/kafka-javascript/consumer');

const { GroupMembershipOperation } = CloseOptions;

// The FFI ids of Java's IllegalArgumentException and IllegalStateException.
const ILLEGAL_ARGUMENT = -3;
const ILLEGAL_STATE = -4;

/** @type {ConsumerService[]} */
const services = [];

/**
 * A new service, its consumers closed after the test.
 *
 * @returns {ConsumerService} the service
 */
function newService() {
  const service = new ConsumerService();
  services.push(service);
  return service;
}

afterEach(async () => {
  await Promise.all(services.splice(0).map((s) => s.closeAll(0)));
});

/**
 * A mock consumer's id.
 *
 * @param {ConsumerService} service the service
 * @returns {Promise<string>} the id
 */
async function createMock(service) {
  const response = await service.createConsumer({ config: {} });
  assert.equal(response.error, undefined);
  return String(response.consumer_id);
}

/**
 * The mock under `id`.
 *
 * @param {ConsumerService} service the service
 * @param {string} id the consumer id
 * @returns {MockConsumer<Buffer, Buffer>} the mock
 */
function mockOf(service, id) {
  const consumer = service.consumerFor(id);
  assert.ok(consumer instanceof MockConsumer);
  return consumer;
}

/**
 * Subscribe `id` to `t` with a listener.
 *
 * @param {ConsumerService} service the service
 * @param {string} id the consumer id
 * @returns {Promise<void>}
 */
async function subscribeWithListener(service, id) {
  const response = await service.subscribe({ consumer_id: id, topics: ['t'], with_listener: true });
  assert.equal(response.error, undefined);
}

/**
 * Partitions of `t`.
 *
 * @param {number[]} partitions the partition numbers
 * @returns {TopicPartition[]} the partitions
 */
function partitionsOf(...partitions) {
  return partitions.map((partition) => new TopicPartition({ topic: 't', partition }));
}

/**
 * The consumer's callback log.
 *
 * @param {ConsumerService} service the service
 * @param {string} id the consumer id
 * @returns {Promise<Array<Record<string, any>>>} its entries
 */
async function logOf(service, id) {
  return (await service.getCallbackLog({ consumer_id: id })).entries;
}

test('Subscribe with a pattern subscribes with it, with or without a listener, and topics after it are refused', async () => {
  for (const withListener of [false, true]) {
    const service = newService();
    const id = await createMock(service);

    const response = await service.subscribe({ consumer_id: id, pattern: 'a.*', with_listener: withListener });
    const subscription = await service.subscription({ consumer_id: id });
    const refused = await service.subscribe({ consumer_id: id, topics: ['a'] });

    assert.equal(response.error, undefined);
    assert.deepEqual(subscription.topics.values, []);
    assert.equal(refused.error.code, ILLEGAL_STATE);
    assert.equal(refused.error.message, 'Subscription to topics, partitions and pattern are mutually exclusive');
  }
});

test('a timed lookup with a timeout calls the timed overload, whose negative timeout the core refuses', async () => {
  // Every timed form goes to the FFI's ms(), which refuses a negative timeout
  // with the core's message, where .NET's binding checks poll's, commitSync's
  // and position's sign itself with Java's "Invalid negative timeout -1".
  const partition = { topic: 't', partition: 0 };
  const service = newService();
  const id = await createMock(service);
  const calls = {
    CommitSync: () => service.commitSync({ consumer_id: id, timeout_ms: '-1' }),
    CommitSyncOffsets: () => service.commitSync({ consumer_id: id, timeout_ms: '-1', offsets: [{ partition, offset: { offset: '5' } }] }),
    Committed: () => service.committed({ consumer_id: id, timeout_ms: '-1', partitions: [partition] }),
    Position: () => service.position({ consumer_id: id, timeout_ms: '-1', partition }),
    BeginningOffsets: () => service.beginningOffsets({ consumer_id: id, timeout_ms: '-1', partitions: [partition] }),
    EndOffsets: () => service.endOffsets({ consumer_id: id, timeout_ms: '-1', partitions: [partition] }),
    OffsetsForTimes: () => service.offsetsForTimes({ consumer_id: id, timeout_ms: '-1', timestamps: [{ partition, timestamp: '0' }] }),
  };
  for (const [rpc, call] of Object.entries(calls)) {
    const { error } = await call();
    assert.deepEqual(
      error && { code: error.code, message: error.message },
      { code: ILLEGAL_ARGUMENT, message: 'Timeout must not be negative' },
      rpc,
    );
  }
});

test('GroupMetadata stores each answer under the next id and returns its fields', async () => {
  const service = newService();
  const id = await createMock(service);

  const first = await service.groupMetadata({ consumer_id: id });
  const second = await service.groupMetadata({ consumer_id: id });

  assert.equal(first.error, undefined);
  assert.equal(first.group_metadata_id, 1);
  assert.equal(second.group_metadata_id, 2);
  assert.deepEqual(first.group_metadata, { group_id: 'dummy.group.id', generation_id: 1, member_id: '1' });
  const stored = service.groupMetadataFor(first.group_metadata_id);
  assert.ok(stored instanceof ConsumerGroupMetadata);
  assert.equal(stored.groupId(), 'dummy.group.id');
  assert.notEqual(service.groupMetadataFor(second.group_metadata_id), undefined);
});

test('GroupMetadata on an unknown consumer is the unknown-consumer error', async () => {
  const response = await newService().groupMetadata({ consumer_id: '9' });

  assert.equal(response.group_metadata_id, undefined);
  assert.deepEqual(response.error, { code: ILLEGAL_STATE, message: 'unknown consumer_id 9' });
});

test('ReleaseGroupMetadata drops the stored metadata and ignores an unknown id', async () => {
  const service = newService();
  const id = await createMock(service);
  const stored = await service.groupMetadata({ consumer_id: id });

  const released = await service.releaseGroupMetadata({ group_metadata_id: String(stored.group_metadata_id) });
  const unknown = await service.releaseGroupMetadata({ group_metadata_id: '99' });

  assert.deepEqual(released, {});
  assert.deepEqual(unknown, {});
  assert.equal(service.groupMetadataFor(stored.group_metadata_id), undefined);
});

/**
 * Assign `t-0` to `id`.
 *
 * @param {ConsumerService} service the service
 * @param {string} id the consumer id
 * @returns {Promise<{topic: string, partition: number}>} the proto partition
 */
async function assignTopicPartition(service, id) {
  const partition = { topic: 't', partition: 0 };
  assert.deepEqual(await service.assign({ consumer_id: id, partitions: [partition] }), {});
  return partition;
}

test('CurrentLag with an end offset is the mock lag', async () => {
  const service = newService();
  const id = await createMock(service);
  const partition = await assignTopicPartition(service, id);
  const mock = mockOf(service, id);
  mock.updateBeginningOffsets(new TopicPartitionMap().set(partitionsOf(0)[0], 0n));
  mock.updateEndOffsets(new TopicPartitionMap().set(partitionsOf(0)[0], 10n));

  const response = await service.currentLag({ consumer_id: id, partition });

  assert.deepEqual(response, { lag: '10' });
});

test('CurrentLag without an end offset is a present zero', async () => {
  const service = newService();
  const id = await createMock(service);
  const partition = await assignTopicPartition(service, id);

  assert.deepEqual(await service.currentLag({ consumer_id: id, partition }), { lag: '0' });
});

test('CurrentLag on an unknown consumer is the unknown-consumer error, with no lag', async () => {
  const response = await newService().currentLag({ consumer_id: '9', partition: { topic: 't' } });

  assert.deepEqual(response, { error: { code: ILLEGAL_STATE, message: 'unknown consumer_id 9' } });
});

/**
 * A consumer in the service's map whose close records how it was called.
 *
 * @param {ConsumerService} service the service
 * @param {string} id the mock's id, replaced by the scripted consumer's calls
 * @returns {string[]} the calls
 */
function scriptClose(service, id) {
  const mock = mockOf(service, id);
  /** @type {string[]} */
  const calls = [];
  const close = mock.close.bind(mock);
  /** @type {any} */ (mock).close = (/** @type {any[]} */ ...args) => {
    calls.push(args.length === 0 ? 'close()' : `close(${String(args[0].option.groupMembershipOperation())}, ${args[0].option.timeout()})`);
    return Reflect.apply(close, mock, args);
  };
  return calls;
}

test('Close with an operation calls close with the options', async () => {
  const service = newService();
  const id = await createMock(service);
  const calls = scriptClose(service, id);

  const response = await service.close({ consumer_id: id, group_membership_operation: 'LEAVE_GROUP', close_timeout_ms: '500' });

  assert.deepEqual(response, {});
  assert.deepEqual(calls, ['close(LEAVE_GROUP, 500)']);
});

test('Close with a lone timeout calls the no-argument close and lets go of the consumer', async () => {
  const service = newService();
  const id = await createMock(service);
  const calls = scriptClose(service, id);

  const response = await service.close({ consumer_id: id, close_timeout_ms: '500' });
  const after = await service.assignment({ consumer_id: id });

  assert.deepEqual(response, {});
  assert.deepEqual(calls, ['close()']);
  assert.equal(after.error.message, `unknown consumer_id ${id}`);
});

test('Close with an unknown operation escapes the handler and leaves the consumer open', async () => {
  const service = newService();
  const id = await createMock(service);

  await assert.rejects(
    service.close({ consumer_id: id, group_membership_operation: 'LEAVE' }),
    (e) =>
      e instanceof IllegalArgumentError &&
      e.message === 'No enum constant org.apache.kafka.clients.consumer.CloseOptions.GroupMembershipOperation.LEAVE',
  );
  const after = await service.assignment({ consumer_id: id });

  assert.equal(after.error, undefined);
  assert.equal(mockOf(service, id).closed(), false);
});

test('closeOptionsFromProto names the operation and takes a present timeout', () => {
  for (const name of ['LEAVE_GROUP', 'REMAIN_IN_GROUP', 'DEFAULT']) {
    const timed = /** @type {CloseOptions} */ (t.closeOptionsFromProto({ group_membership_operation: name, close_timeout_ms: '500' }));
    const untimed = /** @type {CloseOptions} */ (t.closeOptionsFromProto({ group_membership_operation: name }));

    assert.ok(timed instanceof CloseOptions);
    assert.equal(timed.groupMembershipOperation(), GroupMembershipOperation.valueOf(name));
    assert.equal(timed.timeout(), 500);
    assert.equal(untimed.groupMembershipOperation(), GroupMembershipOperation.valueOf(name));
    assert.equal(untimed.timeout(), null);
  }
});

test('closeOptionsFromProto without an operation is no options', () => {
  assert.equal(t.closeOptionsFromProto({ close_timeout_ms: '500' }), null);
});

test('closeOptionsFromProto with an unknown operation throws the lookup failure', () => {
  assert.throws(
    () => t.closeOptionsFromProto({ group_membership_operation: 'LEAVE' }),
    (e) =>
      e instanceof IllegalArgumentError &&
      e.message === 'No enum constant org.apache.kafka.clients.consumer.CloseOptions.GroupMembershipOperation.LEAVE',
  );
});

/**
 * A SetListenerAction request with one on_assigned script.
 *
 * @param {string} id the consumer id
 * @param {Record<string, unknown>} script the script's fields
 * @returns {Record<string, unknown>} the request
 */
function onAssigned(id, script) {
  return { consumer_id: id, on_assigned: script };
}

test('SetListenerAction runs its script from inside the listener', async () => {
  const service = newService();
  const id = await createMock(service);
  const set = await service.setListenerAction(
    onAssigned(id, { trigger: 1, steps: [{ kind: 1 }, { kind: 8, message: 'boom' }, { kind: 1 }] }),
  );
  await subscribeWithListener(service, id);

  // The mock calls its listener directly, as Java's does, so the FAIL step's
  // error comes out of rebalance() as itself.
  await assert.rejects(mockOf(service, id).rebalance(partitionsOf(1, 0)), (e) => e instanceof IllegalArgumentError && e.message === 'boom');

  assert.deepEqual(set, {});
  const log = await logOf(service, id);
  assert.equal(log.length, 3);
  assert.equal(log[0].kind, 'assigned');
  assert.deepEqual([log[1].kind, log[1].method, log[1].step], ['listener_action', 'assigned', 'ASSIGNMENT']);
  assert.deepEqual(
    log[1].result_partitions.map((/** @type {{partition: number}} */ p) => p.partition),
    [0, 1],
  );
  assert.deepEqual([log[2].step, log[2].error, log[2].error_code], ['FAIL', 'boom', ILLEGAL_ARGUMENT]);
});

test('SetListenerAction with FIRST_N_CALLS runs only the first invocations', async () => {
  const service = newService();
  const id = await createMock(service);
  await service.setListenerAction(onAssigned(id, { trigger: 2, first_n_calls: 1, steps: [{ kind: 1 }] }));
  await subscribeWithListener(service, id);
  const mock = mockOf(service, id);
  await mock.rebalance(partitionsOf(0));
  await mock.rebalance(partitionsOf(1));

  const log = await logOf(service, id);
  assert.equal(log.filter((e) => e.kind === 'listener_action').length, 1);
});

test('SetListenerAction with an unspecified trigger is an IllegalArgumentError', async () => {
  const service = newService();
  const id = await createMock(service);

  const response = await service.setListenerAction({ consumer_id: id, on_revoked: {} });

  assert.deepEqual([response.error.code, response.error.message], [ILLEGAL_ARGUMENT, 'unknown listener trigger 0']);
});

test('SetListenerAction on an unknown consumer is the unknown-consumer error', async () => {
  const response = await newService().setListenerAction({ consumer_id: '99' });

  assert.deepEqual(response.error, { code: ILLEGAL_STATE, message: 'unknown consumer_id 99' });
});

test('SetListenerAction with no script clears a pending one', async () => {
  const service = newService();
  const id = await createMock(service);
  await service.setListenerAction(onAssigned(id, { trigger: 1, steps: [{ kind: 1 }] }));
  await service.setListenerAction({ consumer_id: id });
  await subscribeWithListener(service, id);
  await mockOf(service, id).rebalance(partitionsOf(0));

  const log = await logOf(service, id);
  assert.equal(log.length, 1);
  assert.equal(log[0].kind, 'assigned');
});

test('SetListenerAction: COMMIT_SYNC_POSITION with no position read logs the IllegalStateError', async () => {
  const service = newService();
  const id = await createMock(service);
  await service.setListenerAction(onAssigned(id, { trigger: 1, steps: [{ kind: 7, partition: { topic: 't', partition: 0 } }] }));
  await subscribeWithListener(service, id);
  await mockOf(service, id).rebalance(partitionsOf(0));

  const log = await logOf(service, id);
  assert.equal(log.length, 2);
  assert.equal(log[1].step, 'COMMIT_SYNC_POSITION');
  assert.deepEqual([log[1].error_code, log[1].error], [ILLEGAL_STATE, 'no position was read for t-0 before COMMIT_SYNC_POSITION']);
  assert.equal(log[1].error_detail.code, ILLEGAL_STATE);
  assert.deepEqual(log[1].offsets, {});
});

test('the request helpers: a timeout, a pattern subscription, close options and the lag', () => {
  // python/test/unit/test_grpc_admin_translate.py test_consumer_request_helpers.
  assert.equal(t.consumerTimeout({}), undefined);
  assert.equal(t.consumerTimeout({ timeout_ms: '1500' }), 1500);
  assert.deepEqual(t.withTimeout({}, { partition: 1 }), { partition: 1 });
  assert.deepEqual(t.withTimeout({ timeout_ms: '1500' }, { partition: 1 }), { partition: 1, timeout: 1500 });
  const pattern = /** @type {any} */ (t.subscribeOptions({ pattern: 't.*' }, null));
  assert.deepEqual(Object.keys(pattern), ['pattern']);
  assert.equal(pattern.pattern.pattern(), 't.*');
  const listener = {};
  assert.deepEqual(t.subscribeOptions({ topics: ['a', 'b'] }, listener), { topics: ['a', 'b'], callback: listener });
  assert.equal(t.closeOptionsFromProto({ consumer_id: '1' }), null);
  const options = /** @type {CloseOptions} */ (
    t.closeOptionsFromProto({ consumer_id: '1', group_membership_operation: 'REMAIN_IN_GROUP', close_timeout_ms: '2500' })
  );
  assert.equal(options.groupMembershipOperation().name(), 'REMAIN_IN_GROUP');
  assert.equal(options.timeout(), 2500);
  assert.deepEqual(t.currentLagResponse(null), {});
  assert.deepEqual(t.currentLagResponse(0n), { lag: '0' });
});

test('a duration past what a number holds exactly is no limit, and a negative one stays negative', () => {
  assert.equal(t.durationOfMs('9223372036854775807'), Infinity);
  assert.equal(t.durationOfMs('-9223372036854775808'), -Number.MAX_SAFE_INTEGER);
  assert.equal(t.durationOfMs('-1'), -1);
  assert.equal(t.durationOfMs(undefined), 0);
});

test('Poll answers each record in its proto form: bytes, nulls, headers and sizes', async () => {
  const service = newService();
  const id = await createMock(service);
  await assignTopicPartition(service, id);
  const mock = mockOf(service, id);
  mock.updateBeginningOffsets(new TopicPartitionMap().set(partitionsOf(0)[0], 0n));
  mock.addRecord(new ConsumerRecord({ topic: 't', partition: 0, offset: 0n, key: Buffer.from('k'), value: Buffer.from('v') }));
  mock.addRecord(new ConsumerRecord({ topic: 't', partition: 0, offset: 1n, key: null, value: null }));

  const response = await service.poll({ consumer_id: id, timeout_ms: '0' });

  assert.equal(response.error, undefined);
  const [first, second] = response.records.records;
  assert.deepEqual(
    { ...first, key: Buffer.from(first.key).toString(), value: Buffer.from(first.value).toString() },
    {
      topic: 't',
      partition: 0,
      offset: '0',
      timestamp: '-1',
      timestamp_type: -1,
      headers: [],
      // Java's ConsumerRecord(topic, partition, offset, key, value) sets no
      // sizes, NULL_SIZE.
      serialized_key_size: -1,
      serialized_value_size: -1,
      key: 'k',
      value: 'v',
    },
  );
  assert.equal(second.offset, '1');
  assert.equal('key' in second, false);
  assert.equal('value' in second, false);
});

test('CommitAsync with a callback logs the commit, and one with offsets and no callback commits them', async () => {
  const service = newService();
  const id = await createMock(service);
  await assignTopicPartition(service, id);
  const offsets = [{ partition: { topic: 't', partition: 0 }, offset: { offset: '3' } }];

  assert.deepEqual(await service.commitAsync({ consumer_id: id, offsets, with_callback: true }), {});
  assert.deepEqual(
    await service.commitAsync({ consumer_id: id, offsets: [{ partition: { topic: 't', partition: 0 }, offset: { offset: '4' } }] }),
    {},
  );
  const committed = await service.committed({ consumer_id: id, partitions: [{ topic: 't', partition: 0 }] });

  // The mock runs the callback inside commitAsync, as Java's mock does.
  const log = await logOf(service, id);
  assert.deepEqual(log, [{ kind: 'commit', partitions: [{ topic: 't', partition: 0 }], offsets: { 't-0': '3' }, error: '' }]);
  assert.deepEqual(committed.offsets.entries, [{ partition: { topic: 't', partition: 0 }, offset: { offset: '4', metadata: '' } }]);
});

test('a proto KafkaError carries the consumer errors payloads, sorted', () => {
  const tp = (/** @type {number} */ partition) => new TopicPartition({ topic: 't', partition });
  const noOffset = /** @type {any} */ (kafkaErrorToProto(new NoOffsetForPartitionError({ partitions: [tp(1), tp(0)] })));
  assert.deepEqual(noOffset.partitions, [
    { topic: 't', partition: 0 },
    { topic: 't', partition: 1 },
  ]);
  const outOfRange = /** @type {any} */ (
    kafkaErrorToProto(
      new OffsetOutOfRangeError({
        message: 'out of range',
        offsetOutOfRangePartitions: new TopicPartitionMap().set(tp(2), 7n).set(tp(0), 5n),
      }),
    )
  );
  assert.deepEqual(outOfRange.offset_out_of_range_partitions, [
    { partition: { topic: 't', partition: 0 }, offset: '5' },
    { partition: { topic: 't', partition: 2 }, offset: '7' },
  ]);
});

test('a consumer id the server does not hold is an error for every call but Close, Wakeup and the log', async () => {
  const service = newService();
  const answered = ['Close', 'Wakeup', 'GetCallbackLog', 'ReleaseGroupMetadata', 'CreateConsumer'];
  for (const [rpc, method] of Object.entries(ConsumerService.RPCS)) {
    if (answered.includes(rpc)) continue;
    const response = await /** @type {any} */ (service)[method]({ consumer_id: '7' });
    assert.deepEqual(response.error, { code: ILLEGAL_STATE, message: 'unknown consumer_id 7' }, rpc);
  }
  assert.deepEqual(await service.close({ consumer_id: '7' }), {});
  assert.deepEqual(await service.wakeup({ consumer_id: '7' }), {});
  assert.deepEqual(await service.getCallbackLog({ consumer_id: '7' }), { entries: [] });
});

test('CreateConsumer with a config the core refuses answers consumer_id 0 and the core error, and a real one is a KafkaConsumer', async () => {
  const service = newService();
  const refused = await service.createConsumer({ config: { 'bootstrap.servers': '127.0.0.1:9', 'group.protocol': 'classic' } });
  assert.equal(refused.consumer_id, 0);
  assert.equal(typeof (/** @type {any} */ (refused.error).code), 'number');
  const created = await service.createConsumer({
    config: { 'bootstrap.servers': '127.0.0.1:9', 'group.protocol': 'consumer', 'group.id': 'g' },
  });
  assert.equal(created.error, undefined);
  assert.ok(service.consumerFor(String(created.consumer_id)) instanceof KafkaConsumer);
});

test('the handlers answer through the gRPC callback: a response as the result, a server failure as INTERNAL', async () => {
  const handlers = newService().handlers();
  assert.deepEqual(Object.keys(handlers).sort(), Object.keys(ConsumerService.RPCS).sort());
  assert.equal(Object.keys(handlers).length, 30);
  const answer = await new Promise((resolve) =>
    handlers.Wakeup({ request: { consumer_id: '1' } }, (/** @type {unknown} */ err, /** @type {unknown} */ response) =>
      resolve({ err, response }),
    ),
  );
  assert.deepEqual(answer, { err: null, response: {} });
  const service = newService();
  const id = await createMock(service);
  const failure = await new Promise((resolve) =>
    service
      .handlers()
      .Close({ request: { consumer_id: id, group_membership_operation: 'LEAVE' } }, (/** @type {any} */ err) => resolve(err)),
  );
  assert.equal(/** @type {any} */ (failure).code, 13);
});
