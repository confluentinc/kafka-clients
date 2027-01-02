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

// Use case: a platform team sets up a new application team with a script:
// its topics, a user with a password, permissions on everything whose name
// starts with the team's name, and a rate limit. The script can be run
// again without harm, and for two teams at once. The team's application then
// works with its own topics and groups, sees no others, is refused
// everywhere else, and cannot give itself more. Later the team is removed,
// its access first and its topics last: the running application is refused
// at its next call, nothing of the team is left, and the other team notices
// nothing. Two things surprise there, and Java's clients do the same. Once
// the topic has gone too, a producer that still runs reports a timeout after
// its delivery.timeout.ms, 2 minutes by default, and not the refusal. And a
// refused consumer cannot leave its group, so the group can be deleted only
// when its session is over, after 45 seconds by default. The brokers here
// store the password for SASL/SCRAM. This client signs in with SASL/PLAIN
// alone, so its applications use a PLAIN password that the brokers also have
// for the same users, and Java's console producer proves the stored one.

const assert = require('node:assert/strict');

const {
  ScramCredentialInfo,
  ScramMechanism,
  NewTopic,
  UserScramCredentialDeletion,
  UserScramCredentialUpsertion,
} = require('@confluentinc/kafka-javascript/admin');
const {
  AccessControlEntry,
  AccessControlEntryFilter,
  AclBinding,
  AclBindingFilter,
  AclOperation,
  AclPermissionType,
} = require('@confluentinc/kafka-javascript/common/acl');
const {
  ClusterAuthorizationError,
  GroupAuthorizationError,
  GroupNotEmptyError,
  ResourceNotFoundError,
  TimeoutError,
  TopicAuthorizationError,
  TopicExistsError,
} = require('@confluentinc/kafka-javascript/common/errors');
const {
  ClientQuotaAlteration,
  ClientQuotaEntity,
  ClientQuotaFilter,
  ClientQuotaFilterComponent,
} = require('@confluentinc/kafka-javascript/common/quota');
const { PatternType, ResourcePattern, ResourcePatternFilter, ResourceType } = require('@confluentinc/kafka-javascript/common/resource');
const { ProducerRecord } = require('@confluentinc/kafka-javascript/producer');
const { withTestServer } = require('../_test_server');
const {
  DEADLINE_MS,
  SKIP_CLUSTER,
  TIMEOUT,
  adminClient,
  failureOf,
  metricValue,
  pollUntil,
  sleep,
  stringConsumer,
  stringProducer,
  useCaseTests,
  withCluster,
} = require('./_use_cases');

/** @typedef {import('@confluentinc/kafka-javascript/admin').Admin} Admin */
/** @typedef {import('./_use_cases').OwnCluster} OwnCluster */
/** @typedef {{ user: string, topics: string[], password: string, bytesPerSecond: number }} Team */

useCaseTests('new team');
const it = SKIP_CLUSTER ? test.skip : test;

const PLAIN = 'org.apache.kafka.common.security.plain.PlainLoginModule required';
const SCRAM = 'org.apache.kafka.common.security.scram.ScramLoginModule required';
const SERVER_PROPERTIES = {
  'listener.name.sasl_plaintext.sasl.enabled.mechanisms': 'PLAIN,SCRAM-SHA-256',
  'listener.name.sasl_plaintext.scram-sha-256.sasl.jaas.config': `${SCRAM};`,
  'listener.name.sasl_plaintext.plain.sasl.jaas.config': `${PLAIN} username="admin" password="admin-secret" user_admin="admin-secret" user_payments="plain-secret" user_shipping="plain-secret";`,
  'authorizer.class.name': 'org.apache.kafka.metadata.authorizer.StandardAuthorizer',
  // The brokers are ANONYMOUS to each other, over PLAINTEXT.
  'super.users': 'User:admin;User:ANONYMOUS',
  // A rate limit holds after one second's worth of bytes, not ten.
  'quota.window.num': '2',
};

const SESSION_MS = 6000;
const SHORT_SESSIONS = {
  'group.consumer.min.session.timeout.ms': String(SESSION_MS),
  'group.consumer.session.timeout.ms': String(SESSION_MS),
  'group.consumer.min.heartbeat.interval.ms': '1000',
  'group.consumer.heartbeat.interval.ms': '1000',
};

/** @type {Team} */
const PAYMENTS = { user: 'payments', topics: ['payments.orders', 'payments.invoices'], password: 'stored-secret', bytesPerSecond: 20_000 };
/** @type {Team} */
const SHIPPING = { user: 'shipping', topics: ['shipping.parcels'], password: 'other-secret', bytesPerSecond: 50_000_000 };

/**
 * The keys of a client that signs in as `user`.
 *
 * @param {OwnCluster} cluster
 * @param {string} user
 */
function signIn(cluster, user) {
  return /** @type {const} */ ({
    'bootstrap.servers': cluster.listeners('SASL_PLAINTEXT'),
    'security.protocol': 'SASL_PLAINTEXT',
    'sasl.mechanism': 'PLAIN',
    'sasl.jaas.config': `${PLAIN} username="${user}" password="${user === 'admin' ? 'admin-secret' : 'plain-secret'}";`,
  });
}

/** @param {Team} team */
function quotaEntity({ user }) {
  return new ClientQuotaEntity(new Map([[ClientQuotaEntity.USER, user]]));
}

/**
 * Every permission of the team's user.
 *
 * @param {Team} team
 */
function permissionsOf({ user }) {
  return new AclBindingFilter({
    patternFilter: ResourcePatternFilter.ANY,
    entryFilter: new AccessControlEntryFilter({
      principal: `User:${user}`,
      host: null,
      operation: AclOperation.ANY,
      permissionType: AclPermissionType.ANY,
    }),
  });
}

/**
 * Sets the team up; every call says what to have, so that running it again
 * changes nothing.
 *
 * @param {Admin} admin
 * @param {Team} team
 */
async function setUp(admin, team) {
  const { user, topics, password, bytesPerSecond } = team;
  const created = admin.createTopics(topics.map((name) => new NewTopic({ name, numPartitions: 1, replicationFactor: 1 })));
  let existed = 0;
  for (const future of created.values().values()) {
    const error = await future.get().then(
      () => null,
      (/** @type {Error} */ e) => e.cause,
    );
    if (error instanceof TopicExistsError) existed++;
    else assert.equal(error, null);
  }
  const permissions = /** @type {const} */ ([
    [ResourceType.TOPIC, AclOperation.READ],
    [ResourceType.TOPIC, AclOperation.WRITE],
    [ResourceType.GROUP, AclOperation.READ],
    [ResourceType.TRANSACTIONAL_ID, AclOperation.WRITE],
  ]).map(
    ([resourceType, operation]) =>
      new AclBinding({
        pattern: new ResourcePattern({ resourceType, name: `${user}.`, patternType: PatternType.PREFIXED }),
        entry: new AccessControlEntry({ principal: `User:${user}`, host: '*', operation, permissionType: AclPermissionType.ALLOW }),
      }),
  );
  await admin.createAcls(permissions).all().get();
  const credentialInfo = new ScramCredentialInfo({ mechanism: ScramMechanism.SCRAM_SHA_256, iterations: 4096 });
  await admin
    .alterUserScramCredentials([new UserScramCredentialUpsertion({ user, credentialInfo, password })])
    .all()
    .get();
  const ops = ['producer_byte_rate', 'consumer_byte_rate'].map((key) => new ClientQuotaAlteration.Op({ key, value: bytesPerSecond }));
  await admin
    .alterClientQuotas([new ClientQuotaAlteration({ entity: quotaEntity(team), ops })])
    .all()
    .get();
  await until(
    admin,
    team,
    (left) => left.permissions === permissions.length && left.limits === 2 && left.password && left.topics === topics.length,
  );
  return { existed };
}

/**
 * What the cluster holds for the team.
 *
 * @param {Admin} admin
 * @param {Team} team
 */
async function heldFor(admin, team) {
  const permissions = await admin.describeAcls(permissionsOf(team)).values().get();
  const user = ClientQuotaFilterComponent.ofEntity({ entityType: ClientQuotaEntity.USER, entityName: team.user });
  const limits = await admin
    .describeClientQuotas(ClientQuotaFilter.contains([user]))
    .entities()
    .get();
  const passwords = await admin.describeUserScramCredentials().users().get();
  const names = await admin.listTopics().names().get();
  const groups = await admin.listGroups().all().get();
  return {
    permissions: permissions?.length,
    limits: limits?.get(quotaEntity(team))?.size ?? 0,
    password: passwords?.includes(team.user),
    topics: [...(names ?? [])].filter((name) => name.startsWith(`${team.user}.`)).length,
    groups: (groups ?? []).filter((group) => group.groupId()?.startsWith(`${team.user}.`)).length,
  };
}

/**
 * Waits until what the cluster holds for the team is as `wanted` says: a
 * broker shows a change a moment after the controller made it.
 *
 * @param {Admin} admin
 * @param {Team} team
 * @param {(held: Awaited<ReturnType<typeof heldFor>>) => boolean | undefined} wanted
 */
async function until(admin, team, wanted) {
  const deadline = Date.now() + 10_000;
  for (;;) {
    const held = await heldFor(admin, team);
    if (wanted(held)) return held;
    assert.ok(Date.now() < deadline, `after 10 s the cluster holds ${JSON.stringify(held)} for ${team.user}`);
    await sleep(50);
  }
}

/**
 * Takes the team's access away: its permissions, password and rate limit.
 * Returns the permissions it had.
 *
 * @param {Admin} admin
 * @param {Team} team
 */
async function takeAccess(admin, team) {
  const deleted = await admin
    .deleteAcls([permissionsOf(team)])
    .all()
    .get();
  await admin
    .alterUserScramCredentials([new UserScramCredentialDeletion({ user: team.user, mechanism: ScramMechanism.SCRAM_SHA_256 })])
    .all()
    .get();
  const ops = ['producer_byte_rate', 'consumer_byte_rate'].map((key) => new ClientQuotaAlteration.Op({ key, value: null }));
  await admin
    .alterClientQuotas([new ClientQuotaAlteration({ entity: quotaEntity(team), ops })])
    .all()
    .get();
  await until(admin, team, (held) => held.permissions === 0 && held.limits === 0 && !held.password);
  return deleted;
}

/**
 * Deletes `group` as soon as it is empty, and returns how often the brokers
 * refused because it was not.
 *
 * @param {Admin} admin
 * @param {string} group
 */
async function deleteGroup(admin, group) {
  const deadline = Date.now() + DEADLINE_MS;
  for (let refused = 0; ; refused++) {
    const error = await admin
      .deleteConsumerGroups([group])
      .all()
      .get()
      .then(
        () => null,
        (/** @type {Error} */ e) => e.cause,
      );
    if (error === null) return refused;
    assert.ok(error instanceof GroupNotEmptyError && Date.now() < deadline, `deleting ${group}: ${String(error)}`);
    await sleep(100);
  }
}

/**
 * Writes `count` records of 1 KB to `topic` and reads them back in a group
 * of the team.
 *
 * @param {OwnCluster} cluster
 * @param {Team} team
 * @param {string} topic
 * @param {number} count
 */
async function useTopic(cluster, team, topic, count) {
  const producer = stringProducer(signIn(cluster, team.user));
  const futures = [];
  for (let i = 0; i < count; i++) futures.push(await producer.send(new ProducerRecord({ topic, key: null, value: `${i}`.padEnd(1000) })));
  for (const future of futures) await future.get();
  const throttled = metricValue(producer, 'produce-throttle-time-max', 'producer-metrics');
  await producer.close();
  const consumer = stringConsumer({ ...cluster.appConfigs(`${team.user}.billing`), ...signIn(cluster, team.user) });
  await consumer.subscribe([topic]);
  let read = 0;
  await pollUntil(
    consumer,
    () => read >= count,
    () => void read++,
    `${count} records of ${topic}`,
  );
  await consumer.commitSync();
  await consumer.close();
  assert.equal(read, count);
  return { throttled };
}

it(
  "two teams are set up at once, and one of them again: each application works with its own topics and group and sees no others, everything else is refused, the slower team is held to its rate, and the stored password signs Java's producer in",
  () =>
    withCluster({ serverProperties: SERVER_PROPERTIES }, async (cluster) => {
      const admin = adminClient(signIn(cluster, 'admin'));
      assert.deepEqual(await Promise.all([setUp(admin, PAYMENTS), setUp(admin, SHIPPING)]), [{ existed: 0 }, { existed: 0 }]);
      assert.deepEqual(await setUp(admin, PAYMENTS), { existed: 2 }, 'the script again');
      assert.deepEqual(await heldFor(admin, PAYMENTS), { permissions: 4, limits: 2, password: true, topics: 2, groups: 0 });

      const [slow, fast] = await Promise.all([
        useTopic(cluster, PAYMENTS, 'payments.orders', 60),
        useTopic(cluster, SHIPPING, 'shipping.parcels', 60),
      ]);
      console.log(`longest wait the brokers asked for: payments ${slow.throttled} ms, shipping ${fast.throttled} ms`);
      assert.ok(Number(slow.throttled) > 0, '60 KB is over the limit of 20 KB a second');
      assert.equal(fast.throttled, 0);

      const app = adminClient(signIn(cluster, 'payments'));
      assert.deepEqual([...((await app.listTopics().names().get()) ?? [])].sort(), ['payments.invoices', 'payments.orders']);
      const groups = await app.listGroups().all().get();
      assert.deepEqual(
        groups?.map((group) => group.groupId()),
        ['payments.billing'],
      );
      const producer = stringProducer(signIn(cluster, 'payments'));
      const elsewhere = await producer.send(new ProducerRecord({ topic: 'shipping.parcels', key: null, value: 'x' }));
      assert.ok((await failureOf(elsewhere)) instanceof TopicAuthorizationError);
      await producer.close();
      const nosy = stringConsumer({ ...cluster.appConfigs('payments.nosy'), ...signIn(cluster, 'payments') });
      await nosy.subscribe(['shipping.parcels']);
      await assert.rejects(async () => {
        for (const deadline = Date.now() + DEADLINE_MS; Date.now() < deadline;) await nosy.poll(200);
      }, TopicAuthorizationError);
      await nosy.close();
      const wrongGroup = stringConsumer({ ...cluster.appConfigs('shipping.billing'), ...signIn(cluster, 'payments') });
      await wrongGroup.subscribe(['payments.orders']);
      await assert.rejects(async () => {
        for (const deadline = Date.now() + DEADLINE_MS; Date.now() < deadline;) await wrongGroup.poll(200);
      }, GroupAuthorizationError);
      await wrongGroup.close();
      const more = new AclBinding({
        pattern: new ResourcePattern({ resourceType: ResourceType.TOPIC, name: 'shipping.', patternType: PatternType.PREFIXED }),
        entry: new AccessControlEntry({
          principal: 'User:payments',
          host: '*',
          operation: AclOperation.READ,
          permissionType: AclPermissionType.ALLOW,
        }),
      });
      assert.ok((await failureOf(app.createAcls([more]).all())) instanceof ClusterAuthorizationError);
      assert.ok((await failureOf(app.deleteTopics(['shipping.parcels']).all())) instanceof TopicAuthorizationError);

      const written = await withTestServer((server) =>
        server.runTool(
          'org.apache.kafka.tools.ConsoleProducer',
          [
            ...['--bootstrap-server', cluster.listeners('SASL_PLAINTEXT'), '--topic', 'payments.invoices'],
            ...['--command-property', 'security.protocol=SASL_PLAINTEXT', '--command-property', 'sasl.mechanism=SCRAM-SHA-256'],
            ...['--command-property', `sasl.jaas.config=${SCRAM} username="payments" password="${PAYMENTS.password}";`],
          ],
          { stdin: Buffer.from('from Java\n') },
        ),
      );
      assert.equal(written.exit_code, 0, `ConsoleProducer: ${written.stderr.toString()}`);
      const reader = stringConsumer({ ...cluster.appConfigs('payments.reader'), ...signIn(cluster, 'payments') });
      await reader.subscribe(['payments.invoices']);
      /** @type {string[]} */
      const read = [];
      await pollUntil(
        reader,
        () => read.length > 0,
        (record) => void read.push(String(record.value)),
        "the Java producer's record",
      );
      assert.deepEqual(read, ['from Java']);
      await reader.close();
    }),
  TIMEOUT,
);

it(
  "a team is removed while its application runs: the application's next calls are refused, a send after the topic has gone fails at its time limit, nothing of the team is left, and the other team works on",
  () =>
    withCluster({ serverProperties: { ...SERVER_PROPERTIES, ...SHORT_SESSIONS } }, async (cluster) => {
      const admin = adminClient(signIn(cluster, 'admin'));
      await Promise.all([setUp(admin, PAYMENTS), setUp(admin, SHIPPING)]);
      const limits = /** @type {const} */ ({ 'max.block.ms': 5000, 'delivery.timeout.ms': 5000, 'request.timeout.ms': 3000 });
      const producer = stringProducer({ ...signIn(cluster, 'payments'), ...limits });
      const order = () => producer.send(new ProducerRecord({ topic: 'payments.orders', key: null, value: 'order' }));
      await (await order()).get();
      const consumer = stringConsumer({ ...cluster.appConfigs('payments.billing'), ...signIn(cluster, 'payments') });
      await consumer.subscribe(['payments.orders']);
      let read = 0;
      await pollUntil(
        consumer,
        () => read >= 1,
        () => void read++,
        'the first order',
      );
      await consumer.commitSync();

      assert.equal((await takeAccess(admin, PAYMENTS))?.length, 4, 'the permissions it had');
      let sent = Date.now();
      assert.ok((await failureOf(await order())) instanceof TopicAuthorizationError);
      const refusedMs = Date.now() - sent;
      await assert.rejects(consumer.commitSync(), GroupAuthorizationError);
      await consumer.close().catch(() => {});
      const closed = Date.now();
      assert.ok((await deleteGroup(admin, 'payments.billing')) > 0, 'the closed consumer could not leave the group');
      const groupMs = Date.now() - closed;
      console.log(`its group could be deleted ${groupMs} ms after the consumer had closed; its session is ${SESSION_MS} ms`);
      assert.ok(groupMs < SESSION_MS + 3000, `the group was in use for ${groupMs} ms`);

      await admin.deleteTopics(PAYMENTS.topics).all().get();
      // A broker that has not heard of the deletion yet still refuses a send.
      await until(admin, PAYMENTS, (held) => held.topics === 0);
      sent = Date.now();
      assert.ok((await failureOf(await order())) instanceof TimeoutError);
      const lateMs = Date.now() - sent;
      console.log(
        `a send without permission was refused after ${refusedMs} ms; once the topic had gone too it timed out after ${lateMs} ms`,
      );
      assert.ok(refusedMs < 3000 && lateMs >= 4900, 'one is refused at once, the other waits for delivery.timeout.ms');
      await producer.close();

      const left = await until(admin, PAYMENTS, (held) => held.topics === 0 && held.groups === 0);
      assert.deepEqual(left, { permissions: 0, limits: 0, password: false, topics: 0, groups: 0 });
      const described = admin.describeUserScramCredentials(['payments']).description('payments');
      assert.ok((await failureOf(described)) instanceof ResourceNotFoundError);

      await useTopic(cluster, SHIPPING, 'shipping.parcels', 5);
      assert.deepEqual(await heldFor(admin, SHIPPING), { permissions: 4, limits: 2, password: true, topics: 1, groups: 1 });
    }),
  TIMEOUT,
);
