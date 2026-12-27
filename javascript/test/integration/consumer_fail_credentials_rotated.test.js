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

// Failure: the application's password changes while it runs, as when an
// API key is rotated. Here a cluster of the test's own signs clients in
// with SASL/PLAIN, the one mechanism this client implements; the brokers
// check PLAIN passwords against a fixed list, so the test server's mock
// injector makes them check the application's against a new one, as a
// credential store would. The running application signs in only when it
// connects, so it reads and commits on over the connections it has; an
// instance started with the old password fails with SaslAuthenticationError,
// and one with the new password goes on from the commit. Where the brokers
// make clients sign in again every so often (connections.max.reauth.ms),
// the application does so without a hitch while its password holds, and
// its next poll or commit rejects with SaslAuthenticationError within that
// time once the password changes. Records it read and could not commit come
// again after the restart, as after any failed commit. A commit whose own
// request meets the refused sign-in waits out its timeout instead, as Java's
// does, and the next poll reports the refusal: the application commits with
// a short timeout.

const assert = require('node:assert/strict');

const { SaslAuthenticationError, TimeoutError } = require('@confluentinc/kafka-javascript/common/errors');
const { CloseOptions, KafkaConsumer } = require('@confluentinc/kafka-javascript/consumer');
const { withTestServer } = require('../_test_server');
const {
  DEADLINE_MS,
  SKIP,
  SKIP_CLUSTER,
  TIMEOUT,
  committedOffset,
  freshName,
  newTopic,
  pollUntil,
  produce,
  sleep,
  stringConsumer,
  tp,
  useCaseTests,
  values,
  withCluster,
} = require('./_use_cases');

/** @typedef {import('@confluentinc/kafka-javascript/consumer').ConsumerConfigs} ConsumerConfigs */
/** @typedef {import('@confluentinc/kafka-javascript/consumer').KafkaConsumer<string, string>} Consumer */
/** @typedef {{ listeners: (protocol: 'SASL_PLAINTEXT') => string }} Listeners */

useCaseTests('credentials rotated');
if (SKIP_CLUSTER && !SKIP) console.log(`skipping the credentials rotated use-case tests: ${SKIP_CLUSTER}`);
const it = SKIP_CLUSTER ? test.skip : test;

const USER = 'app';
const REFUSED = 'Authentication failed: Invalid username or password';
// The application's commit timeout where its sign-in may be refused.
const COMMIT_TIMEOUT_MS = 5000;

/**
 * The cluster's settings: the SASL_PLAINTEXT listener's PLAIN users, USER
 * with its first password among them.
 *
 * @param {Record<string, string>} [extra]
 */
function serverProperties(extra = {}) {
  return {
    'listener.name.sasl_plaintext.plain.sasl.jaas.config': `org.apache.kafka.common.security.plain.PlainLoginModule required username="admin" password="admin-secret" user_admin="admin-secret" user_${USER}="old-secret";`,
    ...extra,
  };
}

/**
 * An interceptor for the brokers of the test server: PLAIN accepts USER
 * with `password` alone, whatever the listener's list says.
 *
 * @param {string} password
 */
function passwordCheck(password) {
  return `
package mockinterceptors;

import static net.bytebuddy.matcher.ElementMatchers.named;

import io.confluent.kafka.mockinjector.api.Interceptors;
import io.confluent.kafka.mockinjector.api.MockInterceptor;
import io.confluent.kafka.mockinjector.api.RegistrationId;
import java.util.Arrays;
import java.util.function.Function;
import net.bytebuddy.agent.builder.AgentBuilder;
import net.bytebuddy.asm.Advice;

public class PlainPassword implements MockInterceptor, Function<String, String> {
    @Override
    public AgentBuilder configure(AgentBuilder builder, String registrationId) {
        return builder.type(named("org.apache.kafka.common.security.plain.internals.PlainServerCallbackHandler"))
                .transform(Interceptors.advice(registrationId).advice(named("authenticate"), Exit.class.getName()));
    }

    /** The password of the user, or null when this does not decide it. */
    @Override
    public String apply(String username) {
        return ${JSON.stringify(USER)}.equals(username) ? ${JSON.stringify(password)} : null;
    }

    public static class Exit {
        @Advice.OnMethodExit
        @SuppressWarnings("unchecked")
        static void exit(@RegistrationId String id, @Advice.Argument(0) String username, @Advice.Argument(1) char[] password,
                @Advice.Return(readOnly = false) boolean authenticated) {
            Function<String, String> passwords = (Function<String, String>) Interceptors.get(id);
            String expected = passwords == null ? null : passwords.apply(username);
            if (expected != null) {
                authenticated = Arrays.equals(password, expected.toCharArray());
            }
        }
    }
}
`;
}

/**
 * The keys that sign in to the cluster as USER with `password`.
 *
 * @param {Listeners} cluster
 * @param {string} password
 * @returns {ConsumerConfigs}
 */
function signIn(cluster, password) {
  return {
    'bootstrap.servers': cluster.listeners('SASL_PLAINTEXT'),
    'security.protocol': 'SASL_PLAINTEXT',
    'sasl.mechanism': 'PLAIN',
    'sasl.jaas.config': `org.apache.kafka.common.security.plain.PlainLoginModule required username="${USER}" password="${password}";`,
  };
}

/**
 * Whether a new client signing in with `password` gets the topic list.
 *
 * @param {Listeners} cluster
 * @param {string} password
 */
async function signsIn(cluster, password) {
  const probe = new KafkaConsumer({ configs: { ...signIn(cluster, password), 'group.protocol': 'consumer' } });
  try {
    await probe.listTopics({ timeout: 5000 });
    return true;
  } catch (e) {
    if (e instanceof SaslAuthenticationError) return false;
    throw e;
  } finally {
    await probe.close({ option: CloseOptions.timeout({ timeout: 1000 }) });
  }
}

/**
 * Changes USER's password to `password` while the brokers run, and waits
 * until they take it and refuse `previous`. The change lasts until the
 * returned function undoes it.
 *
 * @param {Listeners} cluster
 * @param {string} password
 * @param {string} previous
 * @returns {Promise<() => Promise<void>>}
 */
async function changePassword(cluster, password, previous) {
  const id = await withTestServer((server) => server.uploadInterceptor(passwordCheck(password)));
  const undo = () => withTestServer((server) => server.deleteInterceptor(id));
  try {
    const deadline = Date.now() + DEADLINE_MS;
    while (!(await signsIn(cluster, password)) || (await signsIn(cluster, previous))) {
      assert.ok(Date.now() < deadline, `the brokers did not take the password within ${DEADLINE_MS / 1000} s`);
      await sleep(200);
    }
  } catch (e) {
    await undo();
    throw e;
  }
  return undo;
}

/**
 * Polls until a poll rejects, and returns the error; fails if a record comes.
 *
 * @param {Consumer} consumer
 * @param {number} withinMs
 * @returns {Promise<unknown>}
 */
async function nextFailure(consumer, withinMs) {
  const deadline = Date.now() + withinMs;
  for (;;) {
    assert.ok(Date.now() < deadline, `no poll rejected within ${withinMs / 1000} s`);
    /** @type {number} */
    let count;
    try {
      count = (await consumer.poll(200)).count();
    } catch (e) {
      return e;
    }
    assert.equal(count, 0, 'a record came back');
  }
}

it(
  'the password changed while the application runs: it reads and commits on over the connections it has; an instance started with the old password fails with SaslAuthenticationError, one with the new password goes on from the commit',
  () =>
    withCluster({ serverProperties: serverProperties() }, async (cluster) => {
      /** @type {(() => Promise<void>) | null} */
      let undo = null;
      try {
        const topic = await newTopic('orders', 1, { bootstrap: cluster.bootstrap });
        const group = freshName('group');
        await produce(topic, values('first', 5), cluster.configs);
        const running = stringConsumer(cluster.appConfigs(group, signIn(cluster, 'old-secret')));
        await running.subscribe([topic]);
        /** @type {string[]} */
        const read = [];
        /** @param {import('@confluentinc/kafka-javascript/consumer').ConsumerRecord<string, string>} record */
        const handle = (record) => void read.push(String(record.value));
        await pollUntil(running, () => read.length === 5, handle, 'the first records');
        await running.commitSync();

        undo = await changePassword(cluster, 'new-secret', 'old-secret');
        await produce(topic, values('second', 5), cluster.configs);
        await pollUntil(running, () => read.length === 10, handle, 'the records after the change');
        await running.commitSync();

        const withOld = stringConsumer(cluster.appConfigs(group, signIn(cluster, 'old-secret')));
        await withOld.subscribe([topic]);
        const refused = await nextFailure(withOld, 15_000);
        await withOld.close({ option: CloseOptions.timeout({ timeout: 1000 }) });

        await running.close();
        await produce(topic, values('third', 3), cluster.configs);
        const withNew = stringConsumer(cluster.appConfigs(group, signIn(cluster, 'new-secret')));
        await withNew.subscribe([topic]);
        /** @type {string[]} */
        const after = [];
        await pollUntil(
          withNew,
          () => after.length === 3,
          (record) => void after.push(String(record.value)),
          'the new password',
        );
        await withNew.commitSync();
        await withNew.close();

        assert.deepEqual(
          read,
          [...values('first', 5), ...values('second', 5)].map((record) => record.value),
          'the running application read on',
        );
        assert.ok(refused instanceof SaslAuthenticationError, String(refused));
        assert.equal(refused.message, REFUSED);
        assert.deepEqual(
          after,
          values('third', 3).map((record) => record.value),
          'from the commit',
        );
        assert.equal(await committedOffset(group, tp(topic), cluster.configs), 13n);
      } finally {
        if (undo) await undo();
      }
    }),
  TIMEOUT,
);

it(
  'brokers that make clients sign in again every 3 s (connections.max.reauth.ms): the application reads on across several sign-ins, and once its password changes its next poll or commit rejects with SaslAuthenticationError within that time; restarted with the new password, it goes on from the commit',
  () => {
    const REAUTH_MS = 3000;
    return withCluster(
      { serverProperties: serverProperties({ 'listener.name.sasl_plaintext.plain.connections.max.reauth.ms': String(REAUTH_MS) }) },
      async (cluster) => {
        /** @type {(() => Promise<void>) | null} */
        let undo = null;
        try {
          const topic = await newTopic('orders', 1, { bootstrap: cluster.bootstrap });
          const group = freshName('group');
          const running = stringConsumer(cluster.appConfigs(group, signIn(cluster, 'old-secret')));
          await running.subscribe([topic]);
          /** @type {string[]} */
          const read = [];
          /** @param {import('@confluentinc/kafka-javascript/consumer').ConsumerRecord<string, string>} record */
          const handle = (record) => void read.push(String(record.value));

          // Three sign-in periods, records coming throughout.
          /** @type {string[]} */
          const written = [];
          for (let round = 0; round < 6; round++) {
            const batch = values(`round${round}`, 2);
            written.push(...batch.map((record) => String(record.value)));
            await produce(topic, batch, cluster.configs);
            await pollUntil(running, () => read.length === written.length, handle, `round ${round}`);
            await running.commitSync();
            const until = Date.now() + REAUTH_MS / 2;
            while (Date.now() < until) for (const record of await running.poll(200)) handle(record);
          }

          undo = await changePassword(cluster, 'new-secret', 'old-secret');
          const changedAt = Date.now();
          const late = values('late', 3);
          await produce(topic, late, cluster.configs);
          // It may read some of them before its next sign-in, and commits
          // what it reads. The refusal may come on that commit; then what it
          // read and did not commit comes again after the restart. A commit
          // that times out instead leaves the refusal to the next poll.
          /** @type {unknown} */
          let refused = null;
          /** @type {'poll' | 'commitSync'} */
          let refusedCall = 'poll';
          // How many records the last commitSync that returned covered.
          let confirmed = written.length;
          let commitsTimedOut = 0;
          const deadline = changedAt + REAUTH_MS + 15_000;
          while (refused === null) {
            assert.ok(Date.now() < deadline, `no call rejected within ${(REAUTH_MS + 15_000) / 1000} s of the change`);
            try {
              refusedCall = 'poll';
              const records = await running.poll(200);
              for (const record of records) handle(record);
              refusedCall = 'commitSync';
              if (!records.isEmpty()) {
                await running.commitSync({ timeout: COMMIT_TIMEOUT_MS });
                confirmed = read.length;
              }
            } catch (e) {
              if (refusedCall === 'commitSync' && e instanceof TimeoutError) commitsTimedOut++;
              else refused = e;
            }
          }
          const refusedAfterMs = Date.now() - changedAt;
          await running.close({ option: CloseOptions.timeout({ timeout: 1000 }) }).catch(() => {});

          // Records written after the refusal, so the restarted instance has
          // to sign in and read even when nothing before them is left.
          const committed = Number(await committedOffset(group, tp(topic), cluster.configs));
          const restart = values('restart', 2);
          await produce(topic, restart, cluster.configs);
          const withNew = stringConsumer(cluster.appConfigs(group, signIn(cluster, 'new-secret')));
          await withNew.subscribe([topic]);
          const last = `restart-${restart.length - 1}`;
          /** @type {string[]} */
          const after = [];
          await pollUntil(
            withNew,
            () => after.at(-1) === last,
            (record) => void after.push(String(record.value)),
            'the new password',
          );
          await withNew.commitSync();
          await withNew.close();

          const lateValues = late.map((record) => String(record.value));
          const readEarly = read.slice(written.length);
          const how = `${refusedCall} refused, ${commitsTimedOut} commit(s) timed out before`;
          assert.deepEqual(read.slice(0, written.length), written, 'read across the sign-ins');
          assert.ok(refused instanceof SaslAuthenticationError, `${how}: ${String(refused)}`);
          assert.equal(refused.message, REFUSED);
          assert.ok(refusedAfterMs < REAUTH_MS + 10_000, `${how}, ${refusedAfterMs} ms after the change`);
          assert.deepEqual(readEarly, lateValues.slice(0, readEarly.length), 'late records read before the refusal, in order');
          assert.ok(
            committed >= confirmed && committed <= read.length,
            `committed ${committed}: at least what a commitSync that returned covered (${confirmed}), at most what it read (${read.length})`,
          );
          assert.deepEqual(
            after,
            [...lateValues.slice(committed - written.length), ...restart.map((record) => String(record.value))],
            `from the commit (${how}): what it read and committed does not come again, the rest comes in order`,
          );
          assert.equal(await committedOffset(group, tp(topic), cluster.configs), BigInt(written.length + late.length + restart.length));
        } finally {
          if (undo) await undo();
        }
      },
    );
  },
  TIMEOUT,
);
