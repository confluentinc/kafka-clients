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

// The ConsumerService of rust/multilanguage-test-server/proto/consumer_service.proto
// over the Node.js consumer (dist/consumer), the JavaScript twin of
// python/grpc_server_async.py's ConsumerService. Each handler calls the
// consumer as a user does, with Java's named forms; a method that waits in
// Java returns a Promise here and is awaited, so the unary response is the
// call's answer. A client error is the response's `error`, through
// kafkaErrorToProto.
//
// The callbacks are the client's own: SubscribeRequest.with_listener registers
// a real ConsumerRebalanceListener, CommitAsyncRequest.with_callback a real
// OffsetCommitCallback, and both log what they saw for GetCallbackLog. They run
// on the one JS thread, inside the consumer call that delivers them, as the
// client runs them. SetListenerAction scripts the next listener's calls back
// into the consumer, which the client routes to the core's ConsumerHandle
// while a listener method runs.
//
// Everything runs on the one JS thread, so the consumer map, the callback log
// and the group-metadata store need no lock; ids are allocated without an
// intervening await.

const { TopicPartitionMap } = require('../dist/common');
const { CloseOptions, KafkaConsumer, MockConsumer, OffsetAndMetadata } = require('../dist/consumer');
const { CallbackLog, kafkaErrorToProto, metricToProto, partitionInfoToProto } = require('./grpc_translate');
const t = require('./grpc_consumer_translate');

function log(message) {
  process.stderr.write(`js server: ${message}\n`);
}

/** The ConsumerService of the multilanguage protocol, over the client's consumers. */
class ConsumerService {
  /** The RPCs, by name, and the method serving each. */
  static RPCS = {
    CreateConsumer: 'createConsumer',
    Subscribe: 'subscribe',
    Unsubscribe: 'unsubscribe',
    Assign: 'assign',
    Poll: 'poll',
    CommitSync: 'commitSync',
    CommitAsync: 'commitAsync',
    Committed: 'committed',
    Position: 'position',
    Seek: 'seek',
    SeekToBeginning: 'seekToBeginning',
    SeekToEnd: 'seekToEnd',
    Pause: 'pause',
    Resume: 'resume',
    BeginningOffsets: 'beginningOffsets',
    EndOffsets: 'endOffsets',
    OffsetsForTimes: 'offsetsForTimes',
    PartitionsFor: 'partitionsFor',
    ListTopics: 'listTopics',
    Assignment: 'assignment',
    Subscription: 'subscription',
    Paused: 'paused',
    Metrics: 'metrics',
    GroupMetadata: 'groupMetadata',
    ReleaseGroupMetadata: 'releaseGroupMetadata',
    Wakeup: 'wakeup',
    Close: 'close',
    CurrentLag: 'currentLag',
    GetCallbackLog: 'getCallbackLog',
    SetListenerAction: 'setListenerAction',
  };

  #consumers = new Map();
  #nextId = 1;
  #callbackLog = new CallbackLog();
  #groupMetadata = new t.GroupMetadataStore();
  // SetListenerAction's pending scripts, by consumer id, each taken by the
  // consumer's next Subscribe with with_listener.
  #listenerActions = new Map();

  /** The handlers, by RPC name, for grpc-js's addService. */
  handlers() {
    const unary = (fn) => (call, callback) => {
      fn.call(this, call.request).then(
        (response) => callback(null, response),
        (e) => {
          log(`unexpected failure: ${e && e.stack ? e.stack : e}`);
          callback({ code: 13 /* grpc.status.INTERNAL */, details: `js server: ${e}` });
        },
      );
    };
    /** @type {Record<string, Function>} */
    const handlers = {};
    for (const [rpc, method] of Object.entries(ConsumerService.RPCS)) {
      // A misspelled method would otherwise surface only when the RPC is called.
      if (typeof this[method] !== 'function') throw new TypeError(`ConsumerService has no method ${method} for ${rpc}`);
      handlers[rpc] = unary(this[method]);
    }
    return handlers;
  }

  /** The consumer this server holds under `consumerId`, or undefined; for in-process callers. */
  consumerFor(consumerId) {
    return this.#consumers.get(idOf(consumerId));
  }

  /** The group metadata GroupMetadata stored under `groupMetadataId`, or undefined; for in-process callers. */
  groupMetadataFor(groupMetadataId) {
    return this.#groupMetadata.get(groupMetadataId);
  }

  /**
   * Run `fn` with the consumer `request.consumer_id` names, answering
   * `{ error }` for an unknown id and for anything `fn` throws or rejects
   * with.
   */
  async #with(request, fn) {
    const id = idOf(request.consumer_id);
    const consumer = this.#consumers.get(id);
    if (consumer === undefined) return { error: t.unknownConsumer(id) };
    try {
      return await fn(consumer, id);
    } catch (e) {
      return { error: kafkaErrorToProto(e) };
    }
  }

  async createConsumer(request) {
    const config = request.config || {};
    let consumer;
    try {
      // An empty config, or one whose values are all empty, selects a mock,
      // as python's server does: Java's MockConsumer("earliest").
      consumer = Object.values(config).every((value) => !value)
        ? new MockConsumer({ offsetResetStrategy: 'earliest' })
        : new KafkaConsumer({ configs: config });
    } catch (e) {
      return { consumer_id: 0, error: kafkaErrorToProto(e) };
    }
    const id = this.#nextId++;
    this.#consumers.set(String(id), consumer);
    return { consumer_id: id };
  }

  async subscribe(request) {
    return this.#with(request, async (consumer, id) => {
      let listener = null;
      if (request.with_listener) {
        // A pending SetListenerAction belongs to this registration.
        const action = this.#listenerActions.get(id) ?? null;
        this.#listenerActions.delete(id);
        listener = t.makeLoggingListener(this.#callbackLog, id, consumer, action);
      }
      await consumer.subscribe(t.subscribeOptions(request, listener));
      return {};
    });
  }

  async unsubscribe(request) {
    return this.#with(request, async (consumer) => {
      await consumer.unsubscribe();
      return {};
    });
  }

  async assign(request) {
    return this.#with(request, async (consumer) => {
      await consumer.assign({ partitions: t.tps(request.partitions) });
      return {};
    });
  }

  async poll(request) {
    return this.#with(request, async (consumer) => {
      const records = await consumer.poll({ timeout: t.durationOfMs(request.timeout_ms) });
      return { records: { records: [...records].map(t.recordToProto) } };
    });
  }

  async commitSync(request) {
    return this.#with(request, async (consumer) => {
      const offsets = t.protoOffsetsToMap(request.offsets);
      const timeout = t.consumerTimeout(request);
      if (offsets.size() > 0 || request.with_offsets) {
        await consumer.commitSync(timeout === undefined ? { offsets } : { offsets, timeout });
      } else if (timeout === undefined) {
        await consumer.commitSync();
      } else {
        await consumer.commitSync({ timeout });
      }
      return {};
    });
  }

  async commitAsync(request) {
    return this.#with(request, async (consumer, id) => {
      const callback = request.with_callback ? t.makeLoggingCommitCallback(this.#callbackLog, id) : null;
      const offsets = t.protoOffsetsToMap(request.offsets);
      // Resolves once the core has taken the commit; the callback runs inside
      // a later poll, commitSync or close, as in Java.
      if (offsets.size() > 0 || request.with_offsets) {
        await consumer.commitAsync({ offsets, callback: callback ?? t.ignoreCommitCompletion });
      } else if (callback === null) {
        await consumer.commitAsync();
      } else {
        await consumer.commitAsync({ callback });
      }
      return {};
    });
  }

  async committed(request) {
    return this.#with(request, async (consumer) => {
      const result = await consumer.committed(t.withTimeout(request, { partitions: t.tps(request.partitions) }));
      // A partition with no committed offset maps to null: its offset stays unset.
      const entries = [...result.entries()].map(([partition, oam]) =>
        oam === null ? { partition: t.tpToProto(partition) } : { partition: t.tpToProto(partition), offset: t.oamToProto(oam) },
      );
      return { offsets: { entries } };
    });
  }

  async position(request) {
    return this.#with(request, async (consumer) => {
      const offset = await consumer.position(t.withTimeout(request, { partition: t.tp(request.partition) }));
      return { offset: offset.toString() };
    });
  }

  async seek(request) {
    return this.#with(request, async (consumer) => {
      const partition = t.tp(request.partition);
      const offset = request.offset === undefined ? 0n : BigInt(request.offset);
      if (request.metadata !== undefined || request.leader_epoch !== undefined) {
        // Java's seek(TopicPartition, OffsetAndMetadata).
        const offsetAndMetadata = new OffsetAndMetadata({
          offset,
          leaderEpoch: request.leader_epoch === undefined ? null : request.leader_epoch,
          metadata: request.metadata === undefined ? '' : request.metadata,
        });
        await consumer.seek({ partition, offsetAndMetadata });
      } else {
        await consumer.seek({ partition, offset });
      }
      return {};
    });
  }

  async seekToBeginning(request) {
    return this.#with(request, async (consumer) => {
      await consumer.seekToBeginning({ partitions: t.tps(request.partitions) });
      return {};
    });
  }

  async seekToEnd(request) {
    return this.#with(request, async (consumer) => {
      await consumer.seekToEnd({ partitions: t.tps(request.partitions) });
      return {};
    });
  }

  async pause(request) {
    return this.#with(request, async (consumer) => {
      await consumer.pause({ partitions: t.tps(request.partitions) });
      return {};
    });
  }

  async resume(request) {
    return this.#with(request, async (consumer) => {
      await consumer.resume({ partitions: t.tps(request.partitions) });
      return {};
    });
  }

  async beginningOffsets(request) {
    return this.#longOffsets(request, false);
  }

  async endOffsets(request) {
    return this.#longOffsets(request, true);
  }

  async #longOffsets(request, end) {
    return this.#with(request, async (consumer) => {
      // The timed overloads; an absent timeout_ms selects the untimed ones.
      const options = t.withTimeout(request, { partitions: t.tps(request.partitions) });
      const result = await (end ? consumer.endOffsets(options) : consumer.beginningOffsets(options));
      const entries = [...result.entries()].map(([partition, offset]) => ({
        partition: t.tpToProto(partition),
        offset: offset.toString(),
      }));
      return { offsets: { entries } };
    });
  }

  async offsetsForTimes(request) {
    return this.#with(request, async (consumer) => {
      const timestampsToSearch = new TopicPartitionMap();
      for (const entry of request.timestamps || []) {
        timestampsToSearch.set(t.tp(entry.partition), entry.timestamp === undefined ? 0n : BigInt(entry.timestamp));
      }
      const result = await consumer.offsetsForTimes(t.withTimeout(request, { timestampsToSearch }));
      // A partition with no offset at or after its timestamp maps to null: its offset stays unset.
      const entries = [...result.entries()].map(([partition, oat]) =>
        oat === null ? { partition: t.tpToProto(partition) } : { partition: t.tpToProto(partition), offset: t.oatToProto(oat) },
      );
      return { offsets: { entries } };
    });
  }

  async partitionsFor(request) {
    return this.#with(request, async (consumer) => {
      const infos = await consumer.partitionsFor({ topic: request.topic === undefined ? '' : request.topic });
      return { partitions: infos.map(partitionInfoToProto) };
    });
  }

  async listTopics(request) {
    return this.#with(request, async (consumer) => {
      const topics = await consumer.listTopics();
      const entries = [...topics.entries()].map(([topic, infos]) => ({ topic, partitions: infos.map(partitionInfoToProto) }));
      return { topics: { topics: entries } };
    });
  }

  async assignment(request) {
    return this.#with(request, async (consumer) => ({ partitions: { partitions: [...consumer.assignment()].map(t.tpToProto) } }));
  }

  async subscription(request) {
    return this.#with(request, async (consumer) => ({ topics: { values: [...consumer.subscription()] } }));
  }

  async paused(request) {
    return this.#with(request, async (consumer) => ({ partitions: { partitions: [...consumer.paused()].map(t.tpToProto) } }));
  }

  async metrics(request) {
    return this.#with(request, async (consumer) => ({ metrics: { metrics: [...consumer.metrics().values()].map(metricToProto) } }));
  }

  async groupMetadata(request) {
    // Java's groupMetadata(): the object is kept, and its id and fields answered.
    return this.#with(request, async (consumer) => {
      const metadata = consumer.groupMetadata();
      return { group_metadata_id: this.#groupMetadata.add(metadata), group_metadata: t.groupMetadataToProto(metadata) };
    });
  }

  async releaseGroupMetadata(request) {
    this.#groupMetadata.release(request.group_metadata_id === undefined ? '0' : String(request.group_metadata_id));
    return {};
  }

  async wakeup(request) {
    const consumer = this.#consumers.get(idOf(request.consumer_id));
    if (consumer !== undefined) consumer.wakeup();
    return {};
  }

  async close(request) {
    const id = idOf(request.consumer_id);
    const consumer = this.#consumers.get(id);
    // Close is idempotent: an unknown id is a silent success.
    if (consumer === undefined) return {};
    // Translated before the consumer is let go of: an unknown operation name
    // escapes the handler and leaves the consumer open, as the .NET server's does.
    const option = t.closeOptionsFromProto(request);
    this.#consumers.delete(id);
    try {
      // Java's close() or close(CloseOptions); Java's deprecated close(Duration)
      // is not translated.
      await (option === null ? consumer.close() : consumer.close({ option }));
    } catch (e) {
      return { error: kafkaErrorToProto(e) };
    }
    return {};
  }

  async currentLag(request) {
    return this.#with(request, async (consumer) =>
      t.currentLagResponse(await consumer.currentLag({ topicPartition: t.tp(request.partition) })),
    );
  }

  async getCallbackLog(request) {
    // Readable after Close on purpose: close() runs the pending commit
    // callbacks and the listener's last call.
    return this.#callbackLog.response(idOf(request.consumer_id));
  }

  async setListenerAction(request) {
    // Kept for the consumer's next Subscribe with with_listener; a request
    // with no script clears a pending one.
    return this.#with(request, async (consumer, id) => {
      const action = t.ListenerAction.fromRequest(request);
      if (action === null) this.#listenerActions.delete(id);
      else this.#listenerActions.set(id, action);
      return {};
    });
  }

  /** Close every consumer still open, each bounded by `timeoutMs` milliseconds. */
  async closeAll(timeoutMs) {
    const consumers = [...this.#consumers.values()];
    this.#consumers.clear();
    await Promise.allSettled(consumers.map((c) => c.close({ option: CloseOptions.timeout({ timeout: timeoutMs }) })));
  }
}

/** A uint64 consumer id (a decimal string under `longs: String`) as a map key. */
function idOf(consumerId) {
  return consumerId === undefined ? '0' : String(consumerId);
}

module.exports = { ConsumerService };
