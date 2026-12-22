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

// Proto <-> JavaScript translation helpers for grpc_consumer.js, the consumer
// half of python/grpc_translate.py, over the client's public API. The messages
// are the plain objects grpc_server.js loads the protos into (keepCase,
// longs: String, enums: Number, defaults: false, oneofs: true): an unset
// field, a repeated field left empty included, is absent.

const { IllegalArgumentError, IllegalStateError } = require('../dist');
const { TopicPartition, TopicPartitionMap } = require('../dist/common');
const { CloseOptions, OffsetAndMetadata, SubscriptionPattern } = require('../dist/consumer');
const { LOCAL_ILLEGAL_STATE, int64 } = require('./grpc_translate');

/** The CallbackLogEntry kinds of the consumer's callbacks (producer_service.proto). */
const KIND_ASSIGNED = 'assigned';
const KIND_REVOKED = 'revoked';
const KIND_LOST = 'lost';
const KIND_COMMIT = 'commit';
const KIND_LISTENER_ACTION = 'listener_action';

/** consumer_service.proto's ListenerStepKind, by number, as the step names the log carries. */
const STEP_NAMES = new Map([
  [1, 'ASSIGNMENT'],
  [2, 'BEGINNING_OFFSETS'],
  [3, 'POSITION'],
  [4, 'SEEK'],
  [5, 'PAUSE'],
  [6, 'SLEEP'],
  [7, 'COMMIT_SYNC_POSITION'],
  [8, 'FAIL'],
]);

/** consumer_service.proto's ListenerTriggerKind. */
const TRIGGER_ALWAYS = 1;
const TRIGGER_FIRST_N_CALLS = 2;
const TRIGGER_WHEN_CONTAINS = 3;
const TRIGGER_ONCE_WHEN_CONTAINS = 4;

/** The error for a request naming a consumer this server does not hold. */
function unknownConsumer(consumerId) {
  return { code: LOCAL_ILLEGAL_STATE, message: `unknown consumer_id ${consumerId}` };
}

/** A proto TopicPartition as the client's TopicPartition (python's `_tp`). */
function tp(proto) {
  const p = proto || {};
  return new TopicPartition({ topic: p.topic === undefined ? '' : p.topic, partition: p.partition === undefined ? 0 : p.partition });
}

/** A TopicPartition as the proto's (python's `_tp_to_proto`). */
function tpToProto(partition) {
  return { topic: partition.topic, partition: partition.partition };
}

/** A repeated proto TopicPartition as an array of TopicPartitions. */
function tps(protos) {
  return (protos || []).map(tp);
}

/**
 * A count of milliseconds, a proto int64, as the Duration the client takes,
 * as python's `_duration_of_ms` reads Java's `Duration.ofMillis`: one past
 * what a JavaScript number holds exactly (the harness sends i64::MAX for an
 * unbounded wait) is Infinity, which crosses as Long.MAX_VALUE ms, and one
 * below its negative is the most negative exact number, still negative, for
 * the client to refuse.
 *
 * @param {string | number | undefined} ms the milliseconds
 * @returns {number} the Duration in milliseconds
 */
function durationOfMs(ms) {
  const value = int64(ms) ?? 0n;
  if (value > BigInt(Number.MAX_SAFE_INTEGER)) return Infinity;
  if (value < -BigInt(Number.MAX_SAFE_INTEGER)) return -Number.MAX_SAFE_INTEGER;
  return Number(value);
}

/**
 * The optional `timeout_ms` of a ConsumerService request as the `timeout`
 * option of the client's timed overload, or undefined when absent, which
 * selects the overload without one (python's `_consumer_timeout`).
 */
function consumerTimeout(request) {
  return request.timeout_ms === undefined ? undefined : durationOfMs(request.timeout_ms);
}

/**
 * `options` with the request's timeout added under `timeout` when it has one:
 * the named form of a timed overload, or the untimed one.
 */
function withTimeout(request, options) {
  const timeout = consumerTimeout(request);
  return timeout === undefined ? options : { ...options, timeout };
}

/**
 * A repeated OffsetMapEntry as the TopicPartitionMap commitSync and
 * commitAsync take (python's `_proto_offsets_to_dict`): Java's
 * OffsetAndMetadata(offset, leaderEpoch, metadata), an absent leader epoch
 * Java's empty one.
 */
function protoOffsetsToMap(entries) {
  const offsets = new TopicPartitionMap();
  for (const entry of entries || []) {
    const o = entry.offset || {};
    offsets.set(
      tp(entry.partition),
      new OffsetAndMetadata({
        offset: int64(o.offset) ?? 0n,
        leaderEpoch: o.leader_epoch === undefined ? null : o.leader_epoch,
        metadata: o.metadata === undefined ? '' : o.metadata,
      }),
    );
  }
  return offsets;
}

/** A SubscribeRequest as the named form of subscribe (python's `_consumer_subscribe_kwargs`). */
function subscribeOptions(request, listener) {
  const options =
    request.pattern === undefined
      ? { topics: [...(request.topics || [])] }
      : { pattern: new SubscriptionPattern({ pattern: request.pattern }) };
  // No listener: the key is left out (Java's one-argument overload), as a
  // null would be Java's subscribe(..., null), which Java rejects.
  return listener === null ? options : { ...options, callback: listener };
}

/**
 * A ConsumerCloseRequest as Java's CloseOptions, or null for the no-argument
 * close() (python's `_consumer_close_options`). The operation crosses as its
 * constant's name; an unknown name throws the enum's own
 * IllegalArgumentError.
 */
function closeOptionsFromProto(request) {
  if (request.group_membership_operation === undefined) return null;
  const operation = CloseOptions.GroupMembershipOperation.valueOf(request.group_membership_operation);
  if (request.close_timeout_ms === undefined) return new CloseOptions({ operation });
  return new CloseOptions({ operation, timeout: durationOfMs(request.close_timeout_ms) });
}

/** An OffsetAndMetadata as the proto's (python's `_oam_to_proto`). */
function oamToProto(oam) {
  const out = { offset: oam.offset.toString(), metadata: oam.metadata };
  if (oam.leaderEpoch !== null) out.leader_epoch = oam.leaderEpoch;
  return out;
}

/** An OffsetAndTimestamp as the proto's. */
function oatToProto(oat) {
  const out = { offset: oat.offset().toString(), timestamp: oat.timestamp().toString() };
  if (oat.leaderEpoch() !== null) out.leader_epoch = oat.leaderEpoch();
  return out;
}

/**
 * A ConsumerRecord as the proto's (python's `_record_to_proto`): the key and
 * value as the fetched bytes, or absent for null; a header's null value as
 * empty bytes, as the proto's header value is plain bytes.
 */
function recordToProto(record) {
  const out = {
    topic: record.topic,
    partition: record.partition,
    offset: record.offset.toString(),
    timestamp: record.timestamp.toString(),
    timestamp_type: record.timestampType.id,
    headers: [...record.headers].map((h) => ({ key: h.key(), value: h.value() ?? Buffer.alloc(0) })),
    serialized_key_size: record.serializedKeySize,
    serialized_value_size: record.serializedValueSize,
  };
  if (record.key !== null) out.key = record.key;
  if (record.value !== null) out.value = record.value;
  if (record.leaderEpoch !== null) out.leader_epoch = record.leaderEpoch;
  return out;
}

/** A ConsumerGroupMetadata as the producer proto's (python's `_group_metadata_to_proto`). */
function groupMetadataToProto(metadata) {
  const out = { group_id: metadata.groupId(), generation_id: metadata.generationId(), member_id: metadata.memberId() };
  const instanceId = metadata.groupInstanceId();
  if (instanceId !== null) out.group_instance_id = instanceId;
  return out;
}

/** CurrentLag's answer: an absent `lag` for Java's empty OptionalLong. */
function currentLagResponse(lag) {
  return lag === null ? {} : { lag: lag.toString() };
}

/**
 * The group metadata GroupMetadata handed out, by id (python's
 * GroupMetadataStore): ReleaseGroupMetadata drops one. Everything runs on the
 * one JS thread, so it needs no lock.
 */
class GroupMetadataStore {
  #entries = new Map();
  #nextId = 1;

  /** Keep `metadata` under the next id, and return the id. */
  add(metadata) {
    const id = this.#nextId++;
    this.#entries.set(String(id), metadata);
    return id;
  }

  /** The metadata kept under `id`, or undefined for an unknown or released one. */
  get(id) {
    return this.#entries.get(String(id));
  }

  /** Drop the metadata kept under `id`; an unknown id is ignored. */
  release(id) {
    this.#entries.delete(String(id));
  }
}

/** A partition as the CallbackLogEntry.offsets key, "<topic>-<partition>". */
function offsetKey(partition) {
  return `${partition.topic}-${partition.partition}`;
}

/** Each partition of a listener's or a commit callback's set as a CallbackLogPartition. */
function logPartitions(partitions) {
  return [...partitions].map(tpToProto);
}

/** One method's ListenerScript: its trigger, with the trigger's state, and its steps. */
class ListenerScript {
  #calls = 0;
  #done = false;

  constructor(proto) {
    const trigger = proto.trigger === undefined ? 0 : proto.trigger;
    if (![TRIGGER_ALWAYS, TRIGGER_FIRST_N_CALLS, TRIGGER_WHEN_CONTAINS, TRIGGER_ONCE_WHEN_CONTAINS].includes(trigger)) {
      throw new IllegalArgumentError(`unknown listener trigger ${trigger}`);
    }
    for (const step of proto.steps || []) {
      const kind = step.kind === undefined ? 0 : step.kind;
      if (!STEP_NAMES.has(kind)) throw new IllegalArgumentError(`unknown listener step ${kind}`);
    }
    this.trigger = trigger;
    this.firstNCalls = proto.first_n_calls === undefined ? 0 : proto.first_n_calls;
    this.partition = proto.partition === undefined || proto.partition === null ? null : tp(proto.partition);
    this.steps = [...(proto.steps || [])];
  }

  /** Whether this invocation runs the script; counts the invocation. */
  triggered(partitions) {
    this.#calls += 1;
    if (this.trigger === TRIGGER_ALWAYS) return true;
    if (this.trigger === TRIGGER_FIRST_N_CALLS) return this.#calls <= this.firstNCalls;
    if (this.partition === null || !partitions.has(this.partition)) return false;
    if (this.trigger === TRIGGER_ONCE_WHEN_CONTAINS) {
      if (this.#done) return false;
      this.#done = true;
    }
    return true;
  }
}

/**
 * A ListenerActionRequest: the script of each listener method, which a
 * logging listener runs from inside that method on the invocations the
 * script's trigger selects, after logging the invocation (python's
 * ListenerAction).
 *
 * Each step is logged as one `listener_action` entry. A failing step is
 * logged with its error and ends the script; the listener still returns
 * normally, except for a FAIL step, which throws IllegalArgumentError with
 * its message once logged. The steps call the consumer itself: while a
 * listener method runs, the client routes its calls to the core's
 * ConsumerHandle.
 */
class ListenerAction {
  #scripts;

  constructor(scripts) {
    this.#scripts = scripts;
  }

  /**
   * The request's scripts, or null when it has none; throws
   * IllegalArgumentError for an unspecified trigger or step.
   */
  static fromRequest(request) {
    const scripts = new Map();
    for (const [kind, field] of [
      [KIND_ASSIGNED, 'on_assigned'],
      [KIND_REVOKED, 'on_revoked'],
      [KIND_LOST, 'on_lost'],
    ]) {
      if (request[field] !== undefined && request[field] !== null) scripts.set(kind, new ListenerScript(request[field]));
    }
    return scripts.size === 0 ? null : new ListenerAction(scripts);
  }

  /** Whether `method` has a script at all. */
  has(method) {
    return this.#scripts.has(method);
  }

  /** Run `method`'s script on `consumer`, from inside its listener, when its trigger selects this invocation. */
  async run(consumer, log, clientId, method, partitions) {
    const script = this.#scripts.get(method);
    if (script === undefined || !script.triggered(partitions)) return;
    const positions = new TopicPartitionMap();
    for (const step of script.steps) {
      const kind = step.kind;
      let fields = {};
      try {
        fields = await runStep(consumer, step, positions);
      } catch (error) {
        logStep(log, clientId, method, partitions, kind, {}, error);
        if (kind === 8) throw error;
        return;
      }
      logStep(log, clientId, method, partitions, kind, fields, null);
    }
  }
}

/** One step of a script: what it logs, `assignment` and `offsets`. */
async function runStep(consumer, step, positions) {
  switch (step.kind) {
    case 1:
      return { assignment: consumer.assignment() };
    case 2: {
      const offsets = await consumer.beginningOffsets({ partitions: tps(step.partitions) });
      return { offsets: offsetsByKey(offsets) };
    }
    case 3: {
      const partition = tp(step.partition);
      const position = await consumer.position({ partition });
      positions.set(partition, position);
      return { offsets: { [offsetKey(partition)]: position.toString() } };
    }
    case 4:
      await consumer.seek({ partition: tp(step.partition), offset: int64(step.value) ?? 0n });
      return {};
    case 5:
      await consumer.pause({ partitions: tps(step.partitions) });
      return {};
    case 6:
      await new Promise((resolve) => setTimeout(resolve, Number(int64(step.value) ?? 0n)));
      return {};
    case 7: {
      const partition = tp(step.partition);
      const position = positions.get(partition);
      if (position === null) {
        throw new IllegalStateError(`no position was read for ${partition} before COMMIT_SYNC_POSITION`);
      }
      const offsets = new TopicPartitionMap().set(partition, new OffsetAndMetadata(position));
      await consumer.commitSync({ offsets });
      return { offsets: { [offsetKey(partition)]: position.toString() } };
    }
    default:
      throw new IllegalArgumentError(step.message === undefined ? '' : step.message);
  }
}

/** A TopicPartitionMap of offsets as the CallbackLogEntry.offsets mapping. */
function offsetsByKey(offsets) {
  /** @type {Record<string, string>} */
  const out = {};
  for (const [partition, offset] of offsets.entries()) out[offsetKey(partition)] = BigInt(offset).toString();
  return out;
}

/** Log one step as a `listener_action` entry, its read partitions sorted. */
function logStep(log, clientId, method, partitions, kind, { assignment, offsets }, error) {
  const resultPartitions =
    assignment === undefined
      ? []
      : [...assignment].sort((a, b) => (a.topic === b.topic ? a.partition - b.partition : a.topic < b.topic ? -1 : 1));
  log.append(clientId, KIND_LISTENER_ACTION, logPartitions(partitions), offsets || {}, error, {
    method,
    step: STEP_NAMES.get(kind),
    resultPartitions: resultPartitions.map(tpToProto),
  });
}

/**
 * A real ConsumerRebalanceListener that logs each invocation, then runs the
 * pending ListenerAction's script, if any, on `consumer` (python's
 * LoggingRebalanceListener and AsyncActionLoggingRebalanceListener).
 * `onPartitionsLost` is its own method, not left to Java's default of
 * revoking, so a lost callback is told apart from a revoke in the log. A
 * method with no script returns undefined, Java's void, and one with a
 * script the Promise of its run, which the client awaits before the
 * rebalance goes on.
 */
function makeLoggingListener(log, clientId, consumer, action) {
  const method = (kind) =>
    function ({ partitions }) {
      log.append(clientId, kind, logPartitions(partitions), {}, null);
      if (action === null || !action.has(kind)) return undefined;
      return action.run(consumer, log, clientId, kind, partitions);
    };
  return {
    onPartitionsRevoked: method(KIND_REVOKED),
    onPartitionsAssigned: method(KIND_ASSIGNED),
    onPartitionsLost: method(KIND_LOST),
  };
}

/**
 * A real OffsetCommitCallback recording the committed offsets (python's
 * `make_logging_commit_callback`): `offsets` is null when Java passes null,
 * logged as no partition.
 */
function makeLoggingCommitCallback(log, clientId) {
  return ({ offsets, exception }) => {
    const entries = offsets === null ? [] : [...offsets.entries()];
    log.append(
      clientId,
      KIND_COMMIT,
      entries.map(([partition]) => tpToProto(partition)),
      Object.fromEntries(entries.map(([partition, oam]) => [offsetKey(partition), oam.offset.toString()])),
      exception,
    );
  };
}

/**
 * The callback of a commitAsync({ offsets }) the harness sends without one:
 * Java has no commitAsync(Map) overload, only commitAsync(Map, callback), and
 * this client refuses a null callback there (python's
 * `ignore_commit_completion`).
 */
function ignoreCommitCompletion() {}

module.exports = {
  GroupMetadataStore,
  KIND_ASSIGNED,
  KIND_COMMIT,
  KIND_LISTENER_ACTION,
  KIND_LOST,
  KIND_REVOKED,
  ListenerAction,
  closeOptionsFromProto,
  consumerTimeout,
  currentLagResponse,
  durationOfMs,
  groupMetadataToProto,
  ignoreCommitCompletion,
  makeLoggingCommitCallback,
  makeLoggingListener,
  oamToProto,
  oatToProto,
  protoOffsetsToMap,
  recordToProto,
  subscribeOptions,
  tp,
  tpToProto,
  tps,
  unknownConsumer,
  withTimeout,
};
