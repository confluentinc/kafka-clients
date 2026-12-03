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

// The admin client's leader, reassignment and offset RPCs (private):
// electLeaders, alterPartitionReassignments, listPartitionReassignments and
// listOffsets, as src/internal/admin_calls.ts has the others. Each checks the
// call's form and its arguments, runs the RPC and builds its Result from the
// native result's futures, as Python's confluent_kafka/admin/_conversions.py
// composes them.

// eslint-disable-next-line @typescript-eslint/no-require-imports -- src/internal/native.ts is an `export =` module, which TypeScript imports this way
import native = require('./native');
import { JavaForms, kind } from './args';
import { adminFuture, adminFutures } from './admin_result';
import type { AdminHandle } from './admin_result';
import { instancesOf, optionSetters, rpcForms, throwKept, voidOf } from './admin_calls';
import { checkLong } from './java_number';
import { ElectionType } from '../common/election_type';
import { IsolationLevel } from '../common/isolation_level';
import { TopicPartition } from '../common/topic_partition';
import { TopicPartitionMap } from '../common/topic_partition_map';
import type { KafkaFuture } from '../common/kafka_future';
import { AbstractOptions } from '../admin/abstract_options';
import { AlterPartitionReassignmentsOptions } from '../admin/alter_partition_reassignments_options';
import { AlterPartitionReassignmentsResult } from '../admin/alter_partition_reassignments_result';
import { ElectLeadersOptions } from '../admin/elect_leaders_options';
import { ElectLeadersResult } from '../admin/elect_leaders_result';
import { ListOffsetsOptions } from '../admin/list_offsets_options';
import { ListOffsetsResult } from '../admin/list_offsets_result';
import { ListPartitionReassignmentsOptions } from '../admin/list_partition_reassignments_options';
import { ListPartitionReassignmentsResult } from '../admin/list_partition_reassignments_result';
import { NewPartitionReassignment } from '../admin/new_partition_reassignment';
import { OffsetSpec } from '../admin/offset_spec';
import { PartitionReassignment } from '../admin/partition_reassignment';

const ELECT_LEADERS_FORMS = rpcForms('electLeaders', ['electionType', 'partitions'], ElectLeadersOptions);
const ALTER_PARTITION_REASSIGNMENTS_FORMS = rpcForms('alterPartitionReassignments', ['reassignments'], AlterPartitionReassignmentsOptions);
// Java's (), (partitions), (partitions, options), (options), and the abstract
// (Optional<Set> partitions, options), whose empty Optional is a null
// `partitions`.
const LIST_PARTITION_REASSIGNMENTS_FORMS = new JavaForms(
  'listPartitionReassignments',
  [[], ['partitions'], ['partitions', 'options'], ['options']],
  {
    bareTypes: {
      partitions: (value) => value !== null && typeof value === 'object' && !(value instanceof AbstractOptions),
      options: (value) => value === null || value instanceof ListPartitionReassignmentsOptions,
    },
  },
);
const LIST_OFFSETS_FORMS = rpcForms('listOffsets', ['topicPartitionOffsets'], ListOffsetsOptions);

/**
 * A partition the addon read as `[topic, partition]`.
 *
 * @param raw - the pair
 * @returns the partition
 */
export function topicPartitionOf(raw: unknown): TopicPartition {
  const [topic, partition] = raw as [string, number];
  return new TopicPartition({ topic, partition });
}

/**
 * The kept check of a `TopicPartition` with a null topic, which Java takes:
 * the addon builds each partition through the FFI's
 * `kafka_common_TopicPartition_new`, which refuses it. Goes when: the FFI
 * takes a null topic. Null options are reported first, as Java reads them
 * before it fails on the topic.
 *
 * @param forms - the RPC's forms, or null for a call that reads no options
 * @param args - the call's argument
 * @param name - the parameter
 * @throws `TypeError` "options must not be null", or else the check's
 */
export function throwNullTopic(forms: JavaForms | null, args: unknown, name: string): never {
  const message = `${name} must not contain a TopicPartition with a null topic`;
  if (forms === null) throw new TypeError(message);
  throwKept(forms, args, message);
}

/**
 * The partitions of a Java `Set<TopicPartition>` (any iterable), for the
 * addon, each once: a null set, and a null element, stay null, for the FFI
 * to report.
 *
 * @param value - the partitions given
 * @param name - the RPC's parameter
 * @param forms - the RPC's forms, for the kept check's order (throwNullTopic)
 * @param args - the call's argument
 * @returns the `[topic, partition]` pairs, or null
 * @throws `TypeError` for a string, a partition with a null topic, or another value
 */
export function partitionPairs(
  value: unknown,
  name: string,
  forms: JavaForms | null,
  args: unknown,
): Array<[string, number] | null> | null {
  const given = instancesOf(value, name, TopicPartition);
  if (given === null) return null;
  const seen = new TopicPartitionMap<true>();
  let sawNull = false;
  const out: Array<[string, number] | null> = [];
  for (const tp of given) {
    if (tp === null) {
      if (!sawNull) out.push(null);
      sawNull = true;
      continue;
    }
    if (seen.has(tp)) continue;
    seen.set(tp, true);
    if (tp.topic === null) throwNullTopic(forms, args, name);
    out.push([tp.topic, tp.partition]);
  }
  return out;
}

/**
 * A partition's key, for the addon: a null key stays null, for the FFI to
 * report.
 *
 * @param tp - the partition
 * @param name - the RPC's parameter
 * @param forms - the RPC's forms, for the kept check's order (throwNullTopic)
 * @param args - the call's argument
 * @returns the `[topic, partition]` pair, or null
 * @throws `TypeError` for a partition with a null topic
 */
export function partitionKey(tp: TopicPartition | null, name: string, forms: JavaForms | null, args: unknown): [string, number] | null {
  if (tp === null) return null;
  if (tp.topic === null) throwNullTopic(forms, args, name);
  return [tp.topic, tp.partition];
}

/**
 * The entries of a `TopicPartitionMap` an RPC takes: a null map stays null,
 * for the FFI to report.
 *
 * @param value - the map given
 * @param name - the RPC's parameter
 * @returns its entries, or null
 * @throws `TypeError` for another value
 */
export function topicPartitionMapEntries(value: unknown, name: string): Array<[TopicPartition | null, unknown]> | null {
  if (value === null) return null;
  if (!(value instanceof TopicPartitionMap)) {
    throw new TypeError(`${name} must be a TopicPartitionMap, not ${kind(value)}: build one with new TopicPartitionMap()`);
  }
  return [...(value as TopicPartitionMap<unknown>)];
}

/**
 * A spec in the C enum's order (native/admin_values.c, offset_spec_of): the
 * subclass, as Java's `KafkaAdminClient.getOffsetFromSpec` reads it, any
 * other spec, null included (its `instanceof` chain's fall-through), as the
 * latest offset.
 *
 * @param spec - the spec
 * @returns the spec's number, and its timestamp
 */
export function offsetSpecFields(spec: OffsetSpec | null): [number, bigint] {
  if (spec instanceof OffsetSpec.TimestampSpec) return [6, spec.internalTimestamp()];
  if (spec instanceof OffsetSpec.EarliestSpec) return [0, 0n];
  if (spec instanceof OffsetSpec.MaxTimestampSpec) return [2, 0n];
  if (spec instanceof OffsetSpec.EarliestLocalSpec) return [3, 0n];
  if (spec instanceof OffsetSpec.LatestTieredSpec) return [4, 0n];
  if (spec instanceof OffsetSpec.EarliestPendingUploadSpec) return [5, 0n];
  return [1, 0n];
}

/**
 * `electLeaders(electionType, partitions)` and `electLeaders(electionType,
 * partitions, options)`, null partitions for every partition.
 *
 * @param handle - the client's handle
 * @param args - the call's argument
 * @param count - how many arguments the call passed
 * @returns the result
 */
export function electLeaders(handle: AdminHandle, args: unknown, count: number): ElectLeadersResult {
  ELECT_LEADERS_FORMS.match(args, count);
  const electionType = ELECT_LEADERS_FORMS.value(args, 'electionType');
  // A null type goes to the FFI, which reports it.
  if (electionType !== null && !(electionType instanceof ElectionType))
    throw new TypeError(`electionType must be an ElectionType, not ${kind(electionType)}`);
  // Null partitions are every partition; a null element is the FFI's to
  // report.
  const partitions = partitionPairs(ELECT_LEADERS_FORMS.value(args, 'partitions'), 'partitions', ELECT_LEADERS_FORMS, args);
  const box = native.adminElectLeaders(
    handle,
    electionType === null ? null : electionType.ordinal(),
    partitions,
    optionSetters(ELECT_LEADERS_FORMS, args, ElectLeadersOptions),
  );
  return ElectLeadersResult.internalCreate(
    adminFuture(handle, box, 'partitions', null, (raw) => {
      const out = new TopicPartitionMap<Error | null>();
      for (const [key, error] of raw as Array<[unknown, Error | null]>) out.set(topicPartitionOf(key), error);
      return out;
    }),
  );
}

/**
 * `alterPartitionReassignments(reassignments)` and its form with the options,
 * the map a TopicPartitionMap whose null value cancels.
 *
 * @param handle - the client's handle
 * @param args - the call's argument
 * @param count - how many arguments the call passed
 * @returns the result
 */
export function alterPartitionReassignments(handle: AdminHandle, args: unknown, count: number): AlterPartitionReassignmentsResult {
  ALTER_PARTITION_REASSIGNMENTS_FORMS.match(args, count);
  // A null map, or a null key, goes to the FFI, which reports it.
  const given = topicPartitionMapEntries(ALTER_PARTITION_REASSIGNMENTS_FORMS.value(args, 'reassignments'), 'reassignments');
  let entries: Array<[[string, number] | null, number[] | null]> | null = null;
  if (given !== null) {
    entries = [];
    for (const [tp, reassignment] of given) {
      const key = partitionKey(tp, 'reassignments', ALTER_PARTITION_REASSIGNMENTS_FORMS, args);
      if (reassignment === null) {
        entries.push([key, null]);
        continue;
      }
      if (!(reassignment instanceof NewPartitionReassignment)) {
        throw new TypeError(`reassignments must map to NewPartitionReassignment or null, not ${kind(reassignment)}`);
      }
      entries.push([key, reassignment.targetReplicas()]);
    }
  }
  const box = native.adminAlterPartitionReassignments(
    handle,
    entries,
    optionSetters(ALTER_PARTITION_REASSIGNMENTS_FORMS, args, AlterPartitionReassignmentsOptions),
  );
  const futures = adminFutures(handle, box, 'values', topicPartitionOf, voidOf) ?? [];
  return AlterPartitionReassignmentsResult.internalCreate(new TopicPartitionMap<KafkaFuture<void>>(futures));
}

/**
 * `listPartitionReassignments()` and its forms with the partitions and the
 * options; null partitions given with the options (Java's empty `Optional`)
 * list every partition.
 *
 * @param handle - the client's handle
 * @param args - the call's argument
 * @param count - how many arguments the call passed
 * @returns the result
 */
export function listPartitionReassignments(handle: AdminHandle, args: unknown, count: number): ListPartitionReassignmentsResult {
  const form = LIST_PARTITION_REASSIGNMENTS_FORMS.match(args, count);
  let partitions: Array<[string, number] | null> | null = null;
  // Java's (Set) form calls Optional.of(partitions), which refuses null: it
  // goes to the FFI's (partitions) entry point, which reports it; the
  // (partitions, options) form, Java's (Optional<Set>, options), reads null
  // as empty.
  let nullSet = false;
  if (form === 1 || form === 2) {
    const given = LIST_PARTITION_REASSIGNMENTS_FORMS.value(args, 'partitions');
    nullSet = given === null && form === 1;
    partitions = partitionPairs(given, 'partitions', LIST_PARTITION_REASSIGNMENTS_FORMS, args);
  }
  const box = native.adminListPartitionReassignments(
    handle,
    partitions,
    nullSet,
    optionSetters(LIST_PARTITION_REASSIGNMENTS_FORMS, args, ListPartitionReassignmentsOptions),
  );
  return ListPartitionReassignmentsResult.internalCreate(
    adminFuture(handle, box, 'reassignments', null, (raw) => {
      const out = new TopicPartitionMap<PartitionReassignment>();
      for (const [key, f] of raw as Array<[unknown, { replicas: number[]; addingReplicas: number[]; removingReplicas: number[] }]>) {
        out.set(topicPartitionOf(key), new PartitionReassignment(f));
      }
      return out;
    }),
  );
}

/** A partition's listed offset as the addon reads it. */
interface ListOffsetsFields {
  offset: bigint;
  timestamp: bigint;
  leaderEpoch: number | null;
}

/**
 * `listOffsets(topicPartitionOffsets)` and its form with the options, the map
 * a TopicPartitionMap of OffsetSpec.
 *
 * @param handle - the client's handle
 * @param args - the call's argument
 * @param count - how many arguments the call passed
 * @returns the result
 */
export function listOffsets(handle: AdminHandle, args: unknown, count: number): ListOffsetsResult {
  LIST_OFFSETS_FORMS.match(args, count);
  const partitions: Array<TopicPartition | null> = [];
  // Java's newFuture copies the keys into an unmodifiable map, which refuses
  // a null key; it reads options.timeoutMs() next, and the topics and specs
  // only when it builds the requests. A null map, or a null key, goes to the
  // FFI, which reports it.
  const given = topicPartitionMapEntries(LIST_OFFSETS_FORMS.value(args, 'topicPartitionOffsets'), 'topicPartitionOffsets');
  let rows: Array<[[string, number] | null, number, bigint]> | null = null;
  if (given !== null) {
    rows = [];
    for (const [tp, spec] of given) {
      const key = partitionKey(tp, 'topicPartitionOffsets', LIST_OFFSETS_FORMS, args);
      // A null spec is Java's getOffsetFromSpec fall-through: the latest offset.
      if (spec !== null && !(spec instanceof OffsetSpec))
        throw new TypeError(`topicPartitionOffsets must map to OffsetSpec, not ${kind(spec)}`);
      const [specNumber, timestamp] = offsetSpecFields(spec);
      partitions.push(tp);
      rows.push([key, specNumber, checkLong(timestamp, 'timestamp')]);
    }
  }
  const options = LIST_OFFSETS_FORMS.value(args, 'options');
  let readCommitted = false;
  if (options instanceof ListOffsetsOptions) {
    const level = options.isolationLevel();
    // Java's request builder dereferences it; the addon builds the options
    // through kafka_admin_ListOffsetsOptions_with_isolation_level, which
    // refuses it. Goes when: the FFI takes a null isolation level.
    if (level === null) throwKept(LIST_OFFSETS_FORMS, args, 'ListOffsetsOptions.isolationLevel must not be null');
    readCommitted = level === IsolationLevel.READ_COMMITTED;
  }
  const box = native.adminListOffsets(handle, rows, readCommitted, optionSetters(LIST_OFFSETS_FORMS, args, ListOffsetsOptions));
  const futures = new TopicPartitionMap<KafkaFuture<ListOffsetsResult.ListOffsetsResultInfo>>();
  for (const [i, tp] of partitions.entries()) {
    futures.set(
      tp,
      adminFuture(
        handle,
        box,
        'partition_result',
        (rows as Array<[[string, number], number, bigint]>)[i][0],
        (raw) => new ListOffsetsResult.ListOffsetsResultInfo(raw as ListOffsetsFields),
      ),
    );
  }
  return new ListOffsetsResult(futures);
}
