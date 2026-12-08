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

// The admin client's config and log-dir RPCs (private): describeConfigs,
// incrementalAlterConfigs, listConfigResources, describeLogDirs,
// alterReplicaLogDirs and describeReplicaLogDirs, as src/internal/admin_calls.ts
// has the others. Each checks the call's form and its arguments, runs the RPC
// and builds its Result from the native result's futures, as Python's
// confluent_kafka/admin/_conversions.py composes them.

// eslint-disable-next-line @typescript-eslint/no-require-imports -- src/internal/native.ts is an `export =` module, which TypeScript imports this way
import native = require('./native');
import { JavaForms, kind } from './args';
import { adminFuture, adminFutures } from './admin_result';
import type { AdminHandle } from './admin_result';
import { configOf, instancesOf, optionSetters, rpcForms, voidOf, throwKept } from './admin_calls';
import { checkInt } from './java_number';
import { ConfigResource } from '../common/config/config_resource';
import { ConfigResourceMap } from '../common/config/config_resource_map';
import { ApiError } from '../common/errors/api_error';
import { TopicPartition } from '../common/topic_partition';
import { TopicPartitionMap } from '../common/topic_partition_map';
import { TopicPartitionReplica } from '../common/topic_partition_replica';
import { TopicPartitionReplicaMap } from '../common/topic_partition_replica_map';
import type { KafkaFuture } from '../common/kafka_future';
import { AlterConfigOp } from '../admin/alter_config_op';
import { AlterConfigsOptions } from '../admin/alter_configs_options';
import { AlterConfigsResult } from '../admin/alter_configs_result';
import { AlterReplicaLogDirsOptions } from '../admin/alter_replica_log_dirs_options';
import { AlterReplicaLogDirsResult } from '../admin/alter_replica_log_dirs_result';
import type { Config } from '../admin/config';
import { DescribeConfigsOptions } from '../admin/describe_configs_options';
import { DescribeConfigsResult } from '../admin/describe_configs_result';
import { DescribeLogDirsOptions } from '../admin/describe_log_dirs_options';
import { DescribeLogDirsResult } from '../admin/describe_log_dirs_result';
import { DescribeReplicaLogDirsOptions } from '../admin/describe_replica_log_dirs_options';
import { DescribeReplicaLogDirsResult } from '../admin/describe_replica_log_dirs_result';
import { ListConfigResourcesOptions } from '../admin/list_config_resources_options';
import { ListConfigResourcesResult } from '../admin/list_config_resources_result';
import { LogDirDescription } from '../admin/log_dir_description';
import { ReplicaInfo } from '../admin/replica_info';

const DESCRIBE_CONFIGS_FORMS = rpcForms('describeConfigs', ['resources'], DescribeConfigsOptions);
const INCREMENTAL_ALTER_CONFIGS_FORMS = rpcForms('incrementalAlterConfigs', ['configs'], AlterConfigsOptions);
// Java's listConfigResources() and listConfigResources(configResourceTypes, options) only.
const LIST_CONFIG_RESOURCES_FORMS = new JavaForms('listConfigResources', [[], ['configResourceTypes', 'options']]);
const DESCRIBE_LOG_DIRS_FORMS = rpcForms('describeLogDirs', ['brokers'], DescribeLogDirsOptions);
const ALTER_REPLICA_LOG_DIRS_FORMS = rpcForms('alterReplicaLogDirs', ['replicaAssignment'], AlterReplicaLogDirsOptions);
const DESCRIBE_REPLICA_LOG_DIRS_FORMS = rpcForms('describeReplicaLogDirs', ['replicas'], DescribeReplicaLogDirsOptions);

/**
 * A resource the addon read as `[typeOrdinal, name]`.
 *
 * @param raw - the pair
 * @returns the resource
 */
export function configResourceOf(raw: unknown): ConfigResource {
  const [ordinal, name] = raw as [number, string];
  return new ConfigResource({ type: ConfigResource.Type.values()[ordinal], name });
}

/**
 * A resource, for the addon: `[typeId, name]`, Java's byte id.
 *
 * @param resource - the resource
 * @returns its fields
 */
function configResourceFields(resource: ConfigResource): [number, string] {
  return [resource.type().id(), resource.name()];
}

/**
 * A replica the addon read as `[topic, partition, brokerId]`.
 *
 * @param raw - the triple
 * @returns the replica
 */
export function topicPartitionReplicaOf(raw: unknown): TopicPartitionReplica {
  const [topic, partition, brokerId] = raw as [string, number, number];
  return new TopicPartitionReplica({ topic, partition, brokerId });
}

/**
 * A replica, for the addon: `[topic, partition, brokerId]`.
 *
 * @param replica - the replica
 * @returns its fields
 */
function topicPartitionReplicaFields(replica: TopicPartitionReplica): [string, number, number] {
  return [replica.topic(), replica.partition(), replica.brokerId()];
}

/** A log directory's description as the addon reads it. */
interface LogDirFields {
  error: unknown;
  replicaInfos: Array<[[string, number], { size: bigint; offsetLag: bigint; isFuture: boolean }]>;
  totalBytes: bigint;
  usableBytes: bigint;
  isCordoned: boolean;
}

/**
 * A broker's log directories the addon read, `[[path, fields]]`, as Java's
 * `Map<String, LogDirDescription>`.
 *
 * @param raw - the directories
 * @returns the descriptions, by path
 */
export function logDirDescriptionsOf(raw: unknown): Map<string, LogDirDescription> {
  const out = new Map<string, LogDirDescription>();
  for (const [path, f] of raw as Array<[string, LogDirFields]>) {
    const infos = new TopicPartitionMap<ReplicaInfo>();
    for (const [[topic, partition], info] of f.replicaInfos) {
      infos.set(new TopicPartition({ topic, partition }), new ReplicaInfo(info));
    }
    out.set(
      path,
      new LogDirDescription({
        error: f.error as ApiError | null,
        replicaInfos: infos,
        totalBytes: f.totalBytes,
        usableBytes: f.usableBytes,
        isCordoned: f.isCordoned,
      }),
    );
  }
  return out;
}

/** A replica's log directories as the addon reads them. */
interface ReplicaLogDirFields {
  currentReplicaLogDir: string | null;
  currentReplicaOffsetLag: bigint;
  futureReplicaLogDir: string | null;
  futureReplicaOffsetLag: bigint;
}

/**
 * A replica's log directories the addon read.
 *
 * @param raw - the fields
 * @returns the information
 */
function replicaLogDirInfoOf(raw: unknown): DescribeReplicaLogDirsResult.ReplicaLogDirInfo {
  const f = raw as ReplicaLogDirFields;
  return DescribeReplicaLogDirsResult.ReplicaLogDirInfo.internalCreate(
    f.currentReplicaLogDir,
    f.currentReplicaOffsetLag,
    f.futureReplicaLogDir,
    f.futureReplicaOffsetLag,
  );
}

/**
 * Whether `value` is an iterable that is not a string.
 *
 * @param value - the value given
 * @returns whether it is one
 */
function isIterable(value: unknown): value is Iterable<unknown> {
  return value !== null && typeof value === 'object' && typeof (value as { [Symbol.iterator]?: unknown })[Symbol.iterator] === 'function';
}

/**
 * `describeConfigs(resources)` and `describeConfigs(resources, options)`.
 *
 * @param handle - the client's handle
 * @param args - the call's argument
 * @param count - how many arguments the call passed
 * @returns the result
 */
export function describeConfigs(handle: AdminHandle, args: unknown, count: number): DescribeConfigsResult {
  DESCRIBE_CONFIGS_FORMS.match(args, count);
  const resources =
    instancesOf(DESCRIBE_CONFIGS_FORMS.value(args, 'resources'), 'resources', ConfigResource)?.map((r) =>
      r === null ? null : configResourceFields(r),
    ) ?? null;
  const box = native.adminDescribeConfigs(handle, resources, optionSetters(DESCRIBE_CONFIGS_FORMS, args, DescribeConfigsOptions));
  const futures = adminFutures(handle, box, 'values', configResourceOf, (raw) => configOf(raw) as Config) ?? [];
  return DescribeConfigsResult.internalCreate(new ConfigResourceMap<KafkaFuture<Config>>(futures));
}

/**
 * `incrementalAlterConfigs(configs)` and `incrementalAlterConfigs(configs,
 * options)`, the map a ConfigResourceMap of iterables of AlterConfigOp.
 *
 * @param handle - the client's handle
 * @param args - the call's argument
 * @param count - how many arguments the call passed
 * @returns the result
 */
export function incrementalAlterConfigs(handle: AdminHandle, args: unknown, count: number): AlterConfigsResult {
  INCREMENTAL_ALTER_CONFIGS_FORMS.match(args, count);
  const configs = INCREMENTAL_ALTER_CONFIGS_FORMS.value(args, 'configs');
  if (configs !== null && !(configs instanceof ConfigResourceMap)) {
    throw new TypeError(`configs must be a ConfigResourceMap, not ${kind(configs)}: build one with new ConfigResourceMap()`);
  }
  // A null map, key, operations list or operation goes to the FFI, which
  // reports it.
  let entries: Array<[[number, string] | null, Array<[number, string, string | null] | null> | null]> | null = null;
  if (configs !== null) {
    entries = [];
    for (const [resource, ops] of configs as ConfigResourceMap<unknown>) {
      if (ops !== null && (typeof ops === 'string' || !isIterable(ops)))
        throw new TypeError(`configs must map to iterables of AlterConfigOp, not ${kind(ops)}`);
      let rows: Array<[number, string, string | null] | null> | null = null;
      if (ops !== null) {
        rows = [];
        for (const op of ops) {
          if (op !== null && !(op instanceof AlterConfigOp))
            throw new TypeError(`configs must contain only AlterConfigOp, not ${kind(op)}`);
          if (op === null) {
            rows.push(null);
            continue;
          }
          const entry = op.configEntry();
          const opType = op.opType();
          // The addon builds the AlterConfigOp, whose FFI constructor refuses
          // a null entry or type, which Java takes. Goes when: the FFI's
          // kafka_admin_AlterConfigOp_new takes them.
          if (entry === null)
            throwKept(INCREMENTAL_ALTER_CONFIGS_FORMS, args, 'configs must not contain an AlterConfigOp with a null configEntry');
          if (opType === null)
            throwKept(INCREMENTAL_ALTER_CONFIGS_FORMS, args, 'configs must not contain an AlterConfigOp with a null opType');
          rows.push([opType.id(), entry.name(), entry.value()]);
        }
      }
      entries.push([resource === null ? null : configResourceFields(resource), rows]);
    }
  }
  const box = native.adminIncrementalAlterConfigs(
    handle,
    entries,
    optionSetters(INCREMENTAL_ALTER_CONFIGS_FORMS, args, AlterConfigsOptions),
  );
  const futures = adminFutures(handle, box, 'values', configResourceOf, voidOf) ?? [];
  return AlterConfigsResult.internalCreate(new ConfigResourceMap<KafkaFuture<void>>(futures));
}

/**
 * `listConfigResources()` and `listConfigResources(configResourceTypes,
 * options)`.
 *
 * @param handle - the client's handle
 * @param args - the call's argument
 * @param count - how many arguments the call passed
 * @returns the result
 */
export function listConfigResources(handle: AdminHandle, args: unknown, count: number): ListConfigResourcesResult {
  const form = LIST_CONFIG_RESOURCES_FORMS.match(args, count);
  // A null set, or a null type, goes to the FFI, which reports it.
  let typeIds: Array<number | null> | null = [];
  if (form === 1) {
    const types = LIST_CONFIG_RESOURCES_FORMS.value(args, 'configResourceTypes');
    if (types !== null && (typeof types === 'string' || !isIterable(types))) {
      throw new TypeError(`configResourceTypes must be an iterable of ConfigResource.Type, not ${kind(types)}`);
    }
    if (types === null) typeIds = null;
    else {
      const ids = new Set<number | null>();
      for (const t of types) {
        if (t !== null && !(t instanceof ConfigResource.Type)) {
          throw new TypeError(`configResourceTypes must contain only ConfigResource.Type, not ${kind(t)}`);
        }
        ids.add(t === null ? null : t.id());
      }
      typeIds = [...ids];
    }
  }
  const box = native.adminListConfigResources(
    handle,
    typeIds,
    optionSetters(LIST_CONFIG_RESOURCES_FORMS, args, ListConfigResourcesOptions),
  );
  return ListConfigResourcesResult.internalCreate(adminFuture(handle, box, 'all', null, (raw) => (raw as unknown[]).map(configResourceOf)));
}

/**
 * `describeLogDirs(brokers)` and `describeLogDirs(brokers, options)`.
 *
 * @param handle - the client's handle
 * @param args - the call's argument
 * @param count - how many arguments the call passed
 * @returns the result
 */
export function describeLogDirs(handle: AdminHandle, args: unknown, count: number): DescribeLogDirsResult {
  DESCRIBE_LOG_DIRS_FORMS.match(args, count);
  const given = DESCRIBE_LOG_DIRS_FORMS.value(args, 'brokers');
  if (given !== null && (typeof given === 'string' || !isIterable(given)))
    throw new TypeError(`brokers must be an iterable of numbers, not ${kind(given)}`);
  // A null list, or a null broker id, goes to the FFI, which reports it.
  const brokers: Array<number | null> | null =
    given === null ? null : [...given].map((b) => (b === null ? null : checkInt(b, 'a broker id')));
  const box = native.adminDescribeLogDirs(handle, brokers, optionSetters(DESCRIBE_LOG_DIRS_FORMS, args, DescribeLogDirsOptions));
  const futures = adminFutures(handle, box, 'descriptions', (raw) => raw as number, logDirDescriptionsOf) ?? [];
  return DescribeLogDirsResult.internalCreate(new Map(futures));
}

/**
 * `alterReplicaLogDirs(replicaAssignment)` and
 * `alterReplicaLogDirs(replicaAssignment, options)`, the map a
 * TopicPartitionReplicaMap of log directories.
 *
 * @param handle - the client's handle
 * @param args - the call's argument
 * @param count - how many arguments the call passed
 * @returns the result
 */
export function alterReplicaLogDirs(handle: AdminHandle, args: unknown, count: number): AlterReplicaLogDirsResult {
  ALTER_REPLICA_LOG_DIRS_FORMS.match(args, count);
  const assignment = ALTER_REPLICA_LOG_DIRS_FORMS.value(args, 'replicaAssignment');
  if (assignment !== null && !(assignment instanceof TopicPartitionReplicaMap)) {
    throw new TypeError(
      `replicaAssignment must be a TopicPartitionReplicaMap, not ${kind(assignment)}: build one with new TopicPartitionReplicaMap()`,
    );
  }
  // A null map, or a null replica, goes to the FFI, which reports it.
  let entries: Array<[[string, number, number] | null, string | null]> | null = null;
  if (assignment !== null) {
    entries = [];
    for (const [replica, dir] of assignment as TopicPartitionReplicaMap<unknown>) {
      if (dir !== null && typeof dir !== 'string') throw new TypeError(`replicaAssignment must map to strings, not ${kind(dir)}`);
      entries.push([replica === null ? null : topicPartitionReplicaFields(replica), dir]);
    }
  }
  const box = native.adminAlterReplicaLogDirs(
    handle,
    entries,
    optionSetters(ALTER_REPLICA_LOG_DIRS_FORMS, args, AlterReplicaLogDirsOptions),
  );
  const futures = adminFutures(handle, box, 'values', topicPartitionReplicaOf, voidOf) ?? [];
  return AlterReplicaLogDirsResult.internalCreate(new TopicPartitionReplicaMap<KafkaFuture<void>>(futures));
}

/**
 * `describeReplicaLogDirs(replicas)` and `describeReplicaLogDirs(replicas,
 * options)`.
 *
 * @param handle - the client's handle
 * @param args - the call's argument
 * @param count - how many arguments the call passed
 * @returns the result
 */
export function describeReplicaLogDirs(handle: AdminHandle, args: unknown, count: number): DescribeReplicaLogDirsResult {
  DESCRIBE_REPLICA_LOG_DIRS_FORMS.match(args, count);
  const replicas =
    instancesOf(DESCRIBE_REPLICA_LOG_DIRS_FORMS.value(args, 'replicas'), 'replicas', TopicPartitionReplica)?.map((r) =>
      r === null ? null : topicPartitionReplicaFields(r),
    ) ?? null;
  const box = native.adminDescribeReplicaLogDirs(
    handle,
    replicas,
    optionSetters(DESCRIBE_REPLICA_LOG_DIRS_FORMS, args, DescribeReplicaLogDirsOptions),
  );
  const futures = adminFutures(handle, box, 'values', topicPartitionReplicaOf, replicaLogDirInfoOf) ?? [];
  return DescribeReplicaLogDirsResult.internalCreate(
    new TopicPartitionReplicaMap<KafkaFuture<DescribeReplicaLogDirsResult.ReplicaLogDirInfo>>(futures),
  );
}
