#!/usr/bin/env node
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

// Translated from org.apache.kafka.tools.VerifiableConsumer, over the
// @confluentinc/kafka-javascript consumer (the twin of
// python/verifiable_clients/verifiable_consumer.py).
//
// Command line consumer designed for system testing. It outputs consumer
// events to stdout as JSON formatted objects. The "name" field in each JSON
// event identifies the event type. The following events are currently
// supported:
//
// - partitions_revoked: outputs the partitions revoked through
//   ConsumerRebalanceListener.onPartitionsRevoked;
// - partitions_assigned: outputs the partitions assigned through
//   ConsumerRebalanceListener.onPartitionsAssigned;
// - records_consumed: contains a summary of records consumed in a single call
//   to KafkaConsumer.poll;
// - record_data: contains the key, value and offset of every record consumed,
//   with --verbose;
// - offsets_committed: the result of every offset commit (only applicable when
//   auto-commit is not enabled);
// - startup_complete, shutdown_requested, shutdown_complete: the tool's
//   lifecycle.
//
// The JSON is Java's: the same event names, field names and field order,
// since that is what the ducktape VerifiableConsumer service parses. The
// client implements only the KIP-848 `consumer` group protocol, so
// `--group-protocol classic`, Java's default, fails when the consumer is
// built. Run as `node verifiable_consumer.js --bootstrap-server host:9092
// --topic t --group-id g --group-protocol consumer`.
//
// Java's poll, commitSync and close block; here they return Promises, which
// the loop awaits. The listener and the commit callback run on the JS thread,
// inside the consumer call that delivers them, as Java runs them on the
// thread inside poll().

const {
  ArgumentParser,
  ArgumentParserError,
  HelpRequested,
  ShutdownHook,
  errorMessage,
  event,
  loadProps,
  logger,
  printJson,
  printLine,
} = require('./_common');

const { IllegalArgumentError } = require('@confluentinc/kafka-javascript');
const { TopicPartitionMap } = require('@confluentinc/kafka-javascript/common');
const { FencedInstanceIdError, WakeupError } = require('@confluentinc/kafka-javascript/common/errors');
const { StringDeserializer } = require('@confluentinc/kafka-javascript/common/serialization');
const { CloseOptions, KafkaConsumer, OffsetAndMetadata } = require('@confluentinc/kafka-javascript/consumer');

const log = logger('verifiable_consumer');

const DEFAULT_GROUP_PROTOCOL = 'classic';
const GROUP_PROTOCOLS = ['CLASSIC', 'CONSUMER'];
const RANGE_ASSIGNOR = 'org.apache.kafka.clients.consumer.RangeAssignor';
const ROUND_ROBIN_ASSIGNOR = 'org.apache.kafka.clients.consumer.RoundRobinAssignor';

// Java's poll(Duration.ofMillis(Long.MAX_VALUE)): Infinity crosses as
// Long.MAX_VALUE ms.
const POLL_TIMEOUT = Infinity;

// How long startup_complete stays visible before shutdown_complete at the
// least (the Rust and Python tools' minimum; Java has no such delay). The
// ducktape service counts a node as started only between the two events, and
// polls for it. A consumer fenced on its first heartbeat (a static member whose
// group.instance.id is in use, as in test_fencing_static_consumer) closes in a
// few milliseconds, too fast for the poll to see, and the start gate times
// out; Java leaves a window of about 250 ms only through its slower shutdown.
// The consumer is closed before the wait, so it adds no group activity. The
// tests change it through `timing`.
const timing = {
  minStartupVisibleMs: 3000,
  now: () => performance.now(),
  sleep: (ms) => new Promise((resolve) => setTimeout(resolve, ms)),
};

/**
 * Java's GroupProtocol.of(name): the constant's name for `name` in any case,
 * throwing Java's valueOf error for an unknown one.
 */
function groupProtocolOf(name) {
  const constant = name.toUpperCase();
  if (!GROUP_PROTOCOLS.includes(constant)) {
    throw new IllegalArgumentError(`No enum constant org.apache.kafka.clients.consumer.GroupProtocol.${constant}`);
  }
  return constant;
}

function partitionData(tp) {
  return { topic: tp.topic, partition: tp.partition };
}

function startupComplete() {
  return event('startup_complete');
}

function shutdownRequested() {
  return event('shutdown_requested');
}

function shutdownComplete() {
  return event('shutdown_complete');
}

function partitionsRevoked(partitions) {
  return event('partitions_revoked', { partitions: [...partitions].map(partitionData) });
}

function partitionsAssigned(partitions) {
  return event('partitions_assigned', { partitions: [...partitions].map(partitionData) });
}

function recordSetSummary(tp, count, minOffset, maxOffset) {
  // Java's getter-derived property names: minOffset, maxOffset.
  return { ...partitionData(tp), count, minOffset, maxOffset };
}

function recordsConsumed(count, partitionSummaries) {
  return event('records_consumed', { count, partitions: partitionSummaries });
}

function recordData(record) {
  return event('record_data', {
    key: record.key,
    value: record.value,
    topic: record.topic,
    partition: record.partition,
    offset: record.offset,
  });
}

/**
 * @param {Iterable<[any, any]>} offsets the committed offsets, each partition with its OffsetAndMetadata
 * @param {string | null} error the error's message, or null
 * @param {boolean} success whether the commit succeeded
 */
function offsetsCommitted(offsets, error, success) {
  const data = event('offsets_committed', { offsets: [...offsets].map(([tp, om]) => ({ ...partitionData(tp), offset: om.offset })) });
  // Java's error() is @JsonInclude(NON_NULL): a null error is left out.
  if (error !== null) data.error = error;
  data.success = success;
  return data;
}

/**
 * The consuming loop, and its rebalance listener and commit callback, as
 * Java's `VerifiableConsumer implements OffsetCommitCallback,
 * ConsumerRebalanceListener`.
 */
class VerifiableConsumer {
  /**
   * @param {object} options
   * @param {any} options.consumer - the consumer, a `KafkaConsumer` (or a
   *   stand-in with the methods the tool calls)
   * @param {string} options.topic
   * @param {number} options.maxMessages - how many to consume; < 0 forever
   * @param {boolean} options.useAutoCommit
   * @param {boolean} options.useAsyncCommit
   * @param {boolean} options.verbose
   * @param {number} options.closeTimeoutMs
   */
  constructor({ consumer, topic, maxMessages, useAutoCommit, useAsyncCommit, verbose, closeTimeoutMs }) {
    // Java also takes the PrintStream to print to, always System.out.
    this.consumer = consumer;
    this.topic = topic;
    this.useAutoCommit = useAutoCommit;
    this.useAsyncCommit = useAsyncCommit;
    this.verbose = verbose;
    this.maxMessages = maxMessages;
    this.consumedMessages = 0;
    this.closeTimeoutMs = closeTimeoutMs;
  }

  hasMessageLimit() {
    return this.maxMessages >= 0;
  }

  isFinished() {
    return this.hasMessageLimit() && this.consumedMessages >= this.maxMessages;
  }

  /**
   * Print each partition's summary of `records`, and the records with
   * --verbose, up to the message limit; returns the offsets to commit.
   */
  onRecordsReceived(records) {
    const offsets = new TopicPartitionMap();
    const summaries = [];
    for (const tp of records.partitions()) {
      let partitionRecords = records.records({ partition: tp });
      if (this.hasMessageLimit() && this.consumedMessages + partitionRecords.length > this.maxMessages) {
        partitionRecords = partitionRecords.slice(0, this.maxMessages - this.consumedMessages);
      }
      if (partitionRecords.length === 0) continue;
      const minOffset = partitionRecords[0].offset;
      const maxOffset = partitionRecords[partitionRecords.length - 1].offset;
      offsets.set(tp, new OffsetAndMetadata(maxOffset + 1n));
      summaries.push(recordSetSummary(tp, partitionRecords.length, minOffset, maxOffset));
      if (this.verbose) {
        for (const record of partitionRecords) printJson(recordData(record));
      }
      this.consumedMessages += partitionRecords.length;
      if (this.isFinished()) break;
    }
    // The count is the whole poll's, not the records kept above.
    printJson(recordsConsumed(records.count(), summaries));
    return offsets;
  }

  /**
   * Java's OffsetCommitCallback.onComplete. The client passes null offsets for
   * a failed asynchronous commit, where Java's would dereference them;
   * createFromArgs never commits asynchronously.
   */
  onComplete({ offsets, exception }) {
    // Java's exception.getMessage(), left out when null.
    const success = exception === null;
    const error = success ? null : errorMessage(exception);
    printJson(offsetsCommitted(offsets === null ? [] : offsets.entries(), error, success));
  }

  onPartitionsAssigned({ partitions }) {
    printJson(partitionsAssigned(partitions));
  }

  onPartitionsRevoked({ partitions }) {
    printJson(partitionsRevoked(partitions));
  }

  // onPartitionsLost is not defined, as Java does not override it: the
  // listener's default reports lost partitions through onPartitionsRevoked.

  /** Java's commitSync(offsets), which reports its own outcome. */
  async commitSync(offsets) {
    try {
      await this.consumer.commitSync({ offsets });
      this.onComplete({ offsets, exception: null });
    } catch (error) {
      if (error instanceof WakeupError) {
        // we only call wakeup() once to close the consumer, so this recursion should be safe
        await this.commitSync(offsets);
        throw error;
      }
      if (error instanceof FencedInstanceIdError) throw error;
      this.onComplete({ offsets, exception: error });
    }
  }

  async run() {
    const started = timing.now();
    try {
      printJson(startupComplete());
      await this.consumer.subscribe({ topics: [this.topic], callback: this });
      while (!this.isFinished()) {
        const records = await this.consumer.poll({ timeout: POLL_TIMEOUT });
        const offsets = this.onRecordsReceived(records);
        if (!this.useAutoCommit) {
          if (this.useAsyncCommit) await this.consumer.commitAsync({ offsets, callback: (result) => this.onComplete(result) });
          else await this.commitSync(offsets);
        }
      }
    } catch (error) {
      if (error instanceof WakeupError) {
        // ignore, we are closing
        log.debug('Caught WakeupError because consumer is shutdown, ignore and terminate.');
      } else {
        // Log the error so it goes to the service log and not stdout
        log.error(`Error during processing, terminating consumer process: ${error && error.stack ? error.stack : error}`);
      }
    } finally {
      // Java lets an error closing end run() without shutdown_complete; it is
      // logged here and the shutdown still announced, as by the Rust and
      // Python tools.
      try {
        await this.consumer.close({ option: CloseOptions.timeout({ timeout: this.closeTimeoutMs }) });
      } catch (error) {
        log.error(`Error closing consumer: ${error && error.stack ? error.stack : error}`);
      }
      const remaining = timing.minStartupVisibleMs - (timing.now() - started);
      if (remaining > 0) await timing.sleep(remaining);
      printJson(shutdownComplete());
    }
  }

  /**
   * Java's close(), which the shutdown hook runs: announce the shutdown and
   * wake the consumer out of its poll. Java then waits for run() to finish;
   * here main awaits run() to its end before the tool exits.
   */
  close() {
    try {
      printJson(shutdownRequested());
    } finally {
      // The loop waits in poll() with no time limit: nothing must keep the
      // hook from waking it.
      this.consumer.wakeup();
    }
  }
}

/** Get the command-line argument parser. */
function argParser() {
  const parser = new ArgumentParser(
    'verifiable-consumer',
    'This tool consumes messages from a specific topic and emits consumer events (e.g. group rebalances, received ' +
      'messages, and offsets committed) as JSON objects to STDOUT.',
  );
  const connectionGroup = parser.addMutuallyExclusiveGroup({
    title: 'Connection Group',
    description: 'Group of arguments for connection to brokers',
    required: true,
  });
  connectionGroup.addArgument('--bootstrap-server', {
    dest: 'bootstrapServer',
    metavar: 'HOST1:PORT1[,HOST2:PORT2[...]]',
    help: 'The server(s) to connect to. Comma-separated list of Kafka brokers in the form HOST1:PORT1,HOST2:PORT2,...',
  });
  parser.addArgument('--topic', { required: true, metavar: 'TOPIC', help: 'Consumes messages from this topic.' });
  parser.addArgument('--group-protocol', {
    defaultValue: DEFAULT_GROUP_PROTOCOL,
    dest: 'groupProtocol',
    metavar: 'GROUP-PROTOCOL',
    help: `Group protocol (must be one of ${GROUP_PROTOCOLS.join(', ')})`,
  });
  parser.addArgument('--group-remote-assignor', {
    dest: 'groupRemoteAssignor',
    metavar: 'GROUP-REMOTE-ASSIGNOR',
    help: 'Group remote assignor; only used if the group protocol is CONSUMER',
  });
  parser.addArgument('--group-id', { required: true, dest: 'groupId', metavar: 'GROUP-ID', help: 'The group id of the consumer group' });
  parser.addArgument('--group-instance-id', {
    dest: 'groupInstanceId',
    metavar: 'GROUP-INSTANCE-ID',
    help: 'A unique identifier of the consumer instance',
  });
  parser.addArgument('--max-messages', {
    type: 'int',
    defaultValue: -1,
    dest: 'maxMessages',
    metavar: 'MAX-MESSAGES',
    help: 'Consume this many messages. If -1 (the default), the consumer will consume until the process is killed externally',
  });
  parser.addArgument('--session-timeout', {
    type: 'int',
    dest: 'sessionTimeout',
    metavar: 'TIMEOUT-MS',
    help: "Set the consumer's session timeout, note that this configuration is not supported when group protocol is consumer",
  });
  parser.addArgument('--verbose', { type: 'flag', dest: 'verbose', help: 'Enable to log individual consumed records' });
  parser.addArgument('--enable-autocommit', { type: 'flag', dest: 'useAutoCommit', help: 'Enable offset auto-commit on consumer' });
  parser.addArgument('--close-timeout', {
    type: 'int',
    defaultValue: 30000,
    dest: 'closeTimeout',
    metavar: 'CLOSE-TIMEOUT-MS',
    help: 'Timeout in milliseconds for closing the consumer',
  });
  parser.addArgument('--reset-policy', {
    defaultValue: 'earliest',
    dest: 'resetPolicy',
    metavar: 'RESET-POLICY',
    help: "Set reset policy (must be either 'earliest', 'latest', or 'none')",
  });
  parser.addArgument('--assignment-strategy', {
    defaultValue: RANGE_ASSIGNOR,
    dest: 'assignmentStrategy',
    metavar: 'ASSIGNMENT-STRATEGY',
    help: `Set assignment strategy (e.g. ${ROUND_ROBIN_ASSIGNOR}); only used if the group protocol is CLASSIC`,
  });
  parser.addArgument('--consumer.config', {
    dest: 'consumerConfig',
    metavar: 'CONFIG-FILE',
    help: '(DEPRECATED) Consumer config properties file. This option will be removed in a future version. Use --command-config instead',
  });
  parser.addArgument('--command-config', {
    dest: 'commandConfigFile',
    metavar: 'CONFIG-FILE',
    help: 'Config properties file (config options shared with command line parameters will be overridden).',
  });
  return parser;
}

/**
 * The parsed arguments and the consumer's configuration: Java's
 * createFromArgs up to building the consumer.
 */
function parseArgs(parser, args) {
  const res = parser.parseArgs(args);
  if (res.consumerConfig !== null && res.commandConfigFile !== null) {
    throw new ArgumentParserError('Options --consumer.config and --command-config are mutually exclusive.');
  }
  /** @type {Record<string, unknown>} */
  const consumerProps = {};
  if (res.consumerConfig !== null) {
    printLine('Option --consumer.config has been deprecated and will be removed in a future version. Use --command-config instead.');
    Object.assign(consumerProps, loadProps(res.consumerConfig));
  }
  if (res.commandConfigFile !== null) Object.assign(consumerProps, loadProps(res.commandConfigFile));

  const groupProtocol = groupProtocolOf(res.groupProtocol);
  consumerProps['group.protocol'] = groupProtocol;

  // 3.7.0 includes support for KIP-848 which introduced a new implementation of
  // the consumer group protocol. The two implementations use slightly different
  // configuration, hence these arguments are conditional.
  //
  // See the Python class/method VerifiableConsumer.start_cmd() in
  // verifiable_consumer.py for how the command line arguments are passed in by
  // the system test framework.
  if (groupProtocol === 'CONSUMER') {
    if (res.groupRemoteAssignor !== null) consumerProps['group.remote.assignor'] = res.groupRemoteAssignor;
  } else {
    // This means we're using the CLASSIC consumer group protocol.
    consumerProps['partition.assignment.strategy'] = res.assignmentStrategy;
  }
  if (res.sessionTimeout !== null) consumerProps['session.timeout.ms'] = String(res.sessionTimeout);
  consumerProps['group.id'] = res.groupId;
  if (res.groupInstanceId !== null) consumerProps['group.instance.id'] = res.groupInstanceId;
  consumerProps['bootstrap.servers'] = res.bootstrapServer;
  consumerProps['enable.auto.commit'] = res.useAutoCommit;
  consumerProps['auto.offset.reset'] = res.resetPolicy;
  return [res, consumerProps];
}

/** Construct a VerifiableConsumer from command-line arguments. */
function createFromArgs(parser, args) {
  const [res, props] = parseArgs(parser, args);
  // Java's one StringDeserializer for both, given to the constructor.
  const deserializer = new StringDeserializer();
  const consumer = new KafkaConsumer({ configs: props, keyDeserializer: deserializer, valueDeserializer: deserializer });
  return new VerifiableConsumer({
    consumer,
    topic: res.topic,
    maxMessages: res.maxMessages,
    useAutoCommit: res.useAutoCommit,
    useAsyncCommit: false,
    verbose: res.verbose,
    closeTimeoutMs: res.closeTimeout,
  });
}

/** The tool: returns its exit code. */
async function main(args) {
  const parser = argParser();
  if (args.length === 0) {
    process.stdout.write(parser.formatHelp());
    return 0;
  }
  let consumer;
  try {
    consumer = createFromArgs(parser, args);
  } catch (error) {
    if (error instanceof HelpRequested) {
      process.stdout.write(parser.formatHelp());
      return 0;
    }
    if (!(error instanceof ArgumentParserError)) throw error;
    // argparse4j's handleError: the usage and the error, then exit 1. Any
    // other error, as from Java's main, ends the tool with its stack.
    process.stderr.write(parser.formatUsage());
    process.stderr.write(`${parser.prog}: error: ${error.message}\n`);
    return 1;
  }
  await runWithShutdownHook(consumer);
  return 0;
}

/**
 * Runs `consumer` with Java's shutdown hook (consumer::close), which the JVM
 * runs at the signal or, after a normal end, at exit, so a run that reaches
 * --max-messages prints shutdown_requested after shutdown_complete. Here the
 * signal's hook or the end of run() runs it, whichever comes first: once.
 * `installHook` installs the signal handlers; the tests pass a stand-in, as a
 * signal handler in the test runner's worker would outlive the test.
 */
async function runWithShutdownHook(consumer, installHook = (/** @type {() => void} */ body) => new ShutdownHook(body)) {
  let requested = false;
  const requestShutdown = () => {
    if (requested) return;
    requested = true;
    consumer.close();
  };
  const hook = installHook(requestShutdown);
  try {
    await consumer.run();
    requestShutdown();
  } finally {
    await hook.finish();
  }
}

module.exports = {
  VerifiableConsumer,
  argParser,
  createFromArgs,
  groupProtocolOf,
  main,
  offsetsCommitted,
  parseArgs,
  partitionsAssigned,
  partitionsRevoked,
  recordData,
  recordsConsumed,
  runWithShutdownHook,
  shutdownComplete,
  shutdownRequested,
  startupComplete,
  timing,
};

if (require.main === module) {
  main(process.argv.slice(2)).then(
    (code) => {
      process.exitCode = code;
    },
    (error) => {
      process.stderr.write(`${error && error.stack ? error.stack : error}\n`);
      process.exitCode = 1;
    },
  );
}
