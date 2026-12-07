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

// The bodies of Java's five transaction methods of Producer over a native
// producer handle: KafkaProducer and MockProducer share one native handle
// type (native/producer.c), and each of their transaction methods calls the
// function here, which checks the call's form and its arguments and makes the
// call through the `_cb` twin on the FFI's Producer view. The binding keeps no
// transaction state: every other answer is the core's (javascript/CLAUDE.md,
// rule 1).

// eslint-disable-next-line @typescript-eslint/no-require-imports -- src/internal/native.ts is an `export =` module, which TypeScript imports this way (the addon is loaded there alone, javascript/CLAUDE.md "Files and layout")
import native = require('./native');
import { JavaForms } from './args';
import { encodeLikeJava } from './encode';
import { offsetEntries } from './offset_entries';
import { ConsumerGroupMetadata } from '../consumer/consumer_group_metadata';

/** The native producer handle (`internal/native.ts`). */
type ProducerHandle = ReturnType<typeof native.producerCreate>;

/** A transaction call without parameters, as the addon names it. */
export type TransactionOp = 'init' | 'begin' | 'commit' | 'abort';

/** Each call's Java name, by its operation. */
export const TRANSACTION_METHODS: Readonly<Record<TransactionOp, string>> = Object.freeze({
  init: 'initTransactions',
  begin: 'beginTransaction',
  commit: 'commitTransaction',
  abort: 'abortTransaction',
});

// Java's forms of each method (src/internal/args.ts): the four calls take no
// parameter, and sendOffsetsToTransaction(offsets, groupMetadata) two, so
// only its object of named parameters.
const FORMS: Readonly<Record<TransactionOp, JavaForms>> = {
  init: new JavaForms('initTransactions', [[]]),
  begin: new JavaForms('beginTransaction', [[]]),
  commit: new JavaForms('commitTransaction', [[]]),
  abort: new JavaForms('abortTransaction', [[]]),
};
const SEND_OFFSETS_FORMS = new JavaForms('sendOffsetsToTransaction', [['offsets', 'groupMetadata']]);

/**
 * The refusal of a call the producer makes no further, or null to make it:
 * KafkaProducer's check of its own send callbacks' mark.
 */
export type Refusal = (method: string) => Error | null;

/**
 * A Promise settled by a transaction call's native completion.
 *
 * @param start - starts the native call with its completion
 * @returns settling once the completion ran
 */
function completion(start: (done: (error: unknown) => void) => void): Promise<void> {
  return new Promise<void>((resolve, reject) => {
    // eslint-disable-next-line @typescript-eslint/prefer-promise-reject-errors -- rejects with the error the core reported, a client Error src/internal/errors.ts built (typed unknown at the native boundary)
    start((error) => (error !== null ? reject(error) : resolve()));
  });
}

/**
 * Checks the form of a transaction call without parameters: none.
 *
 * @param op - the call
 * @param options - the argument given
 * @param count - the number of arguments given
 * @throws `IllegalArgumentError` or `TypeError` when an argument is given
 */
export function checkTransactionForm(op: TransactionOp, options: unknown, count: number): void {
  FORMS[op].match(options, count);
}

/**
 * The body of `initTransactions()`, `beginTransaction()`,
 * `commitTransaction()` or `abortTransaction()`, over a native producer
 * handle: the form first, then the refusal, then the call.
 *
 * @param handle - the native producer handle
 * @param op - the call
 * @param options - the argument given
 * @param count - the number of arguments given
 * @param refused - the refusal of the call, or null to make it
 * @returns settling once the core answered
 */
export function transaction(handle: ProducerHandle, op: TransactionOp, options: unknown, count: number, refused: Refusal): Promise<void> {
  try {
    checkTransactionForm(op, options, count);
    const refusal = refused(TRANSACTION_METHODS[op]);
    if (refusal !== null) return Promise.reject(refusal);
  } catch (error) {
    // eslint-disable-next-line @typescript-eslint/prefer-promise-reject-errors -- rejects with what the check threw: an Error of the client's (typed unknown by catch)
    return Promise.reject(error);
  }
  return completion((done) => native.producerTransaction(handle, op, done));
}

/** The group metadata as the addon takes it: its four fields, its strings as bytes. */
type GroupFields = [Buffer | undefined, number, Buffer | undefined, Buffer | null | undefined];

/**
 * A group metadata string's bytes as Java encodes them (a lone surrogate is
 * `?`), or undefined for any other value, which the addon refuses with the
 * field's TypeError, as it refuses bytes.
 *
 * @param value - the getter's answer
 * @returns the bytes, or undefined
 */
function stringBytes(value: unknown): Buffer | undefined {
  return typeof value === 'string' ? encodeLikeJava(value) : undefined;
}

/**
 * The group metadata as the addon takes it: its four fields, or null. A null
 * group instance id stays null, a dynamic member.
 *
 * @param value - the group metadata given
 * @returns the fields
 */
function groupFields(value: unknown): GroupFields | null {
  if (value === null) return null;
  if (!(value instanceof ConsumerGroupMetadata)) {
    throw new TypeError(
      `groupMetadata must be a ConsumerGroupMetadata, not ${typeof value}: take it from the consumer, with consumer.groupMetadata()`,
    );
  }
  const groupId = stringBytes(value.groupId());
  const generationId = value.generationId();
  const memberId = stringBytes(value.memberId());
  const groupInstanceId = value.groupInstanceId();
  return [groupId, generationId, memberId, groupInstanceId === null ? null : stringBytes(groupInstanceId)];
}

/**
 * The body of `sendOffsetsToTransaction({ offsets, groupMetadata })`, over a
 * native producer handle: the form first, then the arguments, then the
 * refusal, then the call. A null map or group metadata goes to the FFI as
 * NULL, which refuses it.
 *
 * @param handle - the native producer handle
 * @param options - the argument given
 * @param count - the number of arguments given
 * @param refused - the refusal of the call, or null to make it
 * @returns settling once the core answered
 */
export function sendOffsetsToTransaction(handle: ProducerHandle, options: unknown, count: number, refused: Refusal): Promise<void> {
  let entries: ReturnType<typeof offsetEntries>;
  let group: GroupFields | null;
  try {
    SEND_OFFSETS_FORMS.match(options, count);
    entries = offsetEntries(SEND_OFFSETS_FORMS.value(options, 'offsets'));
    group = groupFields(SEND_OFFSETS_FORMS.value(options, 'groupMetadata'));
    const refusal = refused('sendOffsetsToTransaction');
    if (refusal !== null) return Promise.reject(refusal);
  } catch (error) {
    // eslint-disable-next-line @typescript-eslint/prefer-promise-reject-errors -- rejects with what the checks threw: an Error of the client's or JavaScript's (typed unknown by catch)
    return Promise.reject(error);
  }
  // A NUL in a string the addon copies is its TypeError, thrown here, so it
  // rejects the Promise.
  return completion((done) => native.producerSendOffsetsToTransaction(handle, entries, group, done));
}
