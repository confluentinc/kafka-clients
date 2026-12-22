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

// The collections a data object holds (javascript/CLAUDE.md, JavaScript
// Binding Conventions, Class family): a plain collection built with the
// object, which a caller may change, while the object stays frozen; a change
// made to the input afterwards does not reach the object.

const assert = require('node:assert/strict');

const { TopicDescription } = require('@confluentinc/kafka-javascript/admin');
const { Node, TopicPartitionInfo } = require('@confluentinc/kafka-javascript/common');
const { AclOperation } = require('@confluentinc/kafka-javascript/common/acl');

const node = new Node({ id: 1, host: 'h', port: 9092 });
const info = new TopicPartitionInfo({ partition: 0, leader: node, replicas: [node], isr: [node] });

/**
 * Checks that a data object is frozen: a field cannot be reassigned.
 *
 * @param {object} object - the data object
 * @param {string} field - one of its fields
 */
function assertFrozen(object, field) {
  assert.ok(Object.isFrozen(object));
  assert.throws(() => {
    /** @type {Record<string, unknown>} */ (object)[field] = null;
  }, TypeError);
}

test('TopicDescription: its partitions and operations can be changed, its input changed later is not seen, it is frozen', () => {
  const partitions = [info];
  const operations = new Set([AclOperation.READ]);
  const d = new TopicDescription({ name: 't', internal: false, partitions, authorizedOperations: operations });
  partitions.push(info);
  operations.add(AclOperation.WRITE);
  assert.equal(d.partitions.length, 1);
  assert.deepEqual([...(d.authorizedOperations ?? [])], [AclOperation.READ]);
  d.partitions.push(info);
  assert.equal(d.partitions.length, 2);
  d.authorizedOperations?.add(AclOperation.ALTER);
  assert.ok(d.authorizedOperations?.has(AclOperation.ALTER));
  // A field is the same object on every read, so the change shows to everyone holding it.
  assert.equal(d.partitions, d.partitions);
  assertFrozen(d, 'partitions');
  assertFrozen(d, 'authorizedOperations');
});

test('toJSON() hands out new collections, not the fields', () => {
  const d = new TopicDescription({ name: 't', internal: false, partitions: [info], authorizedOperations: [AclOperation.READ] });
  const json = d.toJSON();
  assert.notEqual(json.partitions, d.partitions);
  /** @type {unknown[]} */ (json.partitions).push(info);
  assert.equal(d.partitions.length, 1);
});

test("TopicDescription stores null partitions, a null partition and a null operation, as Java's constructor does; toString throws on them", () => {
  const NULL = /** @type {never} */ (/** @type {unknown} */ (null));
  const nullList = new TopicDescription({ name: 't', internal: false, partitions: NULL });
  assert.equal(nullList.partitions, null);
  assert.ok(nullList.equals(new TopicDescription({ name: 't', internal: false, partitions: NULL })));
  assert.equal(typeof nullList.hashCode(), 'number');
  // Java's toString streams the partitions: NullPointerException.
  assert.throws(() => String(nullList), { name: 'TypeError', message: 'partitions must not be null' });
  const nullPartition = new TopicDescription({ name: 't', internal: false, partitions: [NULL] });
  assert.deepEqual(nullPartition.partitions, [null]);
  assert.throws(() => String(nullPartition), { name: 'TypeError', message: 'partitions must not contain null' });
  const nullOperation = new TopicDescription({ name: 't', internal: false, partitions: [], authorizedOperations: [NULL] });
  assert.ok(nullOperation.authorizedOperations?.has(NULL));
  assert.equal(JSON.stringify(nullList.toJSON().partitions), 'null');
});
