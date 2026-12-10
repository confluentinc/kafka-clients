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

// ClientQuotaEntityMap (js-only): the map keyed by ClientQuotaEntity by
// value, as TopicPartitionMap is keyed by TopicPartition.

const assert = require('node:assert/strict');

const { ClientQuotaEntity, ClientQuotaEntityMap } = require('@confluentinc/kafka-javascript/common/quota');

test('an equal entity finds the entry, whatever the order of its entries; keys() are the original entities', () => {
  const key = new ClientQuotaEntity(
    new Map([
      ['user', 'a'],
      ['client-id', 'c'],
    ]),
  );
  const map = new ClientQuotaEntityMap([[key, 1]]);
  assert.equal(
    map.get(
      new ClientQuotaEntity(
        new Map([
          ['client-id', 'c'],
          ['user', 'a'],
        ]),
      ),
    ),
    1,
  );
  assert.equal(map.get(new ClientQuotaEntity(new Map([['user', 'a']]))), null);
  map.set(
    new ClientQuotaEntity(
      new Map([
        ['client-id', 'c'],
        ['user', 'a'],
      ]),
    ),
    2,
  );
  assert.equal(map.size, 1);
  assert.equal([...map.keys()][0], key);
  assert.equal(map.toString(), '{ClientQuotaEntity(entries={user=a, client-id=c})=2}');
  assert.deepEqual(map.toJSON(), { '[["client-id","c"],["user","a"]]': 2 });
  assert.ok(map.delete(key));
  assert.equal(map.size, 0);
  assert.throws(
    () => map.get(/** @type {ClientQuotaEntity} */ (/** @type {unknown} */ ('a'))),
    (e) => e instanceof Error,
  );
});

/**
 * Checks that a map's `size` is a read-only property as on `Map`: empty, after
 * `set` (an equal key replacing its entry), `delete` and `clear`.
 *
 * @param {any} map an empty map
 * @param {unknown} a a key
 * @param {unknown} sameAsA a key equal to `a`
 * @param {unknown} b another key
 */
function checkMapSize(map, a, sameAsA, b) {
  assert.equal(map.size, 0);
  assert.equal(map.size > 0, false);
  map.set(a, 1).set(b, 2).set(sameAsA, 3);
  assert.equal(map.size, 2);
  assert.equal(map.size > 0, true);
  assert.equal(typeof map.size, 'number');
  assert.equal(map.delete(sameAsA), true);
  assert.equal(map.size, 1);
  map.clear();
  assert.equal(map.size, 0);
  // The engine's TypeError, whose message JavaScriptCore (Bun) adds to.
  assert.throws(() => map.size(), { constructor: TypeError, message: /^map\.size is not a function/ });
  assert.throws(() => {
    map.size = 5;
  }, TypeError);
  assert.equal(map.size, 0);
}

// size is a property, as on JavaScript's Map, so `size > 0` reads the count.
test("ClientQuotaEntityMap's size is a read-only property that follows set, delete and clear", () => {
  checkMapSize(
    new ClientQuotaEntityMap(),
    new ClientQuotaEntity(new Map([['user', 'a']])),
    new ClientQuotaEntity(new Map([['user', 'a']])),
    new ClientQuotaEntity(new Map([['user', 'b']])),
  );
});
