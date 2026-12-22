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

// MetricName and MetricNameMap. Java has no MetricNameTest; the hash codes are
// Java's, computed by Java's MetricName (kafka-clients) on the same values.

const assert = require('node:assert/strict');

const { IllegalArgumentError } = require('@confluentinc/kafka-javascript');
const { MetricName, MetricNameMap } = require('@confluentinc/kafka-javascript/common');

const tagged = (description = 'd') =>
  new MetricName({
    name: 'request-latency-avg',
    group: 'consumer-fetch-manager-metrics',
    description,
    tags: new Map([
      ['client-id', 'consumer-1'],
      ['a', 'b'],
    ]),
  });

test("Java's getters are methods; tags() is a new Map on each call", () => {
  const name = tagged();
  assert.equal(name.name(), 'request-latency-avg');
  assert.equal(name.group(), 'consumer-fetch-manager-metrics');
  assert.equal(name.description(), 'd');
  assert.ok(name.tags() instanceof Map);
  assert.deepEqual(
    [...name.tags()],
    [
      ['client-id', 'consumer-1'],
      ['a', 'b'],
    ],
  );
  // Two calls, two maps, and a change to one doesn't reach the name.
  const tags = name.tags();
  assert.notEqual(name.tags(), tags);
  tags.set('added', 'x');
  tags.delete('a');
  assert.deepEqual(
    [...name.tags()],
    [
      ['client-id', 'consumer-1'],
      ['a', 'b'],
    ],
  );
  assert.equal(name.hashCode(), tagged().hashCode());
  assert.equal(name.equals(tagged()), true);
  assert.equal(
    name.toString(),
    'MetricName [name=request-latency-avg, group=consumer-fetch-manager-metrics, description=d, tags={client-id=consumer-1, a=b}]',
  );
});

test("equals and hashCode are Java's: group, name and tags, not the description", () => {
  // Java: new MetricName("name", "group", "description", Map.of()).hashCode().
  assert.equal(new MetricName({ name: 'name', group: 'group', description: 'description', tags: new Map() }).hashCode(), 398040563);
  assert.equal(tagged().hashCode(), -568034115);
  assert.equal(tagged('other').hashCode(), tagged().hashCode());
  assert.equal(tagged().equals(tagged('other')), true);
  const reordered = new MetricName({
    name: 'request-latency-avg',
    group: 'consumer-fetch-manager-metrics',
    description: 'd',
    tags: new Map([
      ['a', 'b'],
      ['client-id', 'consumer-1'],
    ]),
  });
  assert.equal(tagged().equals({ obj: reordered }), true);
  assert.equal(reordered.hashCode(), tagged().hashCode());
  assert.equal(tagged().equals(new MetricName({ name: 'request-latency-avg', group: 'g', description: 'd', tags: new Map() })), false);
  assert.equal(tagged().equals(null), false);
});

test('a Map of tags is kept as given, as Java keeps it; a plain object becomes a Map; tags() copies either', () => {
  const given = new Map([['client-id', 'c']]);
  const fromMap = new MetricName({ name: 'n', group: 'g', description: '', tags: given });
  const fromObject = new MetricName({ name: 'n', group: 'g', description: '', tags: { 'client-id': 'c' } });
  assert.notEqual(fromMap.tags(), given);
  assert.deepEqual([...fromMap.tags()], [...given]);
  assert.ok(fromObject.tags() instanceof Map);
  assert.deepEqual([...fromObject.tags()], [['client-id', 'c']]);
  assert.equal(fromMap.equals(fromObject), true);
  assert.equal(fromMap.hashCode(), fromObject.hashCode());
  // A later change to the given Map shows in the name, as in Java: equality
  // and the hash code follow the current contents.
  given.set('other', 'x');
  assert.deepEqual(
    [...fromMap.tags()],
    [
      ['client-id', 'c'],
      ['other', 'x'],
    ],
  );
  assert.equal(fromMap.equals(fromObject), false);
  assert.notEqual(fromMap.hashCode(), fromObject.hashCode());
  assert.deepEqual([...new MetricName({ name: 'n', group: 'g', description: '', tags: {} }).tags()], []);
});

test("the constructor checks Java's requireNonNull and the run-time types", () => {
  for (const field of ['name', 'group', 'description', 'tags']) {
    const options = { name: 'n', group: 'g', description: 'd', tags: new Map(), [field]: null };
    assert.throws(() => new MetricName(options), { constructor: TypeError, message: `${field} must not be null` });
  }
  for (const tags of [[['a', 'b']], new Map([['a', 1]]), { a: 1 }, { a: undefined }, 'a=b']) {
    // @ts-expect-error tags that are not a map of string to string: the type check throws TypeError
    assert.throws(() => new MetricName({ name: 'n', group: 'g', description: 'd', tags }), {
      constructor: TypeError,
      message: 'tags must be a Map or a plain object of string to string or null',
    });
  }
  // @ts-expect-error no description or tags: the form check throws IllegalArgumentError
  assert.throws(() => new MetricName({ name: 'n', group: 'g' }), {
    constructor: IllegalArgumentError,
    message: 'MetricName() takes one of (name, group, description, tags); got (name, group)',
  });
});

test('a MetricNameMap is keyed by MetricName.equals, keeping the original keys', () => {
  const first = tagged('first');
  const map = new MetricNameMap([
    [first, 1],
    [new MetricName({ name: 'x', group: 'g', description: '', tags: new Map() }), 2],
  ]);
  assert.equal(map.size, 2);
  assert.equal(map.get(tagged('another description')), 1);
  assert.equal(map.has(tagged()), true);
  assert.equal(map.get(new MetricName({ name: 'y', group: 'g', description: '', tags: new Map() })), null);
  assert.equal([...map.keys()][0], first);
  assert.deepEqual([...map.values()], [1, 2]);
  assert.deepEqual(
    [...map].map(([k, v]) => [k.name(), v]),
    [
      ['request-latency-avg', 1],
      ['x', 2],
    ],
  );
  /** @type {Array<[string, number, boolean]>} */
  const seen = [];
  map.forEach((value, key, m) => seen.push([key.name(), value, m === map]));
  assert.deepEqual(seen, [
    ['request-latency-avg', 1, true],
    ['x', 2, true],
  ]);
  assert.equal(map instanceof Map, false);
  // toJSON: the entries by the map's string key, the group, the name and the sorted tags.
  assert.deepEqual(JSON.parse(JSON.stringify(map)), {
    '["consumer-fetch-manager-metrics","request-latency-avg",[["a","b"],["client-id","consumer-1"]]]': 1,
    '["g","x",[]]': 2,
  });
  assert.deepEqual(new MetricNameMap().toJSON(), {});
  assert.equal(new MetricNameMap().size, 0);
  // @ts-expect-error a bare string key: the form check throws IllegalArgumentError
  assert.throws(() => map.get('x'), { constructor: IllegalArgumentError, message: 'get() takes one of (key); got a string' });
  // @ts-expect-error a string key in the named form: the key check throws TypeError
  assert.throws(() => map.has({ key: 'x' }), { constructor: TypeError, message: 'key must be a MetricName' });
  // @ts-expect-error undefined entries: the undefined check throws TypeError
  assert.throws(() => new MetricNameMap(undefined), {
    constructor: TypeError,
    message: "entries must not be undefined. Leave the argument out, or pass null for Java's null",
  });
  // @ts-expect-error an entry keyed by a number: the entry check throws TypeError
  assert.throws(() => new MetricNameMap([[1, 2]]), { constructor: TypeError, message: 'an entry must be a [MetricName, value] pair' });
});

// Java ships no MetricNameTest; the core's metric_name.rs
// inequality_on_name_group_tags: Java's MetricName#equals compares the group,
// the name and the tags, so a name differing in any one of them, a tag's value
// included, is not equal.
test('equals is false for a name that differs only in its name, its group or a tag value', () => {
  /** @param {string} name @param {string} group @param {string} value */
  const name = (name, group, value) => new MetricName({ name, group, description: '', tags: new Map([['k', value]]) });
  const base = name('n', 'g', 'v');
  assert.equal(base.equals(name('n', 'g', 'v')), true);
  assert.equal(base.equals(name('n2', 'g', 'v')), false);
  assert.equal(base.equals(name('n', 'g2', 'v')), false);
  assert.equal(base.equals(name('n', 'g', 'v2')), false);
});

// Java's MetricName takes a Map<String, String>, and Java's HashMap holds a
// null value: Map.hashCode counts it 0 (key.hashCode() ^ 0), equals matches
// it only with a present null, and toString prints it as null.
test("a tag value may be null, as in Java's map", () => {
  /** @param {Map<string, string | null> | Record<string, string | null>} tags */
  const name = (tags) => new MetricName({ name: 'name', group: 'group', description: 'description', tags });
  const fromMap = name(new Map([['a', null]]));
  const fromObject = name({ a: null });
  assert.equal(fromMap.tags().get('a'), null);
  assert.equal(fromObject.tags().get('a'), null);
  assert.deepEqual([...fromObject.tags()], [['a', null]]);
  assert.equal(fromMap.toString(), 'MetricName [name=name, group=group, description=description, tags={a=null}]');
  // Java: new MetricName("name", "group", "description", Map.of()).hashCode()
  // is 398040563, and the entry a=null adds "a".hashCode() ^ 0, 97.
  assert.equal(fromMap.hashCode(), 398040660);
  assert.equal(fromObject.hashCode(), fromMap.hashCode());
  assert.equal(fromMap.equals(fromObject), true);
  // A null is neither the string "null" nor a missing key of the same size.
  assert.equal(fromMap.equals(name({ a: 'null' })), false);
  assert.equal(fromMap.equals(name({ b: null })), false);
  assert.equal(name({ b: null }).equals(name({ a: null })), false);
});

test('a MetricNameMap tells a null tag from the string "null"', () => {
  /** @param {string | null} value */
  const name = (value) => new MetricName({ name: 'n', group: 'g', description: '', tags: { a: value } });
  const map = new MetricNameMap([
    [name(null), 'null value'],
    [name('null'), 'string value'],
  ]);
  assert.equal(map.size, 2);
  assert.equal(map.get(name(null)), 'null value');
  assert.equal(map.get(name('null')), 'string value');
});

// size is a property, as on JavaScript's Map, so `map.size > 0` reads the count.
test("a MetricNameMap's size is a property", () => {
  const empty = new MetricNameMap();
  assert.equal(empty.size, 0);
  assert.equal(empty.size > 0, false);
  const map = new MetricNameMap([
    [tagged(), 1],
    [tagged('an equal name'), 2],
    [new MetricName({ name: 'x', group: 'g', description: '', tags: {} }), 3],
  ]);
  assert.equal(map.size, 2);
  assert.equal(map.size > 0, true);
  assert.equal(typeof map.size, 'number');
  // The engine's TypeError, whose message JavaScriptCore (Bun) adds to.
  // @ts-expect-error size is a property, not a method
  assert.throws(() => map.size(), { constructor: TypeError, message: /^map\.size is not a function/ });
  assert.throws(() => {
    // @ts-expect-error size is read-only
    map.size = 5;
  }, TypeError);
  assert.equal(map.size, 2);
});
