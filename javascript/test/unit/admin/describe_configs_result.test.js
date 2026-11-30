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

// DescribeConfigsResult: Java has no test of it. values() builds a new map on
// each call, and a Result built with a null map (through Java's protected
// constructor, from a subclass) returns null, as Java's values() does.

const assert = require('node:assert/strict');

const { DescribeConfigsResult } = require('@confluentinc/kafka-javascript/admin');
const { ConfigResource, ConfigResourceMap } = require('@confluentinc/kafka-javascript/common/config');

/** A Result built with a null map, through Java's protected constructor. */
class NullFutures extends DescribeConfigsResult {
  constructor() {
    super(/** @type {never} */ (/** @type {unknown} */ (null)));
  }
}

/** A Result over one resource's future. */
class SomeFutures extends DescribeConfigsResult {
  constructor() {
    super(new ConfigResourceMap([[new ConfigResource({ type: ConfigResource.Type.TOPIC, name: 't' }), /** @type {never} */ (null)]]));
  }
}

test('values() on a null map returns null, as Java does', () => {
  assert.equal(new NullFutures().values(), null);
});

test('values() builds a new map on each call', () => {
  const result = new SomeFutures();
  const first = result.values();
  assert.notEqual(first, result.values());
  first.clear();
  assert.equal(result.values().size(), 1);
});
