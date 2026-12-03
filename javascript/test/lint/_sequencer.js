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

// The order Jest starts the test files in (jest.config.cjs `testSequencer`):
// Jest's own, except that the mutation test's four files
// (test/lint/mutation_<n>.test.js) start first. Without timings cached from
// an earlier run, as in CI, Jest starts the largest files first, and these
// small files, the lint project's longest runs, would start last, after
// every other file of the project had taken a worker. Other files, and other
// projects, keep Jest's order.

const Sequencer = require('@jest/test-sequencer').default;

/** A mutation file of the rule linter's tests. */
const MUTATION_FILE = /[\\/]test[\\/]lint[\\/]mutation_\d+\.test\.js$/;

/** Jest's sequencer, with the mutation files moved to the front, in Jest's order among themselves. */
class LintFirstSequencer extends Sequencer {
  /**
   * The tests in the order to start them.
   *
   * @param {import('@jest/test-result').Test[]} tests
   * @returns {Promise<import('@jest/test-result').Test[]>}
   * @override
   */
  async sort(tests) {
    const sorted = await super.sort(tests);
    return [...sorted.filter((t) => MUTATION_FILE.test(t.path)), ...sorted.filter((t) => !MUTATION_FILE.test(t.path))];
  }
}

module.exports = LintFirstSequencer;
