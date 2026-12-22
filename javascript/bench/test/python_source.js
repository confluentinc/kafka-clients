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

// Reads the Python harnesses' sources (python/test/performance/), the
// contract the JavaScript harnesses are checked against.

const fs = require('node:fs');
const path = require('node:path');

const PYTHON_DIR = path.join(__dirname, '..', '..', '..', 'python', 'test', 'performance');

/**
 * A Python harness's source.
 *
 * @param {string} file its name
 * @returns {string} its text
 */
function pythonSource(file) {
  return fs.readFileSync(path.join(PYTHON_DIR, file), 'utf8');
}

/**
 * The quoted keys of the dict literal starting at `start`, in order, nested
 * dicts' included.
 *
 * @param {string} source the source
 * @param {number} start where to look for its `{`
 * @returns {string[]} the keys
 */
function dictKeys(source, start) {
  if (start < 0) throw new Error('dict literal not found');
  const open = source.indexOf('{', start);
  let depth = 0;
  let end = open;
  for (; end < source.length; end++) {
    if (source[end] === '{') depth += 1;
    else if (source[end] === '}') {
      depth -= 1;
      if (depth === 0) break;
    }
  }
  return [...source.slice(open, end).matchAll(/"(\w+)":/g)].map((m) => m[1]);
}

/**
 * An object's keys in order, a nested object's keys after its own.
 *
 * @param {object} obj the object
 * @param {string[]} nested the keys whose objects are listed
 * @returns {string[]} the keys
 */
function flatKeys(obj, nested) {
  const out = [];
  for (const [k, v] of Object.entries(obj)) {
    out.push(k);
    if (nested.includes(k)) out.push(...Object.keys(v));
  }
  return out;
}

module.exports = { pythonSource, dictKeys, flatKeys, PYTHON_DIR };
