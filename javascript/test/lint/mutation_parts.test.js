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

// The mutation smoke test's split over PARTS files (test/lint/_mutations.js):
// each part has its file, and the parts together run every case once, under
// a name no other case has.

const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');

const { PARTS, MUTATIONS, casesOf, caseName, treeDigest } = require('./_mutations');
const { project } = require('./_project');

test(`mutation_1.test.js to mutation_${PARTS}.test.js each run their own part, and no other test file runs one`, () => {
  const parts = Array.from({ length: PARTS }, (_, i) => `mutation_${i + 1}.test.js`);
  const files = fs
    .readdirSync(__dirname)
    .filter((f) => f.endsWith('.test.js'))
    .sort();
  for (const f of parts) assert.ok(files.includes(f), `no ${f}`);
  for (const f of files) {
    const text = fs.readFileSync(path.join(__dirname, f), 'utf8');
    // Every call of mutationTests, whatever its argument.
    const calls = [...text.matchAll(/\bmutationTests\s*\(([^)]*)\)/g)].map((m) => m[1].trim());
    const part = parts.indexOf(f);
    assert.deepEqual(calls, part >= 0 ? [String(part)] : [], f);
    // Only the parts, and this file, which registers no case, read the shared list.
    if (part < 0 && f !== path.basename(__filename)) assert.ok(!text.includes('_mutations'), `${f} reads the shared case list`);
  }
});

test('the parts run every case exactly once, each under its own name', () => {
  const seen = Array.from({ length: PARTS }, (_, part) => casesOf(part)).flat();
  assert.equal(seen.length, MUTATIONS.length);
  assert.deepEqual(new Set(seen), new Set(MUTATIONS));
  const names = MUTATIONS.map(caseName);
  assert.equal(new Set(names).size, names.length);
});

test('the digest of the prepared copy changes when a file in it is changed or added', () => {
  const root = project({ 'a.txt': 'a', 'dir/b.txt': 'b' });
  const before = treeDigest(root);
  assert.equal(treeDigest(root), before);
  fs.writeFileSync(path.join(root, 'dir', 'b.txt'), 'B');
  const changed = treeDigest(root);
  assert.notEqual(changed, before);
  fs.writeFileSync(path.join(root, 'dir', 'c.txt'), '');
  assert.notEqual(treeDigest(root), changed);
});
