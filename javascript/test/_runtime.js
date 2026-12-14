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

// The runtime the tests run on. CI also runs the unit and broker-backed tests
// on Bun and on Deno (javascript/Makefile's test-bun and test-deno), which set
// process.versions.bun and process.versions.deno. A test that checks what
// Node.js or its V8 engine does, rather than what the client does, runs only
// where that holds: elsewhere it is skipped, with the reason printed once by
// its file.

/** @type {'bun' | 'deno' | 'node'} */
const RUNTIME = process.versions.bun !== undefined ? 'bun' : process.versions.deno !== undefined ? 'deno' : 'node';

/** The runtime's name, for a skip's reason. */
const RUNTIME_NAME = { bun: 'Bun', deno: 'Deno', node: 'Node.js' }[RUNTIME];

module.exports = { RUNTIME, RUNTIME_NAME };
