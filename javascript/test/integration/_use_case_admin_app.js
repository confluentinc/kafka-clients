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

// A deploy script that creates topics, which the use-case tests run as a
// process of its own, with the configs and the topics (NewTopic's options) as
// JSON:
//   node _use_case_admin_app.js <configs> <topics> <how>
// `how` is one of
//   get          waits for the topics with .all().get(), and closes the
//                client in `finally`, as a script should;
//   close-last   waits for them, and closes the client as its last step,
//                which an error skips;
//   leave-open   waits for them, but never closes the client;
//   no-get       awaits createTopics() alone, which waits for nothing, and
//                closes the client;
//   no-get-exit  awaits createTopics() alone and calls process.exit().
// Otherwise it returns, and leaves Node to exit by itself. It reports on
// stdout, one JSON object a line: `created` when it believes that the topics
// are there, or `failed` with the name of the error.

const { Admin, NewTopic } = require('@confluentinc/kafka-javascript/admin');

/** @param {Record<string, unknown>} event */
function report(event) {
  process.stdout.write(`${JSON.stringify(event)}\n`);
}

async function main() {
  const [configs = '{}', topics = '[]', how = 'get'] = process.argv.slice(2);
  /** @type {ConstructorParameters<typeof NewTopic>[0][]} */
  const wanted = JSON.parse(topics);
  const admin = Admin.create(JSON.parse(configs));
  try {
    const result = admin.createTopics(wanted.map((topic) => new NewTopic(topic)));
    await (how.startsWith('no-get') ? result : result.all().get());
    report({ event: 'created' });
    if (how === 'no-get-exit') process.exit();
    if (how === 'close-last') await admin.close();
  } finally {
    if (how !== 'close-last' && how !== 'leave-open') await admin.close();
  }
}

main().catch((/** @type {Error} */ e) => {
  report({ event: 'failed', error: e.cause instanceof Error ? e.cause.name : e.name });
  process.exitCode = 1;
});
