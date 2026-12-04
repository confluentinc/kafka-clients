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

// Preloaded (`node --require`) by the script tests that run the soak to its
// end with no broker: Admin.create builds the client's MockAdminClient, with
// one broker, so the soak creates its topic there and runs on against the
// unreachable broker.

const { Admin, MockAdminClient } = require('@confluentinc/kafka-javascript/admin');

Admin.create = () => MockAdminClient.create().numBrokers(1).build();
