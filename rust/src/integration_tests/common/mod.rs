// Copyright 2025 Confluent Inc.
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

//! The integration test harness of `tests/common`, compiled into the crate's own
//! test binary. The files are included by path, not copied, so the in-crate
//! tests and the `tests/integration` suites share one harness.

// `dead_code`: the harness serves every integration suite; this binary uses
// only part of it.
#[expect(dead_code)]
#[path = "../../../tests/common/cluster_config.rs"]
pub(crate) mod cluster_config;
#[path = "../../../tests/common/cluster_pool.rs"]
pub(crate) mod cluster_pool;
#[expect(dead_code)]
#[path = "../../../tests/common/kafka_cluster.rs"]
pub(crate) mod kafka_cluster;
#[expect(dead_code)]
#[path = "../../../tests/common/kafka_test_server.rs"]
pub(crate) mod kafka_test_server;
#[expect(dead_code)]
#[path = "../../../tests/common/mock_injector.rs"]
pub(crate) mod mock_injector;
#[expect(dead_code)]
#[path = "../../../tests/common/test_context.rs"]
pub(crate) mod test_context;

pub(crate) mod selector_utils;
