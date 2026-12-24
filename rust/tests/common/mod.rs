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

//! Shared integration test infrastructure (cluster config, pool, context,
//! multi-language backends).
//!
//! Only public API may be used here. The generated test-only message types
//! (`SimpleExampleMessage`, ...) and the tests exercising them live in the
//! crate (`src/common/message/`), because the generated wire types are not
//! public API.

// Integration test infrastructure — only compiled when the feature is enabled.
// `dead_code` is expected where a module is a utility library shared by separate
// integration test crates, so rustc can't see the cross-crate usage.
#[cfg(feature = "integration-tests")]
pub mod client_certificate;
#[cfg(feature = "integration-tests")]
pub mod cluster_config;
#[cfg(feature = "integration-tests")]
pub mod cluster_pool;
#[cfg(feature = "integration-tests")]
pub mod java_client;
#[cfg(feature = "integration-tests")]
pub mod kafka_cluster;
#[cfg(feature = "integration-tests")]
pub mod kafka_test_server;
// Each test uses only the operations it needs.
#[cfg(feature = "integration-tests")]
pub mod mock_injector;
#[cfg(feature = "integration-tests")]
pub mod oauth;
#[cfg(feature = "integration-tests")]
pub mod scram;
#[cfg(feature = "integration-tests")]
pub mod test_context;
#[cfg(feature = "integration-tests")]
#[expect(dead_code)]
pub mod test_utils;

// Multilanguage integration test harness — Producer impl that tunnels over
// gRPC to a Python or C++ server. See
// design/history/MILESTONE-6/DESIGN-multilanguage-tests.md.
// Backend factory abstraction — the trait + RustNativeFactory are
// available with just integration-tests so existing tests can be
// parameterized without requiring the gRPC machinery. The gRPC-backed
// factories (PythonGrpcFactory, CGrpcFactory) are gated below.
#[cfg(feature = "integration-tests")]
pub mod admin_backend;
#[cfg(feature = "integration-tests")]
pub mod backend_factory;

// Backend-agnostic observation of the user callbacks (delivery / commit /
// rebalance). Native-only pieces work with just integration-tests; the
// GetCallbackLog client is gated inside on multilanguage-tests.
#[cfg(feature = "integration-tests")]
// Fully used only once `multilanguage-tests` adds the gRPC backends.
#[cfg_attr(not(feature = "multilanguage-tests"), expect(dead_code))]
pub mod callback_log;
#[cfg(feature = "integration-tests")]
pub mod consumer_assignment_poller;

// Error-code constants generated from `kafka_common_Error_e`
// (`cargo xtask generate-error-codes`). The harness decodes a proto
// `Error` by its code and cannot use the enum itself: `src/ffi` is behind
// the `ffi` feature, which the multilanguage test targets do not enable.
#[cfg(feature = "multilanguage-tests")]
#[expect(dead_code)]
pub mod error_code;

#[cfg(feature = "multilanguage-tests")]
#[expect(dead_code)]
pub mod backend_pool;
#[cfg(feature = "multilanguage-tests")]
#[expect(dead_code)]
pub mod multilanguage_admin;
#[cfg(feature = "multilanguage-tests")]
#[expect(dead_code)]
pub mod multilanguage_consumer;
#[cfg(feature = "multilanguage-tests")]
pub mod multilanguage_producer;
// The three macros are available with just `integration-tests` — their five
// gRPC arms are cfg'd out individually, leaving the `__rust` arm —
// so the committed integration tests can be converted into scenarios instead of
// being duplicated by them. See the macros' module docs.
#[cfg(feature = "integration-tests")]
pub mod arm_timer;
#[cfg(feature = "integration-tests")]
#[macro_use]
pub mod multilanguage_test_macro;
#[cfg(feature = "integration-tests")]
#[macro_use]
pub mod multilanguage_consumer_test_macro;
#[cfg(feature = "integration-tests")]
#[macro_use]
pub mod multilanguage_admin_test_macro;
// Helpers of the consumer scenarios, available at the same level as their macro.
#[cfg(feature = "integration-tests")]
// Fully used only once `multilanguage-tests` compiles the multilanguage suite.
#[cfg_attr(not(feature = "multilanguage-tests"), expect(dead_code))]
pub mod consumer_scenario;
