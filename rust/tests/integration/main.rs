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

//! Integration tests against a real Kafka broker in Docker.
//!
//! Mirrors Java integration test packages.
//! Requires: `cargo test --features integration-tests`

#![cfg(feature = "integration-tests")]

#[path = "../common/mod.rs"]
mod common;
// Not part of `common`: see the module docs.
#[path = "../common/integrity/mod.rs"]
mod integrity;

mod admin_acls_test;
mod admin_bootstrap_controllers_test;
mod admin_cluster_configs_test;
mod admin_controllers_test;
mod admin_delegation_tokens_test;
mod admin_elections_reassignments_offsets_test;
mod admin_examples_test;
mod admin_features_test;
mod admin_group_offsets_test;
mod admin_groups_test;
mod admin_log_dirs_test;
mod admin_partitions_records_test;
mod admin_quotas_test;
mod admin_scram_test;
mod admin_ssl_test;
mod admin_topics_test;
mod admin_transactions_test;
mod base_consumer_test;
mod bootstrap_resolution_test;
mod client_authentication_failure_test;
mod client_rebootstrap_test;
mod cluster_lifecycle_test;
mod consumer_bounce_test;
mod consumer_test;
mod consumer_topic_creation_test;
mod integrity_test;
#[cfg(feature = "multilanguage-tests")]
mod multilanguage_admin_test;
#[cfg(feature = "multilanguage-tests")]
mod multilanguage_consumer_test;
mod plaintext_consumer_assign_test;
mod plaintext_consumer_assignors_test;
mod plaintext_consumer_callback_test;
mod plaintext_consumer_close_test;
mod plaintext_consumer_commit_test;
mod plaintext_consumer_fetch_test;
mod plaintext_consumer_poll_test;
mod plaintext_consumer_subscription_test;
mod plaintext_consumer_test;
mod producer_send_while_deletion_test;
// Gated on `integration-tests`, NOT `multilanguage-tests`: the module holds two
// rust-only tests (`test_close_with_zero_timeout_aborts_pending`,
// `test_wrong_serializer_errors_send`) whose own attributes are
// `#[cfg(feature = "integration-tests")]`. Under the narrower gate the module
// never compiled in a plain integration run, so those attributes were dead and
// `make test-integration` ran zero producer tests. Its scenarios need no gate
// of their own: `multilanguage_test!` gates each gRPC arm on
// `multilanguage-tests`, so without that feature only the `__rust` arms build.
#[cfg(feature = "integration-tests")]
mod producer_test;
mod producer_transactions_test;
mod sasl_plain_plaintext_consumer_test;
mod sasl_reauthentication_test;
mod sasl_ssl_consumer_test;
mod share_consumer_callback_test;
mod share_consumer_delivery_test;
mod share_consumer_dlq_test;
mod share_consumer_lag_test;
mod share_consumer_rack_aware_test;
mod share_consumer_renew_test;
mod share_consumer_test;
mod share_consumer_test_base;
mod ssl_consumer_test;
mod transactions_bounce_test;
