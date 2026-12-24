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

//! SCRAM users of a test cluster, and the settings of a client that logs in as
//! one of them.
//!
//! Every cluster accepts SCRAM-SHA-256 and SCRAM-SHA-512 on its SASL listeners,
//! and has the user [`SASL_USERNAME`](super::kafka_cluster::SASL_USERNAME) for
//! both. A test that needs another user creates it with [`create_scram_user`].

use std::collections::HashMap;

use confluent_kafka::admin::{
    AlterUserScramCredentialsOptions, ScramCredentialInfo, ScramMechanism, UserScramCredentialUpsertion,
};

use super::admin_backend::{AdminBackend, all_of_exactly};
use super::test_context::TestContext;

/// The iterations of the users created here: Java's default for `kafka-configs`.
const ITERATIONS: i32 = 4096;

/// Creates `user` for one mechanism, or changes its password, and returns once
/// every broker accepts it. A user that has both mechanisms is created by two
/// calls.
///
/// # Panics
///
/// When the cluster refuses the user.
pub async fn create_scram_user<B: AdminBackend>(
    ctx: &TestContext,
    admin: &B,
    user: &str,
    mechanism: ScramMechanism,
    password: &str,
) {
    let backend = admin.name();
    let upsertion =
        UserScramCredentialUpsertion::with_str(user, ScramCredentialInfo::new(mechanism, ITERATIONS), password);
    let altered = admin
        .alter_user_scram_credentials(&[upsertion.into()], AlterUserScramCredentialsOptions::new())
        .await
        .unwrap_or_else(|e| panic!("{backend} backend: create SCRAM user {user}: {e}"));
    all_of_exactly(admin, &altered, &[user.to_string()], "alterUserScramCredentials");
    ctx.cluster().ensure_consistent_metadata().await;
}

/// The settings of a client that logs in as `username` with `mechanism` over
/// the SASL_PLAINTEXT listener. Neither argument may contain a `"` or a `\`.
pub fn scram_client_config(
    ctx: &TestContext,
    mechanism: ScramMechanism,
    username: &str,
    password: &str,
) -> HashMap<String, String> {
    HashMap::from([
        (
            "bootstrap.servers".to_string(),
            ctx.sasl_plaintext_bootstrap_servers().to_string(),
        ),
        ("security.protocol".to_string(), "SASL_PLAINTEXT".to_string()),
        ("sasl.mechanism".to_string(), mechanism.mechanism_name().to_string()),
        (
            "sasl.jaas.config".to_string(),
            format!(
                "org.apache.kafka.common.security.scram.ScramLoginModule required \
                 username=\"{username}\" password=\"{password}\";"
            ),
        ),
    ])
}
