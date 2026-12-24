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

//! Integration tests for the admin SASL/SCRAM credential RPCs against a real
//! Kafka broker.
//!
//! Mirrors the describeUserScramCredentials / alterUserScramCredentials scenarios
//! in Java's `KafkaAdminClientIntegrationTest`, exercising the real network engine
//! and — crucially — the real PBKDF2 salting path end to end rather than the
//! `MockClient` unit-test harness.
//!
//! Each scenario is a body generic over
//! [`AdminBackendFactory`](crate::common::backend_factory::AdminBackendFactory)
//! and registered with [`multilanguage_admin_test!`], so it runs against the
//! native Rust client and every language binding. The salt goes with the
//! password, so each backend hashes it with the salt this test drew, not with
//! one of its own. (`MockAdminClient` is no help here — Java's mock throws
//! `UnsupportedOperationException` for both SCRAM RPCs,
//! `MockAdminClient#describeUserScramCredentials` and
//! `MockAdminClient#alterUserScramCredentials`, which the Rust mock mirrors.)
//!
//! Isolation: the scenario scopes its assertions to a unique username derived
//! from the per-test `TestContext` prefix, so it is safe on the shared pooled
//! broker and never asserts global emptiness or credential counts.
//!
//! # Two things the broker will not return, and one it cannot
//!
//! The **salted password and the salt are write-only** for an admin client:
//! `describeUserScramCredentials` returns only the mechanism and the iteration
//! count, so those two are what the round-trip asserts.
//!
//! That has a direct consequence for the salt's absent-vs-present-empty
//! distinction, which `upsert_with_an_explicitly_empty_salt_is_accepted` below
//! exercises: **it is not observable through the admin RPCs in either direction.**
//! `describeUserScramCredentials` carries no salt field, and
//! `org.apache.kafka.controller.ScramControlManager#validateUpsertion` checks only
//! the username, the mechanism and the iteration bounds — a zero-length salt is stored as
//! readily as a generated one. So the scenario below asserts cross-backend
//! *agreement* on acceptance and on the mechanism/iteration round-trip; it is
//! not a regression test for the collapse the `has_salts` flag fixed. That
//! regression is pinned at the boundary where it lived, by
//! `read_scram_alterations_distinguishes_an_absent_salt_from_a_present_empty_one`
//! (`src/ffi/admin.rs`),
//! `test_scram_alteration_rows_keep_an_absent_salt_apart_from_an_empty_one`
//! (`python/test/unit/test_admin.py`) and the mixed-salt row in
//! `test_mock_admin_alter_user_scram_credentials_reports_unsupported_per_user`
//! (`c/tests/test_mock_admin.c`). Compare
//! `create_partitions_with_an_empty_assignment_list_is_rejected`
//! (`admin_partitions_records_test.rs`), where the same class of defect *is*
//! broker-observable because the controller compares the assignment count.
//!
//! What the broker stored is checked by logging in with it:
//! `a_created_user_logs_in_with_javas_client` below does so with Java's client,
//! which derives the salted password again from the password.
//!
//! References below to `admin.py` (and `python/test/unit/test_admin.py`) name the
//! legacy Python admin binding and its tests, which are removed; the Python arm
//! now runs on `confluent_kafka.admin`.

use std::time::Duration;

use confluent_kafka::admin::{
    AlterUserScramCredentialsOptions, DescribeUserScramCredentialsOptions, ScramCredentialInfo, ScramMechanism,
    UserScramCredentialAlteration, UserScramCredentialDeletion, UserScramCredentialUpsertion,
};

use crate::common::admin_backend::{AdminBackend, admin_for, all_of_exactly};
use crate::common::backend_factory::AdminBackendFactory;
use crate::common::java_client::java_cluster_id;
use crate::common::scram::{create_scram_user, scram_client_config};
use crate::common::test_context::TestContext;
use crate::common::test_utils::wait_until_true_with_timeout;
use crate::multilanguage_admin_test;

/// How long to poll for a credential change to reach the brokers. Mirrors the
/// `5000L` that `ClientQuotasRequestTest` passes to
/// `TestUtils.retryOnExceptionWithTimeout`.
const SCRAM_PROPAGATION_TIMEOUT_MS: u64 = 5_000;
const SCRAM_PROPAGATION_PAUSE_MS: u64 = 100;

/// Applies one alteration and asserts the user was accepted.
async fn alter<B: AdminBackend>(admin: &B, user: &str, alteration: UserScramCredentialAlteration, what: &str) {
    let altered = admin
        .alter_user_scram_credentials(std::slice::from_ref(&alteration), AlterUserScramCredentialsOptions::new())
        .await
        .unwrap_or_else(|e| panic!("{} backend: {what}: {e}", admin.name()));
    // `all_of_exactly` rather than `all_of`: the fold alone returns Ok for an
    // empty map, so a backend answering with no entries would pass silently.
    all_of_exactly(admin, &altered, std::slice::from_ref(&user.to_string()), what);
}

/// Describes exactly one user, returning that user's outcome (or `None` when the
/// response carried no entry for them at all).
async fn describe_one<B: AdminBackend>(
    admin: &B,
    user: &str,
) -> Option<Result<confluent_kafka::admin::UserScramCredentialsDescription, confluent_kafka::common::Error>> {
    admin
        .describe_user_scram_credentials(
            std::slice::from_ref(&user.to_string()),
            DescribeUserScramCredentialsOptions::new(),
        )
        .await
        .unwrap_or_else(|e| panic!("{} backend: describe SCRAM credentials: {e}", admin.name()))
        .get(user)
        .cloned()
}

// ---------------------------------------------------------------------------
// Test bodies — generic over AdminBackendFactory
// ---------------------------------------------------------------------------

/// Upsert -> describe -> delete round-trip for a SCRAM-SHA-256 credential.
async fn upsert_describe_delete_scram_credential_round_trips<F: AdminBackendFactory>(
    ctx: &mut TestContext,
    factory: &F,
) {
    let admin = admin_for(factory, ctx).await;
    let backend = factory.name();

    // A unique, self-scoped username so assertions never touch another test's
    // credentials on the shared broker.
    let user = ctx.group_id("scram_roundtrip_user");
    let mechanism = ScramMechanism::ScramSha256;
    let iterations = 8192;

    // 1. Upsert. This runs the real PBKDF2 salting path.
    let upsertion =
        UserScramCredentialUpsertion::with_str(&user, ScramCredentialInfo::new(mechanism, iterations), "password");
    alter(
        &admin,
        &user,
        upsertion.into(),
        "alterUserScramCredentials upserting SCRAM-SHA-256",
    )
    .await;

    // 2. Describe our user and assert the mechanism and iteration count round
    //    trip. Credential changes reach the brokers asynchronously, so the whole
    //    read-back is polled (Java: `TestUtils.retryOnExceptionWithTimeout`).
    wait_until_true_with_timeout(
        || async {
            matches!(describe_one(&admin, &user).await, Some(Ok(description))
                if description.credential_infos().len() == 1)
        },
        &format!("{backend} backend: {user} should have exactly one SCRAM credential after the upsert"),
        SCRAM_PROPAGATION_TIMEOUT_MS,
        SCRAM_PROPAGATION_PAUSE_MS,
    )
    .await;

    let description = describe_one(&admin, &user)
        .await
        .unwrap_or_else(|| panic!("{backend} backend: {user} should have an outcome in the describe result"))
        .unwrap_or_else(|e| panic!("{backend} backend: describe {user}: {e}"));
    assert_eq!(
        description.name(),
        user,
        "{backend} backend: the description should name the requested user"
    );
    assert_eq!(
        description.credential_infos().len(),
        1,
        "{backend} backend: expected exactly one credential, got {description:?}"
    );
    let info = &description.credential_infos()[0];
    assert_eq!(
        info.mechanism(),
        mechanism,
        "{backend} backend: the mechanism should round-trip, got {:?}",
        info.mechanism()
    );
    assert_eq!(
        info.iterations(),
        iterations,
        "{backend} backend: the iteration count should round-trip, got {}",
        info.iterations()
    );

    // 3. Delete the credential.
    let deletion: UserScramCredentialAlteration = UserScramCredentialDeletion::new(&user, mechanism).into();
    alter(&admin, &user, deletion, "alterUserScramCredentials deleting the credential").await;

    // 4. Describe again. Our user now has *no* credential, which the per-user shape
    //    reports as a successful description with an **empty** credential list
    //    rather than as an error — Java's `all()` treats the broker's
    //    RESOURCE_NOT_FOUND that way. The FFI's row carries that RESOURCE_NOT_FOUND
    //    (Java's `description(user)`), and the C and Python servers map it back to
    //    an empty description, as the native backend answers. The distinction matters: an `Err` here would mean the describe failed, which
    //    is a different outcome from "the user exists with nothing configured".
    wait_until_true_with_timeout(
        || async {
            matches!(describe_one(&admin, &user).await, Some(Ok(description))
                if description.credential_infos().is_empty())
        },
        &format!("{backend} backend: {user} should be described with no credentials after the delete"),
        SCRAM_PROPAGATION_TIMEOUT_MS,
        SCRAM_PROPAGATION_PAUSE_MS,
    )
    .await;

    admin
        .close(Some(Duration::from_secs(5)))
        .await
        .unwrap_or_else(|e| panic!("{backend} backend: close: {e}"));
    ctx.cleanup().await;
}

/// An upsertion carrying an **explicitly empty** salt reaches the broker as
/// Java's four-argument `UserScramCredentialUpsertion` constructor and is
/// accepted, identically on every backend.
///
/// Not a conversion of a committed test. Java's three-argument constructor
/// *generates* a random salt while the four-argument one takes the caller's
/// bytes verbatim, and its `Objects.requireNonNull(salt)` accepts a zero-length
/// array
/// (`UserScramCredentialUpsertion#UserScramCredentialUpsertion(String,ScramCredentialInfo,byte[],byte[])`),
/// so `salt = []` is a representable and distinct request. Until `alterUserScramCredentials` grew a
/// `has_salts` column, the C boundary decided with `salt.is_empty()` and quietly
/// substituted 26 generated bytes for it.
///
/// **Observability caveat — read the module note above.** The broker neither
/// returns the salt nor validates its length, so this scenario cannot see which
/// constructor was chosen; it would have passed before the fix too. What it does
/// prove is that the fixed path is *live*: a zero-length salt survives PBKDF2
/// (`ScramFormatter::hi` with an empty salt), reaches the broker, and is stored,
/// on the native client and through every FFI-backed server alike — so the
/// constructor that takes a salt is exercised end to end rather than only in
/// unit tests.
async fn upsert_with_an_explicitly_empty_salt_is_accepted<F: AdminBackendFactory>(ctx: &mut TestContext, factory: &F) {
    let admin = admin_for(factory, ctx).await;
    let backend = factory.name();

    let user = ctx.group_id("scram_empty_salt_user");
    let mechanism = ScramMechanism::ScramSha512;
    let iterations = 8192;

    let upsertion = UserScramCredentialUpsertion::with_salt(
        &user,
        ScramCredentialInfo::new(mechanism, iterations),
        b"password".to_vec(),
        Vec::new(),
    );
    assert!(
        upsertion.salt().is_empty(),
        "{backend} backend: the fixture must carry a zero-length salt, not a generated one"
    );
    alter(
        &admin,
        &user,
        upsertion.into(),
        "alterUserScramCredentials upserting with an explicitly empty salt",
    )
    .await;

    // The credential is stored and describable, so the empty salt was not
    // rejected anywhere along the path.
    wait_until_true_with_timeout(
        || async {
            matches!(describe_one(&admin, &user).await, Some(Ok(description))
                if description.credential_infos().len() == 1)
        },
        &format!("{backend} backend: {user} should have exactly one SCRAM credential after the empty-salt upsert"),
        SCRAM_PROPAGATION_TIMEOUT_MS,
        SCRAM_PROPAGATION_PAUSE_MS,
    )
    .await;

    let description = describe_one(&admin, &user)
        .await
        .unwrap_or_else(|| panic!("{backend} backend: {user} should have an outcome in the describe result"))
        .unwrap_or_else(|e| panic!("{backend} backend: describe {user}: {e}"));
    let info = &description.credential_infos()[0];
    assert_eq!(
        info.mechanism(),
        mechanism,
        "{backend} backend: the mechanism should round-trip, got {:?}",
        info.mechanism()
    );
    assert_eq!(
        info.iterations(),
        iterations,
        "{backend} backend: the iteration count should round-trip, got {}",
        info.iterations()
    );

    // Clean up after ourselves on the shared pooled broker.
    let deletion: UserScramCredentialAlteration = UserScramCredentialDeletion::new(&user, mechanism).into();
    alter(&admin, &user, deletion, "alterUserScramCredentials deleting the credential").await;

    admin
        .close(Some(Duration::from_secs(5)))
        .await
        .unwrap_or_else(|e| panic!("{backend} backend: close: {e}"));
    ctx.cleanup().await;
}

/// A user this client creates logs in with Java's client, so the password is
/// hashed as Java's `ScramFormatter` does it. The name has the characters SCRAM
/// must encode, as in Java's
/// `SaslAuthenticatorTest#testScramUsernameWithSpecialCharacters`, and the
/// password one that is not ASCII: Java hashes its UTF-8 bytes. The language
/// servers get the password as those bytes, so how a binding encodes a password
/// given as text is not tested here.
async fn a_created_user_logs_in_with_javas_client<F: AdminBackendFactory>(ctx: &mut TestContext, factory: &F) {
    let admin = admin_for(factory, ctx).await;
    let backend = factory.name();
    let user = ctx.group_id("special user= test,scram");
    let password = "pässword";

    // Both first: the second must not replace the first.
    let mechanisms = [ScramMechanism::ScramSha256, ScramMechanism::ScramSha512];
    for mechanism in mechanisms {
        create_scram_user(ctx, &admin, &user, mechanism, password).await;
    }
    for mechanism in mechanisms {
        let name = mechanism.mechanism_name();
        let id = java_cluster_id(&scram_client_config(ctx, mechanism, &user, password))
            .await
            .unwrap_or_else(|e| panic!("{backend} backend: the login with {name} failed: {e}"));
        assert_eq!(id, ctx.cluster().cluster_id(), "{backend} backend: {name}");

        let refusal = java_cluster_id(&scram_client_config(ctx, mechanism, &user, "wrong"))
            .await
            .expect_err("a login with a wrong password");
        let message = format!(
            "Authentication failed during authentication due to invalid credentials with SASL mechanism {name}"
        );
        assert!(refusal.contains(&message), "{backend} backend: {refusal}");
    }

    admin
        .close(Some(Duration::from_secs(5)))
        .await
        .unwrap_or_else(|e| panic!("{backend} backend: close: {e}"));
    ctx.cleanup().await;
}

multilanguage_admin_test!(
    test_upsert_describe_delete_scram_credential_round_trips,
    upsert_describe_delete_scram_credential_round_trips
);
multilanguage_admin_test!(
    test_upsert_with_an_explicitly_empty_salt_is_accepted,
    upsert_with_an_explicitly_empty_salt_is_accepted
);
multilanguage_admin_test!(
    test_a_created_user_logs_in_with_javas_client,
    a_created_user_logs_in_with_javas_client
);
