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

//! The admin client's SSL configuration against a real broker, on every
//! backend: `ssl.protocol`, `ssl.enabled.protocols`, `ssl.cipher.suites`,
//! `ssl.truststore.type` and `ssl.keystore.type`.
//!
//! Each scenario is a body generic over
//! [`AdminBackendFactory`](crate::common::backend_factory::AdminBackendFactory),
//! registered with [`multilanguage_admin_test!`], so the same configuration
//! reaches the native Rust client and each binding through its gRPC server's
//! config map. The scenarios run in the SSL runs (`INTEGRATION_TEST_PROTOCOL=ssl`)
//! and return at once in the others, where the SSL keys do not apply.
//!
//! What Java does with each key is `DefaultSslEngineFactory`'s: the enabled
//! protocols and cipher suites are set on the `SSLEngine`, and the handshake
//! uses one of each that both sides support; the store types name the
//! `KeyStore` to load. The core keeps TLS 1.2 and 1.3 and PEM stores only, and
//! refuses the rest when the client is built (`SslFactory::new`).

use std::collections::HashMap;
use std::time::Duration;

use confluent_kafka::admin::DescribeClusterOptions;
use confluent_kafka::common::Error;

use crate::common::admin_backend::{AdminBackend, admin_config_for};
use crate::common::backend_factory::AdminBackendFactory;
use crate::common::test_context::{TestContext, TestProtocol};
use crate::multilanguage_admin_test;

/// A TLS 1.2 cipher suite the broker's ECDSA certificate can be used with.
const TLS12_SUITE: &str = "TLS_ECDHE_ECDSA_WITH_AES_128_GCM_SHA256";
/// A TLS 1.3 cipher suite, which a TLS 1.2 handshake cannot use.
const TLS13_SUITE: &str = "TLS_AES_128_GCM_SHA256";

/// The admin configuration of this SSL run with `extra` added, or `None` in
/// a run of another protocol.
fn ssl_config<F: AdminBackendFactory>(
    factory: &F,
    ctx: &TestContext,
    extra: &[(&str, &str)],
) -> Option<HashMap<String, String>> {
    if ctx.protocol() != TestProtocol::Ssl {
        eprintln!("skipping: the admin SSL scenarios run with INTEGRATION_TEST_PROTOCOL=ssl");
        return None;
    }
    let mut config = admin_config_for(factory, ctx);
    for (key, value) in extra {
        config.insert((*key).to_string(), (*value).to_string());
    }
    Some(config)
}

/// Creates an admin client of `config`, describes the cluster over it and
/// closes it: the connection works.
async fn assert_connects<F: AdminBackendFactory>(factory: &F, config: HashMap<String, String>, what: &str) {
    let backend = factory.name();
    let admin = factory
        .create(config)
        .await
        .unwrap_or_else(|e| panic!("{backend} backend: {what}: create admin client: {e}"));
    let cluster = admin
        .describe_cluster(DescribeClusterOptions::new())
        .await
        .unwrap_or_else(|e| panic!("{backend} backend: {what}: describeCluster: {e}"));
    assert!(!cluster.nodes.is_empty(), "{backend} backend: {what}: no nodes");
    admin
        .close(Some(Duration::from_secs(5)))
        .await
        .unwrap_or_else(|e| panic!("{backend} backend: {what}: close: {e}"));
}

/// The text of `error` and of its causes.
fn error_chain(error: &Error) -> String {
    let mut text = error.to_string();
    let mut source = std::error::Error::source(error);
    while let Some(cause) = source {
        text.push_str(" | ");
        text.push_str(&cause.to_string());
        source = cause.source();
    }
    text
}

/// Creates an admin client of `config` and expects the core to refuse it, with
/// `expected` in the error's text: when the client is built, or, where a
/// binding builds it lazily, at its first call.
async fn assert_refused<F: AdminBackendFactory>(
    factory: &F,
    config: HashMap<String, String>,
    expected: &str,
    what: &str,
) {
    let backend = factory.name();
    let error = match factory.create(config).await {
        Err(e) => e,
        Ok(admin) => {
            let error = admin
                .describe_cluster(DescribeClusterOptions::new().set_timeout_ms(Some(10_000)))
                .await
                .err()
                .unwrap_or_else(|| panic!("{backend} backend: {what}: the client connected"));
            let _ = admin.close(Some(Duration::from_secs(5))).await;
            error
        },
    };
    let text = error_chain(&error);
    assert!(
        text.contains(expected),
        "{backend} backend: {what}: expected the core's error {expected:?}, got {text:?} ({error:?})"
    );
}

/// TLSv1.3 alone connects, as Java's `SSLEngine` with
/// `ssl.enabled.protocols=TLSv1.3` negotiates it with the broker.
async fn tls13_only_connects<F: AdminBackendFactory>(ctx: &mut TestContext, factory: &F) {
    let Some(config) = ssl_config(
        factory,
        ctx,
        &[("ssl.protocol", "TLSv1.3"), ("ssl.enabled.protocols", "TLSv1.3")],
    ) else {
        return;
    };
    assert_connects(factory, config, "TLSv1.3 only").await;
    ctx.cleanup().await;
}

/// TLSv1.2 with a TLS 1.2 cipher suite the broker supports connects.
async fn tls12_with_a_tls12_suite_connects<F: AdminBackendFactory>(ctx: &mut TestContext, factory: &F) {
    let Some(config) = ssl_config(
        factory,
        ctx,
        &[
            ("ssl.protocol", "TLSv1.2"),
            ("ssl.enabled.protocols", "TLSv1.2"),
            ("ssl.cipher.suites", TLS12_SUITE),
        ],
    ) else {
        return;
    };
    assert_connects(factory, config, "TLSv1.2 with a TLS 1.2 suite").await;
    ctx.cleanup().await;
}

/// TLSv1.2 with only TLS 1.3 cipher suites cannot connect: no enabled protocol
/// can use an enabled suite. Java's handshake fails ("No appropriate protocol");
/// the core refuses the configuration when the client is built.
async fn tls12_with_only_tls13_suites_is_refused<F: AdminBackendFactory>(ctx: &mut TestContext, factory: &F) {
    let Some(config) = ssl_config(
        factory,
        ctx,
        &[
            ("ssl.protocol", "TLSv1.2"),
            ("ssl.enabled.protocols", "TLSv1.2"),
            ("ssl.cipher.suites", TLS13_SUITE),
        ],
    ) else {
        return;
    };
    assert_refused(
        factory,
        config,
        "No TLS protocol of ssl.enabled.protocols = [TLSv1.2]",
        "TLSv1.2 with a TLS 1.3 suite",
    )
    .await;
    ctx.cleanup().await;
}

/// An unknown cipher suite name is refused, with Java's JSSE text
/// "Unsupported CipherSuite: <name>".
async fn an_unknown_cipher_suite_is_refused<F: AdminBackendFactory>(ctx: &mut TestContext, factory: &F) {
    let Some(config) = ssl_config(factory, ctx, &[("ssl.cipher.suites", "TLS_NO_SUCH_SUITE")]) else {
        return;
    };
    assert_refused(
        factory,
        config,
        "Unsupported CipherSuite: TLS_NO_SUCH_SUITE",
        "an unknown cipher suite",
    )
    .await;
    ctx.cleanup().await;
}

/// `ssl.truststore.type=PEM` and `ssl.keystore.type=PEM` connect; the core
/// supports no other store type, and refuses `JKS` and `PKCS12` as "not
/// supported".
async fn store_types_pem_connects_jks_and_pkcs12_are_refused<F: AdminBackendFactory>(
    ctx: &mut TestContext,
    factory: &F,
) {
    let Some(pem) = ssl_config(factory, ctx, &[("ssl.truststore.type", "PEM"), ("ssl.keystore.type", "PEM")]) else {
        return;
    };
    assert_connects(factory, pem, "PEM stores").await;
    for (key, value, expected) in [
        ("ssl.truststore.type", "JKS", "JKS format is not supported for truststore"),
        ("ssl.truststore.type", "PKCS12", "PKCS12 format is not supported for truststore"),
        ("ssl.keystore.type", "JKS", "JKS format is not supported for keystore"),
        ("ssl.keystore.type", "PKCS12", "PKCS12 format is not supported for keystore"),
    ] {
        let config = ssl_config(factory, ctx, &[(key, value)]).expect("an SSL run");
        assert_refused(factory, config, expected, &format!("{key}={value}")).await;
    }
    ctx.cleanup().await;
}

multilanguage_admin_test!(test_ssl_tls13_only_connects, tls13_only_connects);
multilanguage_admin_test!(test_ssl_tls12_with_a_tls12_suite_connects, tls12_with_a_tls12_suite_connects);
multilanguage_admin_test!(
    test_ssl_tls12_with_only_tls13_suites_is_refused,
    tls12_with_only_tls13_suites_is_refused
);
multilanguage_admin_test!(test_ssl_an_unknown_cipher_suite_is_refused, an_unknown_cipher_suite_is_refused);
multilanguage_admin_test!(
    test_ssl_store_types_pem_connects_jks_and_pkcs12_are_refused,
    store_types_pem_connects_jks_and_pkcs12_are_refused
);
