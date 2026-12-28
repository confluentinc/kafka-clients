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

//! Logins with a client certificate, to a broker that requires one.
//!
//! The scenarios of this client run on every backend and use PEM, the only
//! format it reads. Java's client shows that the certificates of the test server
//! are good in the other formats. All of them connect to the SSL listener,
//! whatever protocol the run selects.

use std::collections::HashMap;
use std::time::Duration;

use confluent_kafka::admin::DescribeClusterOptions;

use crate::common::admin_backend::AdminBackend;
use crate::common::backend_factory::AdminBackendFactory;
use crate::common::client_certificate::{ClientCertificate, KeyStoreFormat, ssl_client_config};
use crate::common::cluster_config::client_certificate_single_broker;
use crate::common::java_client::java_cluster_id;
use crate::common::test_context::TestContext;
use crate::multilanguage_admin_test;

/// A PEM certificate logs in, given as text or as a file.
async fn a_pem_certificate_logs_in<F: AdminBackendFactory>(ctx: &mut TestContext, factory: &F) {
    let backend = factory.name();
    let certificate = ClientCertificate::create(false).await;
    for format in [KeyStoreFormat::Pem, KeyStoreFormat::PemFile] {
        let admin = factory
            .create(certificate.client_config(ctx, format))
            .await
            .unwrap_or_else(|e| panic!("{backend} backend: {format:?}: create admin client: {e}"));
        let cluster = admin
            .describe_cluster(DescribeClusterOptions::new())
            .await
            .unwrap_or_else(|e| panic!("{backend} backend: {format:?}: describeCluster: {e}"));
        assert_eq!(cluster.cluster_id, ctx.cluster().cluster_id(), "{backend} backend: {format:?}");
        admin
            .close(Some(Duration::from_secs(5)))
            .await
            .unwrap_or_else(|e| panic!("{backend} backend: {format:?}: close: {e}"));
    }
    ctx.cleanup().await;
}

/// Expects the broker to refuse a client of `config` with one of these TLS
/// alerts. The alert is in the cause of the error, not in its text, so only the
/// native variant checks it: the harness gives the others no cause for this error.
async fn assert_refused<F: AdminBackendFactory>(factory: &F, config: HashMap<String, String>, alerts: &[&str]) {
    let backend = factory.name();
    let admin = factory
        .create(config)
        .await
        .unwrap_or_else(|e| panic!("{backend} backend: {alerts:?}: create admin client: {e}"));
    // With TLS 1.3 the alert comes after the client's own handshake. A client
    // that finds the connection closed before it reads the alert tries again.
    let error = admin
        .describe_cluster(DescribeClusterOptions::new().set_timeout_ms(Some(30_000)))
        .await
        .err()
        .unwrap_or_else(|| panic!("{backend} backend: {alerts:?}: the client connected"));
    assert!(error.is_ssl_authentication_error(), "{backend} backend: {alerts:?}: {error:?}");
    assert!(
        error.to_string().contains("Failed to process post-handshake messages"),
        "{backend} backend: {alerts:?}: {error}"
    );
    if backend == "rust" {
        let cause = error.source().map(ToString::to_string).unwrap_or_default();
        assert!(
            alerts.iter().any(|alert| cause.contains(alert)),
            "{backend} backend: {alerts:?}: {cause:?}"
        );
    }
    admin
        .close(Some(Duration::from_secs(5)))
        .await
        .unwrap_or_else(|e| panic!("{backend} backend: {alerts:?}: close: {e}"));
}

async fn no_certificate_is_refused<F: AdminBackendFactory>(ctx: &mut TestContext, factory: &F) {
    // The second one is from a broker on a JDK before 21.0.9.
    assert_refused(factory, ssl_client_config(ctx), &["CertificateRequired", "BadCertificate"]).await;
    ctx.cleanup().await;
}

async fn an_untrusted_certificate_is_refused<F: AdminBackendFactory>(ctx: &mut TestContext, factory: &F) {
    let certificate = ClientCertificate::create(true).await;
    let config = certificate.client_config(ctx, KeyStoreFormat::Pem);
    assert_refused(factory, config, &["CertificateUnknown"]).await;
    ctx.cleanup().await;
}

multilanguage_admin_test!(
    test_client_certificate_pem_logs_in,
    a_pem_certificate_logs_in,
    client_certificate_single_broker()
);
multilanguage_admin_test!(
    test_client_certificate_missing_is_refused,
    no_certificate_is_refused,
    client_certificate_single_broker()
);
multilanguage_admin_test!(
    test_client_certificate_untrusted_is_refused,
    an_untrusted_certificate_is_refused,
    client_certificate_single_broker()
);

/// Java's client logs in with every format this client refuses.
#[tokio::test(flavor = "multi_thread")]
async fn test_client_certificate_in_the_other_formats_logs_in_with_javas_client() {
    let mut ctx = TestContext::new(client_certificate_single_broker()).await;
    let certificate = ClientCertificate::create(false).await;
    for format in [
        KeyStoreFormat::Jks,
        KeyStoreFormat::Pkcs12,
        KeyStoreFormat::LegacyPkcs12,
        KeyStoreFormat::EncryptedPem,
    ] {
        let id = java_cluster_id(&certificate.client_config(&ctx, format))
            .await
            .unwrap_or_else(|e| panic!("the login with {format:?} failed: {e}"));
        assert_eq!(id, ctx.cluster().cluster_id(), "{format:?}");
    }

    let mut config = certificate.client_config(&ctx, KeyStoreFormat::Pkcs12);
    config.insert("ssl.keystore.password".to_string(), "wrong".to_string());
    let refusal = java_cluster_id(&config).await.expect_err("a login with a wrong store password");
    assert!(refusal.contains("keystore password was incorrect"), "{refusal}");
    ctx.cleanup().await;
}
