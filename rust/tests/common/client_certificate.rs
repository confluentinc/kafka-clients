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

//! A client certificate of the test server, and the settings of a client that
//! logs in with it, in every key store format Java's clients read.
//!
//! The brokers of every cluster accept the certificate, and those of
//! [`client_certificate_single_broker`](super::cluster_config::client_certificate_single_broker)
//! require one on their SSL listener.

use std::collections::HashMap;
use std::path::PathBuf;

use multilanguage_test_server::kafka_test_server as proto;
use proto::kafka_cluster_service_client::KafkaClusterServiceClient;

use super::admin_backend::admin_config;
use super::kafka_test_server::KafkaTestServer;
use super::test_context::TestContext;

/// How a client is given its certificate and key.
#[derive(Clone, Copy, Debug)]
pub enum KeyStoreFormat {
    Jks,
    Pkcs12,
    /// PKCS12 with the algorithms of JDKs before 8u301 and 11.0.12.
    LegacyPkcs12,
    /// PEM text in the settings.
    Pem,
    PemFile,
    /// PEM text in the settings, the key encrypted.
    EncryptedPem,
}

/// A certificate with its key, and the directory of the files that its settings
/// name. Dropping it deletes them.
pub struct ClientCertificate {
    certificate: proto::ClientCertificate,
    directory: PathBuf,
}

impl ClientCertificate {
    /// Issues a certificate; with `untrusted`, one that no broker accepts. The
    /// password of its key is not the one of its stores.
    ///
    /// # Panics
    ///
    /// When the test server cannot issue it.
    pub async fn create(untrusted: bool) -> Self {
        let request = proto::CreateClientCertificateRequest {
            key_password: "key-secret".to_string(),
            untrusted,
            ..Default::default()
        };
        let certificate =
            KafkaTestServer::get()
                .call(|channel| async move {
                    KafkaClusterServiceClient::new(channel).create_client_certificate(request).await
                })
                .await
                .unwrap_or_else(|e| panic!("could not create a client certificate: {e}"));
        let directory = std::env::temp_dir().join(format!("kafka-client-certificate-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir(&directory).unwrap_or_else(|e| panic!("could not create {}: {e}", directory.display()));
        let pem = format!("{}{}", certificate.private_key_pem, certificate.certificate_chain_pem);
        for (file, content) in [
            ("client.jks", certificate.jks.as_slice()),
            ("client.p12", &certificate.pkcs12),
            ("client-legacy.p12", &certificate.legacy_pkcs12),
            ("client.pem", pem.as_bytes()),
            ("truststore.jks", &certificate.trust_store_jks),
            ("truststore.p12", &certificate.trust_store_pkcs12),
        ] {
            std::fs::write(directory.join(file), content).unwrap_or_else(|e| panic!("could not write {file}: {e}"));
        }
        Self { certificate, directory }
    }

    /// The settings of a client that logs in to the SSL listener with this
    /// certificate. The trust store is of the same type as the key store.
    pub fn client_config(&self, ctx: &TestContext, format: KeyStoreFormat) -> HashMap<String, String> {
        let certificate = &self.certificate;
        let chain = ("ssl.keystore.certificate.chain", certificate.certificate_chain_pem.clone());
        let settings = match format {
            KeyStoreFormat::Jks => return self.store_config(ctx, "JKS", "client.jks", "truststore.jks"),
            KeyStoreFormat::Pkcs12 => return self.store_config(ctx, "PKCS12", "client.p12", "truststore.p12"),
            KeyStoreFormat::LegacyPkcs12 => {
                return self.store_config(ctx, "PKCS12", "client-legacy.p12", "truststore.p12");
            },
            KeyStoreFormat::Pem => vec![chain, ("ssl.keystore.key", certificate.private_key_pem.clone())],
            KeyStoreFormat::PemFile => vec![("ssl.keystore.location", self.path("client.pem"))],
            KeyStoreFormat::EncryptedPem => vec![
                chain,
                ("ssl.keystore.key", certificate.encrypted_private_key_pem.clone()),
                ("ssl.key.password", certificate.key_password.clone()),
            ],
        };
        let mut config = ssl_client_config(ctx);
        config.insert("ssl.keystore.type".to_string(), "PEM".to_string());
        config.extend(settings.into_iter().map(|(key, value)| (key.to_string(), value)));
        config
    }

    fn store_config(
        &self,
        ctx: &TestContext,
        store_type: &str,
        key_store: &str,
        trust_store: &str,
    ) -> HashMap<String, String> {
        let mut config = ssl_client_config(ctx);
        config.remove("ssl.truststore.certificates");
        let settings = [
            ("ssl.keystore.type", store_type.to_string()),
            ("ssl.keystore.location", self.path(key_store)),
            ("ssl.keystore.password", self.certificate.store_password.clone()),
            ("ssl.key.password", self.certificate.key_password.clone()),
            ("ssl.truststore.type", store_type.to_string()),
            ("ssl.truststore.location", self.path(trust_store)),
            ("ssl.truststore.password", self.certificate.store_password.clone()),
        ];
        config.extend(settings.map(|(key, value)| (key.to_string(), value)));
        config
    }

    fn path(&self, file: &str) -> String {
        self.directory.join(file).to_str().expect("a UTF-8 path").to_string()
    }
}

impl Drop for ClientCertificate {
    fn drop(&mut self) {
        if let Err(e) = std::fs::remove_dir_all(&self.directory) {
            eprintln!("could not delete {}: {e}", self.directory.display());
        }
    }
}

/// The settings of a client of the SSL listener without a certificate.
pub fn ssl_client_config(ctx: &TestContext) -> HashMap<String, String> {
    let mut config = admin_config(ctx.ssl_bootstrap_servers());
    config.insert("security.protocol".to_string(), "SSL".to_string());
    config.insert("ssl.truststore.type".to_string(), "PEM".to_string());
    config.insert("ssl.truststore.certificates".to_string(), ctx.ca_cert_pem().to_string());
    config
}
