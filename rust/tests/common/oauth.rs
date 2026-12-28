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

//! Clients of the test server's OAuth login server, and the settings of a
//! client that logs in as one of them.
//!
//! All tests share the login server, and what it is told about one client
//! touches no other. So each test registers a client of its own. The brokers
//! accept its tokens on a cluster with
//! [`ClusterConfig::oauth`](super::cluster_config::ClusterConfig::oauth), as the
//! principal `User:<client id>`.

use std::collections::HashMap;

use multilanguage_test_server::kafka_test_server::o_auth_service_client::OAuthServiceClient;
use multilanguage_test_server::kafka_test_server::{CreateOAuthClientRequest, OAuthClient, TokenSettings};

use super::kafka_test_server::KafkaTestServer;
use super::test_context::TestContext;

/// Registers a client with a generated id and secret, whose token requests are
/// answered as `settings` says. The default settings give valid tokens.
///
/// # Panics
///
/// When the test server refuses the settings.
pub async fn create_oauth_client(settings: TokenSettings) -> OAuthClient {
    let request = CreateOAuthClientRequest { settings: Some(settings), ..Default::default() };
    KafkaTestServer::get()
        .call(|channel| async move { OAuthServiceClient::new(channel).create_o_auth_client(request).await })
        .await
        .unwrap_or_else(|e| panic!("could not register an OAuth client: {e}"))
}

/// The settings of a client that gets a token as `client`, with its secret, and
/// logs in over the SASL_PLAINTEXT listener. Java's client also needs
/// `sasl.login.callback.handler.class`.
pub fn oauth_client_config(ctx: &TestContext, client: &OAuthClient) -> HashMap<String, String> {
    [
        ("bootstrap.servers", ctx.sasl_plaintext_bootstrap_servers()),
        ("security.protocol", "SASL_PLAINTEXT"),
        ("sasl.mechanism", "OAUTHBEARER"),
        (
            "sasl.jaas.config",
            "org.apache.kafka.common.security.oauthbearer.OAuthBearerLoginModule required;",
        ),
        ("sasl.oauthbearer.token.endpoint.url", &client.token_url),
        ("sasl.oauthbearer.client.credentials.client.id", &client.id),
        ("sasl.oauthbearer.client.credentials.client.secret", &client.secret),
    ]
    .map(|(key, value)| (key.to_string(), value.to_string()))
    .into()
}
