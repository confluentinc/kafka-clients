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

//! Harness tests for the test server's OAuth login server
//! ([`oauth`](crate::common::oauth)).
//!
//! These are harness tests, not translations of a Java test. They pin what a
//! test of an OAUTHBEARER login relies on: the settings of
//! [`oauth_client_config`] log in, the login server refuses a wrong secret, and
//! the broker refuses a token that is not meant for it. Java's client logs in,
//! as the reference for all three.

use multilanguage_test_server::kafka_test_server::{OAuthClient, TokenSettings};

use crate::common::cluster_config::oauth_single_broker;
use crate::common::java_client::java_cluster_id;
use crate::common::oauth::{create_oauth_client, oauth_client_config};
use crate::common::test_context::TestContext;

/// What only the login server says, in its answer to a token request.
const LOGIN_SERVER_REFUSAL: &str = "invalid_client";
/// What only the broker says, in its answer to a login with a token.
const BROKER_REFUSAL: &str = r#"{"status":"invalid_token"}"#;

/// Logs in as `client` with Java's client, as [`java_cluster_id`] does.
async fn log_in(ctx: &TestContext, client: &OAuthClient) -> Result<String, String> {
    let mut config = oauth_client_config(ctx, client);
    config.insert(
        "sasl.login.callback.handler.class".to_string(),
        "org.apache.kafka.common.security.oauthbearer.OAuthBearerLoginCallbackHandler".to_string(),
    );
    java_cluster_id(&config).await
}

#[tokio::test]
async fn test_a_client_of_the_login_server_logs_in() {
    let mut ctx = TestContext::new(oauth_single_broker()).await;
    let client = create_oauth_client(TokenSettings::default()).await;
    let id = log_in(&ctx, &client).await.unwrap_or_else(|e| panic!("the login failed: {e}"));
    assert_eq!(id, ctx.cluster().cluster_id());
    ctx.cleanup().await;
}

#[tokio::test]
async fn test_the_login_server_refuses_a_wrong_secret() {
    let mut ctx = TestContext::new(oauth_single_broker()).await;
    let mut client = create_oauth_client(TokenSettings::default()).await;
    client.secret = "wrong".to_string();
    let refusal = log_in(&ctx, &client).await.expect_err("a login with a wrong secret");
    assert!(refusal.contains(LOGIN_SERVER_REFUSAL), "{refusal}");
    ctx.cleanup().await;
}

#[tokio::test]
async fn test_the_broker_refuses_a_token_for_another_audience() {
    let mut ctx = TestContext::new(oauth_single_broker()).await;
    let settings = TokenSettings { audience: "another".to_string(), ..Default::default() };
    let client = create_oauth_client(settings).await;
    let refusal = log_in(&ctx, &client)
        .await
        .expect_err("a login with a token for another audience");
    assert!(refusal.contains(BROKER_REFUSAL), "{refusal}");
    ctx.cleanup().await;
}
