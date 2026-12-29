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

//! Stand-ins for the JDK classes Kafka's login code calls.
//!
//! Kafka's `JaasConfig`, `JaasContext`, the login classes and the SASL
//! authenticator call JAAS (`javax.security.auth`), its callbacks
//! (`javax.security.auth.callback`), SASL (`javax.security.sasl`) and
//! `java.io.StreamTokenizer`. Neither the
//! Rust standard library nor the crate's dependencies have them, so each
//! stand-in here covers only what Kafka's code calls. None is translated from
//! OpenJDK: each is written from the JDK's documented behaviour, checked as a
//! black box against a JDK, so they carry Confluent's Apache 2.0 header. The
//! Kafka classes around them keep Java's structure and names.

pub(crate) mod app_configuration_entry;
mod authorize_callback;
mod callback;
mod callback_handler;
mod login_context;
pub(crate) mod login_module;
mod name_callback;
mod password_callback;
mod plain_client;
mod realm_callback;
mod sasl;
mod sasl_client;
mod stream_tokenizer;
mod subject;

pub(crate) use app_configuration_entry::AppConfigurationEntry;
pub(crate) use authorize_callback::AuthorizeCallback;
pub(crate) use callback::Callback;
pub(crate) use callback_handler::{CallbackHandler, unsupported_callback};
pub(crate) use login_context::LoginContext;
pub(crate) use login_module::LoginModule;
pub(crate) use name_callback::NameCallback;
pub(crate) use password_callback::PasswordCallback;
pub(crate) use plain_client::PlainClient;
pub(crate) use realm_callback::RealmCallback;
pub(crate) use sasl::Sasl;
pub(crate) use sasl_client::SaslClient;
pub(crate) use stream_tokenizer::StreamTokenizer;
pub(crate) use subject::Subject;
