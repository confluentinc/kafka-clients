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

//! Security types and utilities (org.apache.kafka.common.security).

pub mod auth;
pub(crate) mod authenticator;
pub mod scram;
// TLS, behind the `rustls` feature.
#[cfg(feature = "rustls")]
pub(crate) mod ssl;
pub mod token;

// The JAAS login configuration. Java's classes are not
// `@InterfaceAudience.Public`, so they are crate-private.
pub(crate) mod jaas_config;
pub(crate) mod jaas_context;
mod jaas_utils;
// Stand-ins for the JDK classes the login code calls.
pub(crate) mod jdk;
// SASL/PLAIN's login module.
pub(crate) mod plain;

pub(crate) use jaas_config::JaasConfig;
pub(crate) use jaas_context::JaasContext;
pub(crate) use jaas_utils::JaasUtils;
