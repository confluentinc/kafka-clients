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

//! Security authentication types (org.apache.kafka.common.security.auth).

mod authenticate_callback_handler;
mod kafka_principal;
mod login;
mod sasl_extensions;
mod sasl_extensions_callback;
mod security_protocol;

// Java's `Login`, `AuthenticateCallbackHandler`, `SaslExtensions` and
// `SaslExtensionsCallback` are `@InterfaceAudience.Public`; they stay
// crate-private until the public login and callback surface is designed.
pub(crate) use authenticate_callback_handler::AuthenticateCallbackHandler;
pub(crate) use login::Login;
pub(crate) use sasl_extensions::SaslExtensions;
pub(crate) use sasl_extensions_callback::SaslExtensionsCallback;

pub use kafka_principal::KafkaPrincipal;
pub use security_protocol::SecurityProtocol;
