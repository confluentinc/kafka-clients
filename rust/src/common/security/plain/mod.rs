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

//! SASL/PLAIN (org.apache.kafka.common.security.plain).
//!
//! Java's `PlainLoginModule` is `@InterfaceAudience.Public`; it stays
//! crate-private until the public login surface is designed. The broker's
//! `PlainSaslServer` and its provider are not translated.

mod plain_login_module;

pub(crate) use plain_login_module::PlainLoginModule;
