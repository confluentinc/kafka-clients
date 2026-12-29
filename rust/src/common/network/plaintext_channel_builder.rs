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

//! Plaintext channel builder that creates unencrypted channels.
//!
//! Translated from `org.apache.kafka.common.network.PlaintextChannelBuilder`.
//!
//! In Java, `PlaintextChannelBuilder` creates a `PlaintextTransportLayer` from a
//! `SelectionKey` and wraps it with a `PlaintextAuthenticator` in a `KafkaChannel`.
//!
//! In Rust, the Selector passes the raw `TcpStream` to the builder, which creates
//! the `PlaintextTransportLayer` internally and wraps it with a
//! `PlaintextAuthenticator` in a `KafkaChannel`.

use super::AuthenticatorCreator;
use super::ChannelBuilder;
use super::ChannelMetadataRegistry;
use super::KafkaChannel;
use super::ListenerName;
use super::PlaintextAuthenticator;
use super::PlaintextTransportLayer;

use std::io;

use tokio::net::TcpStream;

/// Plaintext channel builder that creates unencrypted channels.
///
/// The `listener_name` is non-null when instantiated in the broker and `None` otherwise
/// (client mode).
#[doc(alias = "org.apache.kafka.common.network.PlaintextChannelBuilder")]
pub struct PlaintextChannelBuilder {
    /// The listener name, if any (server-side only).
    #[expect(dead_code)]
    listener_name: Option<ListenerName>,
}

impl PlaintextChannelBuilder {
    /// Creates a new `PlaintextChannelBuilder`.
    ///
    /// `listener_name` is `Some` when instantiated in the broker and `None` otherwise.
    #[doc(alias = "org.apache.kafka.common.network.PlaintextChannelBuilder#PlaintextChannelBuilder")]
    pub fn new(listener_name: Option<ListenerName>) -> Self {
        Self { listener_name }
    }
}

impl ChannelBuilder for PlaintextChannelBuilder {
    fn build_channel(
        &self,
        id: &str,
        stream: TcpStream,
        _peer_host: &str,
        max_receive_size: i32,
        metadata_registry: Box<dyn ChannelMetadataRegistry>,
    ) -> io::Result<KafkaChannel> {
        let transport_layer = Box::new(PlaintextTransportLayer::connected(stream));
        let authenticator_creator: AuthenticatorCreator = Box::new(|| Ok(Box::new(PlaintextAuthenticator::new())));
        KafkaChannel::new(id, transport_layer, authenticator_creator, max_receive_size, metadata_registry)
    }

    fn close(&mut self) {
        // no-op for plaintext
    }
}
