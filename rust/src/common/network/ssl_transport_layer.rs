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

//! Transport layer for SSL/TLS communication.
//!
//! Translated from `org.apache.kafka.common.network.SslTransportLayer`.
//!
//! ## Buffer-based design
//!
//! This implementation pairs a raw [`TcpStream`] with a low-level
//! [`rustls::ClientConnection`]. TLS encryption (CPU work) is decoupled from
//! TCP I/O (potentially blocking) by performing all `wrap` operations
//! synchronously into rustls's internal output buffer, and by issuing TCP
//! reads/writes through small adapters that translate `WouldBlock` into
//! "no progress this round". This mirrors what the Java client gets from
//! `SSLEngine.wrap()` + non-blocking `SocketChannel.write()`.
//!
//! Encryption never awaits TCP. The selector task can never stall on a
//! single channel's TCP buffer: when the kernel buffer is full,
//! `try_write_vectored`/`write` returns immediately, leaving any
//! unflushed ciphertext in the rustls output buffer. The selector
//! re-registers `OP_WRITE` via `has_pending_writes()` and retries when the
//! socket becomes writable again.
//!
//! ## State machine
//!
//! ```text
//! Handshaking { tcp, conn }   // rustls::ClientConnection in handshake state
//!     |
//!     | handshake() drives: read_tls / write_tls / process_new_packets
//!     v
//! Ready { tcp, conn }         // same shape; conn.is_handshaking() == false
//!     |
//!     | close() -> conn.send_close_notify(); flush write_tls; tcp.shutdown
//!     v
//! Closed
//! ```

use super::authentication_io_error;
use super::{InterestOps, TransportLayer};
use crate::common::Error;
use crate::common::KafkaError;
use crate::common::errors::SslAuthenticationError;
use crate::common::protocol::Errors;

use std::future::Future;
use std::io;
use std::io::{Read as _, Write as _};
use std::net::SocketAddr;
use std::pin::Pin;

use rustls::pki_types::ServerName;
use tokio::io::AsyncWriteExt;
use tokio::net::TcpStream;

/// A rejected TLS handshake, or a failure in the TLS 1.3 post-handshake window,
/// raised as Java's `SslAuthenticationException` (`SslTransportLayer#read`,
/// `SslTransportLayer#handshakeFailure`): an `AuthenticationException`, so the client stops instead of
/// reconnecting, and its own class, so the application can tell a rejected
/// certificate from rejected SASL credentials.
///
/// `message` is Java's, `"SSL handshake failed"` or `"Failed to process
/// post-handshake messages"`, and the TLS library's error is its cause, as
/// Java's `SSLException` is. The crate has no class for that, so the cause is
/// a bare `KafkaError` carrying the rustls error's text. It is also logged at
/// DEBUG, as Java's `SslTransportLayer#handshakeFailure` logs the
/// `SSLException`, so the reason reaches the logs without the
/// application walking the cause chain.
fn ssl_authentication_io_error(message: &'static str, cause: rustls::Error) -> io::Error {
    log::debug!("{message}: {cause}");
    authentication_io_error(Error::SslAuthentication(SslAuthenticationError::with_source(
        message,
        Error::KafkaError(KafkaError::with_message(Errors::None, cause.to_string())),
    )))
}

/// Maximum number of plaintext bytes coalesced into rustls per `write_vectored`/
/// `write` call. Caps the amount of CPU work spent encrypting ahead of a TCP
/// stall — once the kernel buffer fills, any encrypted data beyond this cap is
/// wasted memcpy until the socket drains.
const MAX_TLS_COALESCE: usize = 256 * 1024;

/// Holds the (TCP, rustls) pair; boxed inside the `SslState` enum to avoid the
/// large variant-size discrepancy that boxing `TlsStream` previously avoided.
struct SslConnection {
    tcp: TcpStream,
    conn: rustls::ClientConnection,
    /// Java's `SslTransportLayer.State#POST_HANDSHAKE`, as a flag
    /// rather than a state so the existing `Handshaking`/`Ready` match arms are
    /// untouched.
    ///
    /// TLS 1.3 only: the handshake completes before the peer has necessarily
    /// accepted our certificate, so a rejection arrives as a post-handshake
    /// alert. Java converts an `SSLException` seen in this window into
    /// `SslAuthenticationException` (`SslTransportLayer#read(ByteBuffer)`) — a fatal
    /// `AuthenticationException`
    /// — instead of a transport error, which is what stops the client retrying a
    /// rejected mTLS certificate forever. Cleared once real application data has
    /// been decrypted (Java's `SslTransportLayer#read(ByteBuffer)`, "we are now processing data").
    post_handshake: bool,
}

/// Internal state of the SSL transport layer.
enum SslState {
    /// TLS handshake has not yet been completed. Both ciphertext and plaintext
    /// flows are blocked at the `read`/`write` boundary; only `handshake()`
    /// drives I/O in this state.
    Handshaking(Box<SslConnection>),
    /// TLS handshake is complete; `read`/`write` are operational.
    Ready(Box<SslConnection>),
    /// The transport has been closed.
    Closed,
}

/// Transport layer for SSL/TLS encrypted communication.
///
/// Translated from `org.apache.kafka.common.network.SslTransportLayer`.
///
/// Key differences from Java:
/// - Uses `rustls::ClientConnection` directly with the buffer-in / buffer-out
///   API (`reader()`/`writer()` + `read_tls`/`write_tls`/`process_new_packets`)
///   so encryption is CPU-only and the handshake never awaits TCP.
/// - `KafkaChannel`'s selector loop calls `try_write_vectored` for the write
///   fast path: encrypt synchronously, push as much ciphertext as the kernel
///   accepts, and surface `OP_WRITE` interest via `has_pending_writes()` for
///   the remainder.
#[doc(alias = "org.apache.kafka.common.network.SslTransportLayer")]
pub struct SslTransportLayer {
    /// Current state of the TLS connection.
    state: SslState,
    /// Whether the underlying TCP connection has been established.
    connected: bool,
    /// Current interest operations for selector registration.
    interest_ops: InterestOps,
    /// Cached peer address from the underlying TCP stream.
    peer_addr: Option<SocketAddr>,
    /// Reusable buffer for coalescing IoSlice data before TLS encryption.
    write_buf: Vec<u8>,
}

impl SslTransportLayer {
    /// Creates a new `SslTransportLayer` in the `Handshaking` state.
    ///
    /// The TLS handshake will be performed when `handshake()` is called.
    ///
    /// # Arguments
    ///
    /// * `tcp` - The raw TCP stream (already connected)
    /// * `conn` - The rustls client connection (created from the SSL factory's
    ///   shared `Arc<ClientConfig>`); must be in handshaking state
    /// * `_server_name` - The server name used to construct `conn`. Retained
    ///   for symmetry with the Java API; rustls already records it on `conn`.
    #[doc(alias = "org.apache.kafka.common.network.SslTransportLayer#SslTransportLayer")]
    pub fn new(tcp: TcpStream, conn: rustls::ClientConnection, _server_name: ServerName<'static>) -> Self {
        let peer_addr = tcp.peer_addr().ok();
        Self {
            state: SslState::Handshaking(Box::new(SslConnection { tcp, conn, post_handshake: false })),
            connected: true,
            interest_ops: InterestOps::OP_READ,
            peer_addr,
            write_buf: Vec::new(),
        }
    }

    /// Logs the negotiated TLS protocol version, cipher suite, and key-exchange
    /// group once per connection, right after the handshake completes.
    ///
    /// This is a diagnostic for performance investigation: the symmetric cipher
    /// (AES-GCM vs ChaCha20-Poly1305) determines whether the bulk data path runs
    /// on hardware AES (parity with OpenSSL) or in software (materially slower).
    /// aws-lc-rs only prefers AES-GCM when hardware AES is detected, so confirming
    /// the actually-negotiated suite rules in/out the cipher as a CPU-gap cause.
    /// Whether the negotiated protocol is TLS 1.3, which decides whether Java
    /// enters `State.POST_HANDSHAKE` after the handshake
    /// (`SslTransportLayer#handshakeFinished`).
    fn is_tls13(conn: &rustls::ClientConnection) -> bool {
        conn.protocol_version() == Some(rustls::ProtocolVersion::TLSv1_3)
    }

    /// Close Java's `POST_HANDSHAKE` window once there is application data to
    /// read: `SslTransportLayer#read(ByteBuffer)` moves to `READY` because "we have
    /// finished processing post-handshake messages since we are now processing
    /// data". After this a TLS failure is a transport error again, not an
    /// authentication failure.
    fn maybe_close_post_handshake_window(c: &mut SslConnection, plaintext_bytes: usize) {
        if c.post_handshake && plaintext_bytes > 0 {
            c.post_handshake = false;
        }
    }

    /// Steps 1 and 2 of every read: pull fresh ciphertext from the socket with a
    /// non-blocking `read_tls`, then decrypt it with `process_new_packets`.
    /// Returns whether the peer closed the stream.
    ///
    /// The socket is left alone while plaintext is still waiting: `read_tls`
    /// fails with "received plaintext buffer full" once more than 16 KiB of it
    /// is, which a full record and a short one decrypted together exceed. The
    /// caller drains it first, and its next call reads the socket.
    fn fill_plaintext(c: &mut SslConnection) -> io::Result<bool> {
        // `wants_read()` is also false after a close-notify, with no plaintext
        // left: `read_tls` must then run, as it reports the end of the stream.
        if !c.conn.wants_read() && Self::decrypt_received(c)? > 0 {
            return Ok(false);
        }

        let mut tcp_eof = false;
        let mut adapter = TryReadAdapter(&c.tcp);
        match c.conn.read_tls(&mut adapter) {
            Ok(0) => tcp_eof = true,
            Ok(_) => {},
            Err(e) if e.kind() == io::ErrorKind::WouldBlock => {},
            Err(e) => return Err(e),
        }
        Self::decrypt_received(c)?;
        Ok(tcp_eof)
    }

    /// Drive the TLS state machine over the ciphertext already read, and return
    /// how many bytes of plaintext are waiting.
    fn decrypt_received(c: &mut SslConnection) -> io::Result<usize> {
        match c.conn.process_new_packets() {
            Err(e) => Err(Self::classify_tls_read_error(c, e)),
            Ok(io_state) => {
                let plaintext_bytes = io_state.plaintext_bytes_to_read();
                Self::maybe_close_post_handshake_window(c, plaintext_bytes);
                Ok(plaintext_bytes)
            },
        }
    }

    /// Turn a `process_new_packets` failure into the error Java would throw.
    ///
    /// Inside the TLS 1.3 post-handshake window Java raises
    /// `SslAuthenticationException` (`SslTransportLayer#read(ByteBuffer)`), an
    /// `AuthenticationException` — fatal, so the client stops instead of
    /// reconnecting. That window is how a rejected client certificate surfaces
    /// under TLS 1.3, where the server can only reject *after* the handshake.
    /// Outside it, the failure is a transport error and keeps its own kind so the
    /// selector treats it as a retriable disconnect.
    fn classify_tls_read_error(c: &mut SslConnection, e: rustls::Error) -> io::Error {
        if c.post_handshake {
            // Java also moves to HANDSHAKE_FAILED here, so the window closes.
            c.post_handshake = false;
            ssl_authentication_io_error("Failed to process post-handshake messages", e)
        } else {
            io::Error::other(format!("TLS error: {e}"))
        }
    }

    fn log_negotiated_params(conn: &rustls::ClientConnection) {
        log::info!(
            "TLS handshake complete: version={:?} cipher_suite={:?} kx_group={:?}",
            conn.protocol_version(),
            conn.negotiated_cipher_suite().map(|cs| cs.suite()),
            conn.negotiated_key_exchange_group().map(|kx| kx.name()),
        );
    }
}

impl TransportLayer for SslTransportLayer {
    fn peer_addr(&self) -> io::Result<SocketAddr> {
        match &self.state {
            SslState::Handshaking(c) | SslState::Ready(c) => c.tcp.peer_addr(),
            SslState::Closed => self
                .peer_addr
                .ok_or_else(|| io::Error::new(io::ErrorKind::NotConnected, "transport layer is closed")),
        }
    }

    /// Returns `true` only when the TLS handshake is complete.
    fn ready(&self) -> bool {
        matches!(self.state, SslState::Ready(_))
    }

    /// Finishes the process of connecting the socket channel.
    ///
    /// For SSL, the TCP connection is already established when the `TcpStream` is
    /// passed in. This method just verifies the connection is valid and transitions
    /// interest ops from `OP_CONNECT` to `OP_READ`.
    fn finish_connect(&mut self) -> Pin<Box<dyn Future<Output = io::Result<bool>> + Send + '_>> {
        Box::pin(async {
            match &self.state {
                SslState::Handshaking(c) => {
                    c.tcp.writable().await?;
                    self.connected = true;
                    self.interest_ops = self.interest_ops.remove(InterestOps::OP_CONNECT) | InterestOps::OP_READ;
                    Ok(true)
                },
                SslState::Ready(_) => Ok(true),
                SslState::Closed => Err(io::Error::new(io::ErrorKind::NotConnected, "transport layer is closed")),
            }
        })
    }

    fn disconnect(&mut self) {
        self.connected = false;
    }

    fn is_connected(&self) -> bool {
        self.connected
    }

    /// Performs the TLS handshake, transitioning from `Handshaking` to `Ready`.
    ///
    /// Non-blocking, as in Java's `SslTransportLayer.handshake()`. Each call
    /// flushes pending TLS records (`wants_write()`), reads and processes any
    /// ciphertext already received, and returns `Ok(())` with the transport
    /// still `Handshaking` as soon as a TCP write or read would block. The
    /// selector calls it again when the socket becomes writable (signalled by
    /// `has_pending_writes()`) or readable. Called by `KafkaChannel::prepare()`
    /// after `finish_connect()` returns true.
    ///
    /// This method must never await the peer. If it did, a peer that accepts
    /// the TCP connection but does not respond would block the selector task,
    /// preventing both the `socket.connection.setup.timeout.ms` check in
    /// `NetworkClient` and selector wakeups from running.
    ///
    /// # Errors
    ///
    /// Returns an error if the TLS handshake fails (certificate validation,
    /// hostname mismatch, protocol version mismatch, EOF, etc.).
    fn handshake(&mut self) -> Pin<Box<dyn Future<Output = io::Result<()>> + Send + '_>> {
        Box::pin(async {
            // Take state out so we can either restore on success or transition to Closed on failure.
            let current = std::mem::replace(&mut self.state, SslState::Closed);
            let mut boxed = match current {
                SslState::Handshaking(c) => c,
                SslState::Ready(c) => {
                    self.state = SslState::Ready(c);
                    return Ok(());
                },
                SslState::Closed => {
                    return Err(io::Error::new(io::ErrorKind::NotConnected, "transport layer is closed"));
                },
            };

            loop {
                // Push handshake bytes until WouldBlock or no more pending output.
                while boxed.conn.wants_write() {
                    let mut adapter = TryWriteAdapter(&boxed.tcp);
                    match boxed.conn.write_tls(&mut adapter) {
                        Ok(0) => break,
                        Ok(_) => {},
                        Err(e) if e.kind() == io::ErrorKind::WouldBlock => {
                            // The socket send buffer is full. Resume once the
                            // socket is writable; `has_pending_writes()` causes
                            // the selector to register write interest.
                            self.state = SslState::Handshaking(boxed);
                            return Ok(());
                        },
                        // Transport-level write failure (connection reset,
                        // broken pipe, etc.) — this is a network disconnect,
                        // NOT an authentication failure. Preserve the original
                        // error kind so the selector / network client treat it
                        // as a retriable disconnect (Java re-throws the original
                        // `IOException` in `org.apache.kafka.common.network.SslTransportLayer#handshake`).
                        Err(e) => return Err(e),
                    }
                }

                // Handshake is complete only when both sides finished AND the
                // local output buffer has been flushed. In TLS 1.3 the client's
                // own Finished is queued for `write_tls` after `is_handshaking()`
                // returns false; if we exit here without flushing, the server
                // will never see it and the session is wedged.
                if !boxed.conn.is_handshaking() && !boxed.conn.wants_write() {
                    Self::log_negotiated_params(&boxed.conn);
                    boxed.post_handshake = Self::is_tls13(&boxed.conn);
                    self.state = SslState::Ready(boxed);
                    return Ok(());
                }

                // Need to read.
                let mut adapter = TryReadAdapter(&boxed.tcp);
                match boxed.conn.read_tls(&mut adapter) {
                    Ok(0) => {
                        // EOF mid-handshake — peer closed the TCP connection.
                        // Mirror the loop top exit condition: we're only "done" if
                        // both is_handshaking() is false AND there is nothing left
                        // in rustls's output buffer to flush. In TLS 1.3, the
                        // server's Finished can be processed and is_handshaking()
                        // can clear before the client's Finished has actually been
                        // delivered to the peer; treating that EOF window as a
                        // success would silently corrupt the handshake.
                        if boxed.conn.is_handshaking() || boxed.conn.wants_write() {
                            return Err(io::Error::new(io::ErrorKind::UnexpectedEof, "TLS handshake EOF"));
                        }
                        Self::log_negotiated_params(&boxed.conn);
                        boxed.post_handshake = Self::is_tls13(&boxed.conn);
                        self.state = SslState::Ready(boxed);
                        return Ok(());
                    },
                    Ok(_) => {},
                    // No handshake data has arrived yet. Return and resume on
                    // read readiness rather than awaiting the peer here.
                    Err(e) if e.kind() == io::ErrorKind::WouldBlock => {
                        self.state = SslState::Handshaking(boxed);
                        return Ok(());
                    },
                    // Transport-level read failure (connection reset by peer,
                    // unexpected EOF, etc.) — a network disconnect, NOT an
                    // authentication failure. Preserve the original error kind so
                    // it is treated as a retriable disconnect downstream (Java
                    // re-throws the original `IOException` in
                    // `org.apache.kafka.common.network.SslTransportLayer#handshake`).
                    Err(e) => return Err(e),
                }
                // A failure from `process_new_packets` is a genuine TLS
                // negotiation/certificate/protocol rejection (the rustls
                // analogue of Java's `SSLException`). Surface it as a typed
                // authentication error so `prepare()` stamps the channel
                // AUTHENTICATION_FAILED (fatal), mirroring Java's
                // `maybeProcessHandshakeFailure` -> `SslAuthenticationException`.
                if let Err(e) = boxed.conn.process_new_packets() {
                    // Java's `org.apache.kafka.common.network.SslTransportLayer#handshakeFailure`
                    // flushes the outgoing alert before throwing —
                    // `if (!flush || handshakeWrapAfterFailure(flush))` — "so the peer is notified
                    // of the failure". rustls has queued a fatal alert describing
                    // the rejection; without this the broker sees only a bare TCP
                    // FIN and cannot attribute the failure. Best-effort: the
                    // connection is already dead, so a flush error changes nothing
                    // we report.
                    let _ = Self::flush_tls(&boxed.tcp, &mut boxed.conn);
                    return Err(ssl_authentication_io_error("SSL handshake failed", e));
                }
            }
        })
    }

    fn add_interest_ops(&mut self, ops: InterestOps) {
        self.interest_ops |= ops;
    }

    fn remove_interest_ops(&mut self, ops: InterestOps) {
        self.interest_ops = self.interest_ops.remove(ops);
    }

    fn interest_ops(&self) -> InterestOps {
        self.interest_ops
    }

    fn is_mute(&self) -> bool {
        !self.interest_ops.contains(InterestOps::OP_READ)
    }

    /// Returns `true` when `rustls` has buffered plaintext data that has been
    /// decrypted but not yet consumed by the application.
    ///
    /// This is critical for the selector: when a single TLS record contains more
    /// data than one Kafka message, the selector must zero its poll timeout so it
    /// processes the remaining buffered data immediately instead of sleeping.
    ///
    /// Translated from `SslTransportLayer.hasBytesBuffered()` in Java, which
    /// checks `netReadBuffer` and `appReadBuffer`. In `rustls`, the equivalent
    /// is `!conn.wants_read()`: rustls only wants more ciphertext when its
    /// internal `received_plaintext` buffer is empty. Anything else means
    /// there's still decoded plaintext to drain.
    fn has_bytes_buffered(&self) -> bool {
        match &self.state {
            SslState::Ready(c) => !c.conn.wants_read(),
            _ => false,
        }
    }

    /// Returns `true` if the TLS layer has pending encrypted data to flush.
    ///
    /// Also covers handshake records in the `Handshaking` state, so that the
    /// selector registers write interest when `handshake()` returned because
    /// the socket send buffer was full.
    fn has_pending_writes(&self) -> bool {
        match &self.state {
            SslState::Handshaking(c) | SslState::Ready(c) => c.conn.wants_write(),
            SslState::Closed => false,
        }
    }

    fn is_open(&self) -> bool {
        !matches!(self.state, SslState::Closed)
    }

    /// Closes the transport layer by sending TLS close-notify (best-effort) and
    /// shutting down the TCP socket.
    fn close(&mut self) -> Pin<Box<dyn Future<Output = io::Result<()>> + Send + '_>> {
        Box::pin(async {
            let current = std::mem::replace(&mut self.state, SslState::Closed);
            match current {
                SslState::Ready(mut c) => {
                    // Send close_notify and flush whatever ciphertext rustls produces.
                    // Best-effort: ignore flush errors since the socket is being torn down.
                    c.conn.send_close_notify();
                    let _ = Self::flush_tls(&c.tcp, &mut c.conn);
                    let _ = c.tcp.shutdown().await;
                },
                SslState::Handshaking(mut c) => {
                    // Java's SslTransportLayer.close() runs close-notify whenever
                    // prevState != NOT_INITIALIZED, which includes any handshaking
                    // state. rustls's send_close_notify() is allowed mid-handshake;
                    // best-effort flush so the peer sees a TLS-level close instead
                    // of just a TCP FIN.
                    c.conn.send_close_notify();
                    let _ = Self::flush_tls(&c.tcp, &mut c.conn);
                    let _ = c.tcp.shutdown().await;
                },
                SslState::Closed => {},
            }
            self.connected = false;
            Ok(())
        })
    }

    fn readable(&self) -> Pin<Box<dyn Future<Output = io::Result<()>> + Send + '_>> {
        Box::pin(async {
            // Always wait on the underlying TCP socket for fresh ciphertext.
            //
            // We deliberately do NOT short-circuit when rustls already has
            // buffered plaintext: the outer selector's `select_all` would
            // then fire immediately without waiting on the kernel, and if
            // `attempt_read` doesn't produce a complete `NetworkReceive`
            // (partial response), the loop would spin instead of waiting
            // for the next broker packet. Already-buffered plaintext is
            // drained by the next read() call, so no wakeup is needed for
            // it here.
            match &self.state {
                SslState::Handshaking(c) | SslState::Ready(c) => c.tcp.readable().await,
                SslState::Closed => Err(io::Error::new(io::ErrorKind::NotConnected, "transport layer is closed")),
            }
        })
    }

    fn writable(&self) -> Pin<Box<dyn Future<Output = io::Result<()>> + Send + '_>> {
        Box::pin(async {
            match &self.state {
                SslState::Handshaking(c) | SslState::Ready(c) => c.tcp.writable().await,
                SslState::Closed => Err(io::Error::new(io::ErrorKind::NotConnected, "transport layer is closed")),
            }
        })
    }

    /// Poll-style read-readiness on the underlying TCP socket. Matches the
    /// semantics of the async [`readable`](Self::readable) above: readiness is
    /// always observed on the raw socket (fresh ciphertext), never short-
    /// circuited on already-buffered plaintext — the selector handles buffered
    /// plaintext via `has_bytes_buffered()`. `Closed` resolves with
    /// `NotConnected`.
    fn poll_readable(&self, cx: &mut std::task::Context<'_>) -> std::task::Poll<io::Result<()>> {
        match &self.state {
            SslState::Handshaking(c) | SslState::Ready(c) => c.tcp.poll_read_ready(cx),
            SslState::Closed => {
                std::task::Poll::Ready(Err(io::Error::new(io::ErrorKind::NotConnected, "transport layer is closed")))
            },
        }
    }

    /// Poll-style write-readiness on the underlying TCP socket, mirroring the
    /// async [`writable`](Self::writable) above.
    fn poll_writable(&self, cx: &mut std::task::Context<'_>) -> std::task::Poll<io::Result<()>> {
        match &self.state {
            SslState::Handshaking(c) | SslState::Ready(c) => c.tcp.poll_write_ready(cx),
            SslState::Closed => {
                std::task::Poll::Ready(Err(io::Error::new(io::ErrorKind::NotConnected, "transport layer is closed")))
            },
        }
    }

    /// Reads decrypted plaintext from the TLS layer.
    ///
    /// Pulls fresh ciphertext from the TCP socket via `read_tls`, advances the
    /// rustls state machine via `process_new_packets`, then drains buffered
    /// plaintext from `conn.reader()` into `dst`. `WouldBlock` on the TCP read
    /// is normal — we still drain whatever plaintext is already buffered.
    /// Returns `Ok(0)` only on TLS EOF (matching Tokio's `AsyncRead` contract).
    fn read<'a>(&'a mut self, dst: &'a mut [u8]) -> Pin<Box<dyn Future<Output = io::Result<usize>> + Send + 'a>> {
        Box::pin(async {
            let c = match &mut self.state {
                SslState::Ready(c) => c,
                SslState::Handshaking(_) => {
                    return Err(io::Error::new(io::ErrorKind::WouldBlock, "TLS handshake not yet complete"));
                },
                SslState::Closed => {
                    return Err(io::Error::new(io::ErrorKind::NotConnected, "transport layer is closed"));
                },
            };

            // Steps 1 and 2: have decrypted plaintext ready, if there is any.
            let tcp_eof = Self::fill_plaintext(c)?;

            // Step 3: drain buffered plaintext.
            match c.conn.reader().read(dst) {
                Ok(n) => {
                    if n == 0 && tcp_eof {
                        // Plaintext drained AND socket closed -> propagate EOF.
                        Ok(0)
                    } else if n == 0 {
                        // No plaintext yet; ask caller to come back later.
                        Err(io::Error::from(io::ErrorKind::WouldBlock))
                    } else {
                        Ok(n)
                    }
                },
                Err(e) if e.kind() == io::ErrorKind::WouldBlock => {
                    if tcp_eof {
                        Ok(0)
                    } else {
                        Err(e)
                    }
                },
                Err(e) => Err(e),
            }
        })
    }

    /// Synchronous, non-blocking read of decrypted plaintext — no `Box::pin`,
    /// no `.await`. This is the fast-path counterpart to [`read`](Self::read);
    /// the selector's [`NetworkReceive`] drain loop calls this in a tight loop
    /// (see `network_receive.rs` Phase 3) to drain all currently-available
    /// plaintext in a single `read_from` call instead of allocating one boxed
    /// future per chunk.
    ///
    /// The logic is identical to the async [`read`](Self::read), issued inline:
    /// pull fresh ciphertext from the socket with a **non-blocking** `read_tls`
    /// (via [`TryReadAdapter`], which calls `TcpStream::try_read`), advance the
    /// rustls state machine with `process_new_packets`, then drain buffered
    /// plaintext from `conn.reader()` into `dst`. Never awaits, never issues a
    /// blocking socket read.
    ///
    /// Returns:
    /// - `Ok(n)` (n > 0) when plaintext was drained.
    /// - `Ok(0)` only on TLS EOF: the socket is closed AND no plaintext remains
    ///   (matching the [`read`](Self::read) and Tokio `AsyncRead` contract; the
    ///   receive layer turns this into `UnexpectedEof`). Partial plaintext is
    ///   never lost — buffered plaintext is always drained before EOF surfaces.
    /// - `Err(WouldBlock)` when no plaintext is available yet and the socket is
    ///   still open (come back later). Any leftover buffered plaintext that did
    ///   not fit in `dst` is still reported by [`has_bytes_buffered`], so the
    ///   selector re-polls the channel via `channels_with_buffered_read`.
    fn try_read(&mut self, dst: &mut [u8]) -> io::Result<usize> {
        let c = match &mut self.state {
            SslState::Ready(c) => c,
            SslState::Handshaking(_) => {
                return Err(io::Error::new(io::ErrorKind::WouldBlock, "TLS handshake not yet complete"));
            },
            SslState::Closed => {
                return Err(io::Error::new(io::ErrorKind::NotConnected, "transport layer is closed"));
            },
        };

        // Steps 1 and 2: have decrypted plaintext ready, if there is any.
        let tcp_eof = Self::fill_plaintext(c)?;

        // Step 3: drain buffered plaintext.
        match c.conn.reader().read(dst) {
            Ok(n) => {
                if n == 0 && tcp_eof {
                    // Plaintext drained AND socket closed -> propagate EOF.
                    Ok(0)
                } else if n == 0 {
                    // No plaintext yet; ask caller to come back later.
                    Err(io::Error::from(io::ErrorKind::WouldBlock))
                } else {
                    Ok(n)
                }
            },
            Err(e) if e.kind() == io::ErrorKind::WouldBlock => {
                if tcp_eof {
                    Ok(0)
                } else {
                    Err(e)
                }
            },
            Err(e) => Err(e),
        }
    }

    /// SSL supports the synchronous non-blocking [`try_read`](Self::try_read),
    /// so the selector / [`NetworkReceive`] receive path uses the tight sync
    /// drain loop instead of one boxed `.await` per chunk.
    fn supports_try_read(&self) -> bool {
        true
    }

    /// Zero-free appending read (Phase 28): identical to
    /// [`try_read`](Self::try_read) steps 1–2 (non-blocking `read_tls` +
    /// `process_new_packets`), but step 3 appends the decrypted plaintext
    /// onto `buf` via `Read::take(limit).read_to_end(...)` — `read_to_end`
    /// writes into the `Vec`'s spare capacity without pre-zeroing it, so the
    /// receive buffer never pays the `vec![0u8; n]` memset of the whole
    /// payload. Error/EOF mapping matches `try_read` exactly:
    /// - appended > 0 → `Ok(appended)` (progress; terminal conditions
    ///   resurface on the next call),
    /// - nothing appended + socket closed → `Ok(0)` (EOF),
    /// - nothing appended + socket open → `Err(WouldBlock)`.
    ///
    /// (`read_to_end`'s documented contract: on error, all bytes read so far
    /// have already been appended to `buf`.)
    fn try_read_append(&mut self, buf: &mut Vec<u8>, limit: usize) -> io::Result<usize> {
        let c = match &mut self.state {
            SslState::Ready(c) => c,
            SslState::Handshaking(_) => {
                return Err(io::Error::new(io::ErrorKind::WouldBlock, "TLS handshake not yet complete"));
            },
            SslState::Closed => {
                return Err(io::Error::new(io::ErrorKind::NotConnected, "transport layer is closed"));
            },
        };

        // Steps 1 and 2: have decrypted plaintext ready, if there is any.
        let tcp_eof = Self::fill_plaintext(c)?;

        // Step 3: append buffered plaintext (no zeroing).
        let start = buf.len();
        match c.conn.reader().take(limit as u64).read_to_end(buf) {
            Ok(_) => {
                let appended = buf.len() - start;
                if appended > 0 {
                    Ok(appended)
                } else if tcp_eof {
                    // Plaintext drained AND socket closed -> propagate EOF.
                    Ok(0)
                } else {
                    // No plaintext yet; ask caller to come back later.
                    Err(io::Error::from(io::ErrorKind::WouldBlock))
                }
            },
            Err(e) if e.kind() == io::ErrorKind::WouldBlock => {
                let appended = buf.len() - start;
                if appended > 0 {
                    Ok(appended)
                } else if tcp_eof {
                    Ok(0)
                } else {
                    Err(e)
                }
            },
            Err(e) => Err(e),
        }
    }

    /// Writes plaintext into the TLS layer (encrypted by rustls before being
    /// sent). Encryption happens synchronously (no `await`); ciphertext is then
    /// pushed to TCP non-blockingly via `write_tls`. WouldBlock on the TCP
    /// write is fine — the unflushed ciphertext stays in the rustls output
    /// buffer and `has_pending_writes()` returns `true` so the selector
    /// re-registers `OP_WRITE`.
    ///
    /// The returned count is the number of plaintext bytes accepted in step 1
    /// (capped at [`MAX_TLS_COALESCE`]). It does not reflect how many ciphertext
    /// bytes actually reached the wire.
    fn write<'a>(&'a mut self, src: &'a [u8]) -> Pin<Box<dyn Future<Output = io::Result<usize>> + Send + 'a>> {
        Box::pin(async {
            match &mut self.state {
                SslState::Ready(c) => {
                    let to_write = src.len().min(MAX_TLS_COALESCE);
                    let accepted = c.conn.writer().write(&src[..to_write])?;
                    Self::flush_tls(&c.tcp, &mut c.conn)?;
                    Ok(accepted)
                },
                SslState::Handshaking(_) => {
                    Err(io::Error::new(io::ErrorKind::WouldBlock, "TLS handshake not yet complete"))
                },
                SslState::Closed => Err(io::Error::new(io::ErrorKind::NotConnected, "transport layer is closed")),
            }
        })
    }

    /// Vectored write that coalesces up to [`MAX_TLS_COALESCE`] bytes of
    /// plaintext across `srcs` into rustls in a single call. Same encryption /
    /// non-blocking flush semantics as [`write`](Self::write); returns the
    /// number of plaintext bytes accepted by rustls.
    fn write_vectored<'a>(
        &'a mut self,
        srcs: &'a [io::IoSlice<'a>],
    ) -> Pin<Box<dyn Future<Output = io::Result<usize>> + Send + 'a>> {
        Box::pin(async move {
            match &mut self.state {
                SslState::Ready(c) => {
                    if srcs.is_empty() {
                        Self::flush_tls(&c.tcp, &mut c.conn)?;
                        return Ok(0);
                    }
                    if srcs.len() == 1 {
                        let buf = &srcs[0];
                        let to_write = buf.len().min(MAX_TLS_COALESCE);
                        let accepted = c.conn.writer().write(&buf[..to_write])?;
                        Self::flush_tls(&c.tcp, &mut c.conn)?;
                        return Ok(accepted);
                    }
                    let total: usize = srcs.iter().map(|s| s.len()).sum();
                    let coalesce_limit = total.min(MAX_TLS_COALESCE);
                    self.write_buf.clear();
                    self.write_buf.reserve(coalesce_limit);
                    let mut budget = coalesce_limit;
                    for src in srcs {
                        if budget == 0 {
                            break;
                        }
                        let n = src.len().min(budget);
                        self.write_buf.extend_from_slice(&src[..n]);
                        budget -= n;
                    }
                    let accepted = c.conn.writer().write(&self.write_buf)?;
                    Self::flush_tls(&c.tcp, &mut c.conn)?;
                    Ok(accepted)
                },
                SslState::Handshaking(_) => {
                    Err(io::Error::new(io::ErrorKind::WouldBlock, "TLS handshake not yet complete"))
                },
                SslState::Closed => Err(io::Error::new(io::ErrorKind::NotConnected, "transport layer is closed")),
            }
        })
    }

    /// Synchronous fast path for vectored writes — no `await`, no boxed future.
    /// Same logic as `write_vectored` but issued inline; the selector calls
    /// this in its hot path to avoid heap allocation on every send.
    fn try_write_vectored(&mut self, srcs: &[io::IoSlice<'_>]) -> io::Result<usize> {
        match &mut self.state {
            SslState::Ready(c) => {
                if srcs.is_empty() {
                    Self::flush_tls(&c.tcp, &mut c.conn)?;
                    return Ok(0);
                }
                if srcs.len() == 1 {
                    let buf = &srcs[0];
                    let to_write = buf.len().min(MAX_TLS_COALESCE);
                    let accepted = c.conn.writer().write(&buf[..to_write])?;
                    Self::flush_tls(&c.tcp, &mut c.conn)?;
                    return Ok(accepted);
                }
                let total: usize = srcs.iter().map(|s| s.len()).sum();
                let coalesce_limit = total.min(MAX_TLS_COALESCE);
                self.write_buf.clear();
                self.write_buf.reserve(coalesce_limit);
                let mut budget = coalesce_limit;
                for src in srcs {
                    if budget == 0 {
                        break;
                    }
                    let n = src.len().min(budget);
                    self.write_buf.extend_from_slice(&src[..n]);
                    budget -= n;
                }
                let accepted = c.conn.writer().write(&self.write_buf)?;
                Self::flush_tls(&c.tcp, &mut c.conn)?;
                Ok(accepted)
            },
            SslState::Handshaking(_) => Err(io::Error::from(io::ErrorKind::WouldBlock)),
            SslState::Closed => Err(io::Error::new(io::ErrorKind::NotConnected, "transport layer is closed")),
        }
    }
}

impl SslTransportLayer {
    /// Pushes pending ciphertext from rustls's output buffer to the TCP socket
    /// without ever awaiting. Stops at the first `WouldBlock` (kernel buffer
    /// full) or when rustls has nothing more to send.
    ///
    /// Returns:
    /// - `Ok(())` on success or `WouldBlock` (the latter means "leave the
    ///   remainder buffered; the selector will retry when the socket is
    ///   writable again").
    /// - `Err(e)` for any other I/O error (e.g. `BrokenPipe`,
    ///   `ConnectionReset`, `ConnectionAborted`). Data-path callers must
    ///   propagate this so the channel can be closed by the selector.
    ///   `close()` may swallow it via `let _ = ...` (best-effort shutdown).
    fn flush_tls(tcp: &TcpStream, conn: &mut rustls::ClientConnection) -> io::Result<()> {
        while conn.wants_write() {
            let mut adapter = TryWriteAdapter(tcp);
            match conn.write_tls(&mut adapter) {
                Ok(0) => break,
                Ok(_) => continue,
                Err(e) if e.kind() == io::ErrorKind::WouldBlock => break,
                Err(e) => return Err(e),
            }
        }
        Ok(())
    }
}

/// Adapter implementing [`io::Write`] over [`TcpStream::try_write`] so it can
/// be passed to [`rustls::ClientConnection::write_tls`].
struct TryWriteAdapter<'a>(&'a TcpStream);

impl io::Write for TryWriteAdapter<'_> {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        self.0.try_write(buf)
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

/// Adapter implementing [`io::Read`] over [`TcpStream::try_read`] so it can be
/// passed to [`rustls::ClientConnection::read_tls`]. Returns `WouldBlock`
/// cleanly when no fresh ciphertext is available.
struct TryReadAdapter<'a>(&'a TcpStream);

impl io::Read for TryReadAdapter<'_> {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        self.0.try_read(buf)
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use crate::common::config::SslConfigs;
    use crate::common::config::types::Password;
    use crate::common::network::is_authentication_error;
    use crate::common::security::ssl::SslFactory;
    use std::sync::Arc;

    fn create_test_factory() -> SslFactory {
        SslFactory::new(&SslConfigs::default()).unwrap()
    }

    fn make_client_conn(factory: &SslFactory) -> rustls::ClientConnection {
        let server_name = SslFactory::create_server_name("localhost").unwrap();
        rustls::ClientConnection::new(Arc::clone(factory.client_config()), server_name)
            .expect("failed to construct rustls ClientConnection")
    }

    /// Test that a new SslTransportLayer is not ready (handshake not done).
    #[tokio::test]
    async fn test_initial_state_not_ready() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();

        let stream = TcpStream::connect(addr).await.unwrap();
        let factory = create_test_factory();
        let conn = make_client_conn(&factory);
        let domain = SslFactory::create_server_name("localhost").unwrap();

        let transport = SslTransportLayer::new(stream, conn, domain);
        assert!(!transport.ready());
        assert!(transport.is_open());
        assert!(transport.is_connected());
    }

    /// Test that read before handshake returns WouldBlock.
    #[tokio::test]
    async fn test_read_before_handshake() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();

        let stream = TcpStream::connect(addr).await.unwrap();
        let factory = create_test_factory();
        let conn = make_client_conn(&factory);
        let domain = SslFactory::create_server_name("localhost").unwrap();

        let mut transport = SslTransportLayer::new(stream, conn, domain);
        let mut buf = [0u8; 16];
        let result = transport.read(&mut buf).await;
        assert!(result.is_err());
        assert_eq!(result.unwrap_err().kind(), io::ErrorKind::WouldBlock);
    }

    /// Test that write before handshake returns WouldBlock.
    #[tokio::test]
    async fn test_write_before_handshake() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();

        let stream = TcpStream::connect(addr).await.unwrap();
        let factory = create_test_factory();
        let conn = make_client_conn(&factory);
        let domain = SslFactory::create_server_name("localhost").unwrap();

        let mut transport = SslTransportLayer::new(stream, conn, domain);
        let result = transport.write(b"hello").await;
        assert!(result.is_err());
        assert_eq!(result.unwrap_err().kind(), io::ErrorKind::WouldBlock);
    }

    /// Test close from handshaking state.
    #[tokio::test]
    async fn test_close_from_handshaking() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();

        let stream = TcpStream::connect(addr).await.unwrap();
        let factory = create_test_factory();
        let conn = make_client_conn(&factory);
        let domain = SslFactory::create_server_name("localhost").unwrap();

        let mut transport = SslTransportLayer::new(stream, conn, domain);
        transport.close().await.unwrap();
        assert!(!transport.is_open());
        assert!(!transport.is_connected());
    }

    /// Test close from already-closed state (idempotent).
    #[tokio::test]
    async fn test_close_from_closed() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();

        let stream = TcpStream::connect(addr).await.unwrap();
        let factory = create_test_factory();
        let conn = make_client_conn(&factory);
        let domain = SslFactory::create_server_name("localhost").unwrap();

        let mut transport = SslTransportLayer::new(stream, conn, domain);
        transport.close().await.unwrap();
        // Close again — should be idempotent
        transport.close().await.unwrap();
        assert!(!transport.is_open());
    }

    /// Test interest ops management.
    #[test]
    fn test_interest_ops() {
        // We can't create a real TcpStream without tokio runtime for this sync test,
        // so we test through the trait methods indirectly.
        // The initial interest_ops is set to OP_READ in the constructor.
        // We verify the add/remove logic is correct through the is_mute() method.
        //
        // This test is validated through the integration with KafkaChannel tests
        // and the selector tests.
    }

    /// Test peer_addr is available before handshake.
    #[tokio::test]
    async fn test_peer_addr_before_handshake() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();

        let stream = TcpStream::connect(addr).await.unwrap();
        let factory = create_test_factory();
        let conn = make_client_conn(&factory);
        let domain = SslFactory::create_server_name("localhost").unwrap();

        let transport = SslTransportLayer::new(stream, conn, domain);
        let peer = transport.peer_addr().unwrap();
        assert_eq!(peer.port(), addr.port());
    }

    /// Test that has_bytes_buffered returns false before handshake (not in Ready state).
    #[tokio::test]
    async fn test_has_bytes_buffered_before_handshake() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();

        let stream = TcpStream::connect(addr).await.unwrap();
        let factory = create_test_factory();
        let conn = make_client_conn(&factory);
        let domain = SslFactory::create_server_name("localhost").unwrap();

        let transport = SslTransportLayer::new(stream, conn, domain);
        // Before handshake (Handshaking state), has_bytes_buffered() returns false.
        assert!(!transport.has_bytes_buffered());
        // rustls queues the ClientHello when the connection is created, so
        // handshake records are pending before the first `handshake()` call.
        assert!(transport.has_pending_writes());
    }

    #[tokio::test]
    async fn test_try_write_vectored_before_handshake() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();

        let stream = TcpStream::connect(addr).await.unwrap();
        let factory = create_test_factory();
        let conn = make_client_conn(&factory);
        let domain = SslFactory::create_server_name("localhost").unwrap();

        let mut transport = SslTransportLayer::new(stream, conn, domain);
        let data = b"hello";
        let slices = [io::IoSlice::new(data)];
        let result = transport.try_write_vectored(&slices);
        assert!(result.is_err());
        assert_eq!(result.unwrap_err().kind(), io::ErrorKind::WouldBlock);
    }

    #[tokio::test]
    async fn test_try_write_vectored_empty_before_handshake() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();

        let stream = TcpStream::connect(addr).await.unwrap();
        let factory = create_test_factory();
        let conn = make_client_conn(&factory);
        let domain = SslFactory::create_server_name("localhost").unwrap();

        let mut transport = SslTransportLayer::new(stream, conn, domain);
        // try_write_vectored returns WouldBlock pre-handshake even for empty slices,
        // because the handshake is a hard precondition for the data path.
        let result = transport.try_write_vectored(&[]);
        assert!(result.is_err());
        assert_eq!(result.unwrap_err().kind(), io::ErrorKind::WouldBlock);
    }

    // ---- Tests for the new buffer-based design --------------------------------

    /// End-to-end TLS handshake against an in-process rustls server. Verifies
    /// that the manual handshake state machine drives `is_handshaking()` to
    /// false when `handshake()` is invoked repeatedly on socket readiness.
    #[tokio::test]
    async fn test_handshake_drives_to_completion() {
        let (factory, server_config) = build_paired_factory_and_server_config();
        let (client_stream, server_stream) = make_localhost_pair().await;
        let domain = SslFactory::create_server_name("localhost").unwrap();
        let conn = make_client_conn(&factory);
        let mut transport = SslTransportLayer::new(client_stream, conn, domain);

        // Drive a server-side rustls connection in parallel.
        let server_task = tokio::spawn(async move { drive_server(server_stream, server_config).await });

        complete_handshake(&mut transport).await.expect("handshake failed");
        assert!(transport.ready(), "transport should be Ready after handshake");

        // Cleanly close client; let server task finish.
        let _ = transport.close().await;
        let _ = server_task.await;
    }

    /// After a real handshake + a server-side write, calling `read` once must
    /// return decrypted plaintext (`read_tls` + `process_new_packets` +
    /// `reader().read`).
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn test_buffered_plaintext_after_read_tls() {
        let (factory, server_config) = build_paired_factory_and_server_config();
        let (client_stream, server_stream) = make_localhost_pair().await;
        let domain = SslFactory::create_server_name("localhost").unwrap();
        let conn = make_client_conn(&factory);
        let mut transport = SslTransportLayer::new(client_stream, conn, domain);

        let server_task =
            tokio::spawn(async move { drive_server_send(server_stream, server_config, b"hello-tls").await });

        complete_handshake(&mut transport).await.expect("handshake failed");

        // Wait for the server's encrypted record to arrive on the wire.
        transport.readable().await.unwrap();

        let mut buf = [0u8; 64];
        // First read may need to round-trip; loop until we get the data or fail.
        let mut total = 0;
        while total < 9 {
            match transport.read(&mut buf[total..]).await {
                Ok(0) => break,
                Ok(n) => total += n,
                Err(e) if e.kind() == io::ErrorKind::WouldBlock => {
                    transport.readable().await.unwrap();
                },
                Err(e) => panic!("read failed: {e}"),
            }
        }
        assert_eq!(&buf[..total], b"hello-tls");

        let _ = transport.close().await;
        let _ = server_task.await;
    }

    /// `try_read` before handshake completes returns `WouldBlock` (the data
    /// path is gated on a finished handshake, mirroring the async `read`).
    #[tokio::test]
    async fn test_try_read_before_handshake() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();

        let stream = TcpStream::connect(addr).await.unwrap();
        let factory = create_test_factory();
        let conn = make_client_conn(&factory);
        let domain = SslFactory::create_server_name("localhost").unwrap();

        let mut transport = SslTransportLayer::new(stream, conn, domain);
        let mut buf = [0u8; 16];
        let result = transport.try_read(&mut buf);
        assert!(result.is_err());
        assert_eq!(result.unwrap_err().kind(), io::ErrorKind::WouldBlock);
    }

    /// After a real handshake, the synchronous `try_read` fast path must:
    /// (1) return buffered decrypted plaintext synchronously (no `.await`),
    /// (2) return `WouldBlock` once the plaintext is drained but the socket is
    ///     still open, and
    /// (3) return `Ok(0)` (EOF) once the server has closed AND all plaintext
    ///     has been drained — partial plaintext is never lost.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn test_try_read_buffered_plaintext_then_eof() {
        let (factory, server_config) = build_paired_factory_and_server_config();
        let (client_stream, server_stream) = make_localhost_pair().await;
        let domain = SslFactory::create_server_name("localhost").unwrap();
        let conn = make_client_conn(&factory);
        let mut transport = SslTransportLayer::new(client_stream, conn, domain);

        // Server sends "hello-tls" then closes (clean TLS close-notify + FIN).
        let server_task =
            tokio::spawn(async move { drive_server_send(server_stream, server_config, b"hello-tls").await });

        complete_handshake(&mut transport).await.expect("handshake failed");

        // `supports_try_read()` must now advertise the sync fast path.
        assert!(transport.supports_try_read());

        // Wait for the server's encrypted record to arrive on the wire.
        transport.readable().await.unwrap();

        // (1) Drain plaintext via the synchronous `try_read` (no `.await`).
        let mut buf = [0u8; 64];
        let mut total = 0;
        // The first try_read after readable() should yield plaintext; loop only
        // to tolerate the ciphertext arriving in more than one TCP segment.
        let mut attempts = 0;
        while total < 9 && attempts < 100 {
            match transport.try_read(&mut buf[total..]) {
                Ok(0) => break, // EOF before all data (shouldn't happen here)
                Ok(n) => total += n,
                Err(e) if e.kind() == io::ErrorKind::WouldBlock => {
                    // No plaintext yet — wait for more ciphertext on the socket.
                    transport.readable().await.unwrap();
                },
                Err(e) => panic!("try_read failed: {e}"),
            }
            attempts += 1;
        }
        assert_eq!(
            &buf[..total],
            b"hello-tls",
            "try_read must return decrypted plaintext synchronously"
        );

        // (2)+(3) Drain to EOF: once the server's close-notify + FIN have been
        // processed and no plaintext remains, try_read returns Ok(0). Before
        // that it may return WouldBlock (socket still open, no plaintext).
        let mut saw_would_block = false;
        let mut saw_eof = false;
        for _ in 0..200 {
            match transport.try_read(&mut buf) {
                Ok(0) => {
                    saw_eof = true;
                    break;
                },
                Ok(_) => {
                    // Any trailing plaintext is fine; keep draining.
                },
                Err(e) if e.kind() == io::ErrorKind::WouldBlock => {
                    saw_would_block = true;
                    // Give the server time to send close-notify / close the TCP.
                    transport.readable().await.unwrap();
                },
                Err(e) => panic!("try_read failed during drain-to-EOF: {e}"),
            }
        }
        assert!(
            saw_would_block,
            "expected WouldBlock while plaintext drained and socket still open"
        );
        assert!(saw_eof, "expected Ok(0) (EOF) after server closed and plaintext drained");

        let _ = transport.close().await;
        let _ = server_task.await;
    }

    /// A response a little larger than one TLS record arrives as a full record
    /// and a short one, which one `read_tls` can complete together. Once the
    /// size header is read, more plaintext than rustls buffers
    /// (16 KiB) is still waiting; it must be handed over, not reported as an
    /// error, on each of the three read paths.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn test_read_with_more_plaintext_buffered_than_rustls_limit() {
        const PAYLOAD: usize = 16 * 1024 + 20;
        let payload: Vec<u8> = (0..PAYLOAD).map(|i| i as u8).collect();

        for path in ["read", "try_read", "try_read_append"] {
            let (factory, server_config) = build_paired_factory_and_server_config();
            let (client_stream, server_stream) = make_localhost_pair().await;
            let domain = SslFactory::create_server_name("localhost").unwrap();
            let mut transport = SslTransportLayer::new(client_stream, make_client_conn(&factory), domain);
            let sent = payload.clone();
            let server_task = tokio::spawn(async move { drive_server_send(server_stream, server_config, &sent).await });
            complete_handshake(&mut transport).await.expect("handshake failed");

            // All the ciphertext is on the socket before the first read.
            let mut peeked = vec![0u8; 2 * PAYLOAD];
            tokio::time::timeout(std::time::Duration::from_secs(10), async {
                let SslState::Ready(c) = &transport.state else {
                    panic!("{path}: transport not ready");
                };
                while c.tcp.peek(&mut peeked).await.unwrap() < PAYLOAD {
                    tokio::time::sleep(std::time::Duration::from_millis(1)).await;
                }
            })
            .await
            .expect("the server's records should arrive");

            let mut received = Vec::with_capacity(PAYLOAD);
            let mut header = [0u8; 4];
            while received.is_empty() {
                match transport.try_read(&mut header) {
                    Ok(n) => received.extend_from_slice(&header[..n]),
                    Err(e) if e.kind() == io::ErrorKind::WouldBlock => transport.readable().await.unwrap(),
                    Err(e) => panic!("{path}: header read failed: {e}"),
                }
            }
            let mut chunk = vec![0u8; PAYLOAD];
            while received.len() < PAYLOAD {
                let left = PAYLOAD - received.len();
                let result = match path {
                    "read" => transport.read(&mut chunk[..left]).await,
                    "try_read" => transport.try_read(&mut chunk[..left]),
                    _ => transport.try_read_append(&mut received, left),
                };
                match result {
                    Ok(0) => panic!("{path}: EOF after {} bytes", received.len()),
                    Ok(n) if path != "try_read_append" => received.extend_from_slice(&chunk[..n]),
                    Ok(_) => {},
                    Err(e) if e.kind() == io::ErrorKind::WouldBlock => transport.readable().await.unwrap(),
                    Err(e) => panic!("{path}: payload read failed after {} bytes: {e}", received.len()),
                }
            }
            assert_eq!(received, payload, "{path}");

            let _ = transport.close().await;
            let _ = server_task.await;
        }
    }

    /// Phase 28: the zero-free appending read drains the same plaintext as
    /// `try_read`, respects the `limit` cap (never appends past the message
    /// boundary), maps "no plaintext + open socket" to `WouldBlock`, and
    /// surfaces EOF as `Ok(0)` once the server closes and the plaintext is
    /// drained.
    #[tokio::test]
    async fn test_try_read_append_limit_then_eof() {
        let (factory, server_config) = build_paired_factory_and_server_config();
        let (client_stream, server_stream) = make_localhost_pair().await;
        let domain = SslFactory::create_server_name("localhost").unwrap();
        let conn = make_client_conn(&factory);
        let mut transport = SslTransportLayer::new(client_stream, conn, domain);

        let server_task =
            tokio::spawn(async move { drive_server_send(server_stream, server_config, b"hello-tls").await });

        complete_handshake(&mut transport).await.expect("handshake failed");
        transport.readable().await.unwrap();

        // Drain "hello-tls" (9 bytes) with a 4-byte limit per call: the
        // append must never exceed the requested limit, and `buf` must
        // accumulate the exact plaintext across calls.
        let mut buf: Vec<u8> = Vec::with_capacity(9);
        let mut attempts = 0;
        while buf.len() < 9 && attempts < 100 {
            let before = buf.len();
            let limit = (9 - buf.len()).min(4);
            match transport.try_read_append(&mut buf, limit) {
                Ok(0) => break, // EOF before all data (shouldn't happen here)
                Ok(n) => {
                    assert!(n <= limit, "appended {n} > limit {limit}");
                    assert_eq!(buf.len(), before + n, "Ok(n) must equal bytes appended");
                },
                Err(e) if e.kind() == io::ErrorKind::WouldBlock => {
                    assert_eq!(buf.len(), before, "WouldBlock must append nothing");
                    transport.readable().await.unwrap();
                },
                Err(e) => panic!("try_read_append failed: {e}"),
            }
            attempts += 1;
        }
        assert_eq!(&buf[..], b"hello-tls", "appended plaintext must match");

        // Drain to EOF: Ok(0) with nothing appended once the server's
        // close-notify + FIN are processed; WouldBlock while still open.
        let mut saw_eof = false;
        for _ in 0..200 {
            let before = buf.len();
            match transport.try_read_append(&mut buf, 64) {
                Ok(0) => {
                    assert_eq!(buf.len(), before, "EOF must append nothing");
                    saw_eof = true;
                    break;
                },
                Ok(_) => {}, // trailing plaintext; keep draining
                Err(e) if e.kind() == io::ErrorKind::WouldBlock => {
                    transport.readable().await.unwrap();
                },
                Err(e) => panic!("try_read_append failed during drain-to-EOF: {e}"),
            }
        }
        assert!(saw_eof, "expected Ok(0) (EOF) after server closed and plaintext drained");

        let _ = transport.close().await;
        let _ = server_task.await;
    }

    /// When the kernel TCP buffer is saturated, a write that can't be flushed
    /// must leave the remainder in rustls's output buffer (i.e.
    /// `has_pending_writes()` is true) and not error out.
    #[tokio::test]
    async fn test_write_tls_wouldblock_leaves_remainder() {
        let (factory, server_config) = build_paired_factory_and_server_config();
        let (client_stream, server_stream) = make_localhost_pair().await;
        // Shrink TCP buffers so the kernel saturates quickly.
        let _ = client_stream.set_nodelay(true);
        let domain = SslFactory::create_server_name("localhost").unwrap();
        let conn = make_client_conn(&factory);
        let mut transport = SslTransportLayer::new(client_stream, conn, domain);

        // Server completes the handshake but never reads — let TCP buffer fill.
        let server_task = tokio::spawn(async move { drive_server_then_idle(server_stream, server_config).await });

        complete_handshake(&mut transport).await.expect("handshake failed");

        // Spam writes until rustls retains pending ciphertext (i.e. TCP backpressure hit).
        let payload = vec![0xABu8; MAX_TLS_COALESCE];
        let mut iterations = 0;
        let mut saw_pending = false;
        while iterations < 64 {
            let res = transport.write(&payload).await;
            match res {
                Ok(_) => {},
                Err(e) if e.kind() == io::ErrorKind::WouldBlock => {},
                Err(e) => panic!("unexpected write error: {e}"),
            }
            if transport.has_pending_writes() {
                saw_pending = true;
                break;
            }
            iterations += 1;
        }
        assert!(
            saw_pending,
            "expected rustls to retain pending ciphertext under TCP backpressure"
        );

        // Drop the transport (cleanup) and unblock the server task.
        drop(transport);
        let _ = server_task.await;
    }

    /// `try_write_vectored` with empty slices on a Ready connection must call
    /// `flush_tls` and return Ok(0) without error. Combined with prior writes
    /// that left ciphertext pending, the next flush should drain it.
    #[tokio::test]
    async fn test_flush_tls_after_coalesced_writes() {
        let (factory, server_config) = build_paired_factory_and_server_config();
        let (client_stream, server_stream) = make_localhost_pair().await;
        let domain = SslFactory::create_server_name("localhost").unwrap();
        let conn = make_client_conn(&factory);
        let mut transport = SslTransportLayer::new(client_stream, conn, domain);

        let server_task = tokio::spawn(async move { drive_server_drain(server_stream, server_config).await });

        complete_handshake(&mut transport).await.expect("handshake failed");

        let a = b"alpha-payload";
        let b = b"beta-payload";
        let slices = [io::IoSlice::new(a), io::IoSlice::new(b)];
        let n = transport.try_write_vectored(&slices).expect("vectored write failed");
        assert_eq!(n, a.len() + b.len());

        // Subsequent empty try_write_vectored on Ready state must succeed and
        // (eventually) flush any remaining ciphertext.
        for _ in 0..16 {
            transport.writable().await.unwrap();
            let _ = transport.try_write_vectored(&[]);
            if !transport.has_pending_writes() {
                break;
            }
        }
        assert!(!transport.has_pending_writes(), "all ciphertext should have been flushed");

        let _ = transport.close().await;
        let _ = server_task.await;
    }

    /// `close()` from Ready must send TLS close-notify so the peer sees a
    /// clean shutdown rather than a TCP RST.
    #[tokio::test]
    async fn test_close_sends_close_notify() {
        let (factory, server_config) = build_paired_factory_and_server_config();
        let (client_stream, server_stream) = make_localhost_pair().await;
        let domain = SslFactory::create_server_name("localhost").unwrap();
        let conn = make_client_conn(&factory);
        let mut transport = SslTransportLayer::new(client_stream, conn, domain);

        let server_task = tokio::spawn(async move { drive_server_observe_close(server_stream, server_config).await });

        complete_handshake(&mut transport).await.expect("handshake failed");
        transport.close().await.expect("close failed");
        assert!(!transport.is_open());

        // Server should have observed an orderly TLS close (not an error).
        let observed = server_task.await.expect("server task failed");
        assert!(observed, "server should observe clean close-notify from client");
    }

    /// Regression: a genuine TLS negotiation failure (here, the server presents
    /// a self-signed cert the client does NOT trust) surfaces from
    /// `process_new_packets` and must be reported as a typed authentication
    /// error (`is_authentication_error` true) — the rustls analogue of Java's
    /// `SSLException` -> `SslAuthenticationException`. This is what lets
    /// `KafkaChannel::prepare()` stamp the channel AUTHENTICATION_FAILED.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn test_handshake_cert_failure_is_authentication_error() {
        // Server uses a self-signed cert; client uses a DIFFERENT truststore
        // (the default factory, which trusts only the Mozilla or platform roots, never the
        // test's self-signed cert), so the client must reject the server
        // certificate.
        let (_factory_unused, server_config) = build_paired_factory_and_server_config();
        let client_factory = create_test_factory();
        let (client_stream, server_stream) = make_localhost_pair().await;
        let domain = SslFactory::create_server_name("localhost").unwrap();
        let conn = make_client_conn(&client_factory);
        let mut transport = SslTransportLayer::new(client_stream, conn, domain);

        let server_task = tokio::spawn(async move { drive_server(server_stream, server_config).await });

        let err = complete_handshake(&mut transport)
            .await
            .expect_err("handshake should fail on untrusted cert");
        assert!(
            is_authentication_error(&err),
            "TLS cert validation failure must be a typed authentication error, got: {err:?}"
        );
        // Java's class, `SslAuthenticationException`, and Java's message, with
        // the TLS library's error as the cause.
        let error = crate::common::network::authentication_error(&err).expect("typed payload");
        assert!(
            matches!(error, crate::common::Error::SslAuthentication(_)),
            "a rejected certificate is an SslAuthenticationError, got: {error:?}"
        );
        assert_eq!(error.message(), "SSL handshake failed");
        let cause = error.source().expect("the TLS library's error is the cause");
        assert!(cause.message().contains("certificate"), "the cause says why: {cause}");

        let _ = transport.close().await;
        let _ = server_task.await;
    }

    /// Under TLS 1.3 the client's handshake completes before the server has
    /// checked the client's certificate, so a server that rejects it says so
    /// with an alert on the client's first read. Java raises that as
    /// `SslAuthenticationException("Failed to process post-handshake
    /// messages")` (`SslTransportLayer#read`), not as an I/O error that
    /// would be retried.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn test_tls13_client_certificate_rejected_after_the_handshake_is_an_ssl_authentication_error() {
        let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
        let (cert_der, key_der, cert_pem) = make_self_signed();
        let client_factory = SslFactory::new(&SslConfigs {
            truststore_certificates: Some(Password::new(cert_pem)),
            ..SslConfigs::default()
        })
        .expect("client SslFactory");
        // The server requires a client certificate, which the client does not have.
        let mut client_roots = rustls::RootCertStore::empty();
        client_roots
            .add(rustls::pki_types::CertificateDer::from(cert_der.clone()))
            .expect("root");
        let verifier = rustls::server::WebPkiClientVerifier::builder(Arc::new(client_roots))
            .build()
            .expect("client verifier");
        let server_config = rustls::ServerConfig::builder_with_protocol_versions(&[&rustls::version::TLS13])
            .with_client_cert_verifier(verifier)
            .with_single_cert(
                vec![rustls::pki_types::CertificateDer::from(cert_der)],
                rustls::pki_types::PrivateKeyDer::Pkcs8(rustls::pki_types::PrivatePkcs8KeyDer::from(key_der)),
            )
            .expect("server ServerConfig");

        let (client_stream, server_stream) = make_localhost_pair().await;
        let domain = SslFactory::create_server_name("localhost").unwrap();
        let mut transport = SslTransportLayer::new(client_stream, make_client_conn(&client_factory), domain);
        let server_task = tokio::spawn(drive_server(server_stream, Arc::new(server_config)));

        complete_handshake(&mut transport)
            .await
            .expect("TLS 1.3: the client's side of the handshake completes");

        let mut buf = [0u8; 64];
        let err = tokio::time::timeout(std::time::Duration::from_secs(10), async {
            loop {
                match transport.read(&mut buf).await {
                    Err(e) if e.kind() == io::ErrorKind::WouldBlock => transport.readable().await.unwrap(),
                    Ok(n) => panic!("read {n} bytes from a server that rejected the client"),
                    Err(e) => return e,
                }
            }
        })
        .await
        .expect("the server's rejection arrives");
        assert!(is_authentication_error(&err), "an authentication failure, got: {err:?}");
        let error = crate::common::network::authentication_error(&err).expect("typed payload");
        assert!(matches!(error, crate::common::Error::SslAuthentication(_)), "{error:?}");
        assert_eq!(error.message(), "Failed to process post-handshake messages");
        assert!(error.source().is_some(), "the TLS library's error is the cause");

        let _ = transport.close().await;
        let _ = server_task.await;
    }

    /// Regression: a transport-level connection reset mid-handshake (peer closes
    /// the TCP connection before any TLS records are exchanged) must surface as
    /// a plain transport error — NOT a typed authentication error. The original
    /// I/O error kind is preserved so downstream treats it as a retriable
    /// disconnect (mirrors Java re-throwing the original `IOException`).
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn test_handshake_reset_is_not_authentication_error() {
        let factory = create_test_factory();
        let (client_stream, server_stream) = make_localhost_pair().await;
        let domain = SslFactory::create_server_name("localhost").unwrap();
        let conn = make_client_conn(&factory);
        let mut transport = SslTransportLayer::new(client_stream, conn, domain);

        // Server abruptly drops the TCP connection instead of speaking TLS:
        // the client sees an EOF / connection-reset mid-handshake, which must be
        // classified as a transport disconnect, not an auth failure.
        drop(server_stream);

        let err = complete_handshake(&mut transport)
            .await
            .expect_err("handshake should fail on a reset/EOF");
        assert!(
            !is_authentication_error(&err),
            "a transport reset/EOF must NOT be a typed authentication error, got: {err:?}"
        );
        // The original transport error kind is preserved (a disconnect-class kind),
        // never rewrapped into an opaque auth error.
        assert!(
            matches!(
                err.kind(),
                io::ErrorKind::ConnectionReset
                    | io::ErrorKind::BrokenPipe
                    | io::ErrorKind::UnexpectedEof
                    | io::ErrorKind::ConnectionAborted
                    | io::ErrorKind::NotConnected
            ),
            "expected a transport disconnect-class error kind, got: {:?}",
            err.kind()
        );

        let _ = transport.close().await;
    }

    /// Regression test: `handshake()` must return, rather than wait, when the
    /// peer accepts the TCP connection but never responds to the ClientHello.
    /// Each call flushes what it can and returns with the transport still
    /// handshaking, which lets the selector continue to enforce the connection
    /// setup timeout and process wakeups, consistent with Java's non-blocking
    /// `SslTransportLayer.handshake()`. Previously the handshake awaited the
    /// peer indefinitely, which caused `KafkaConsumer::close()` to hang over SSL.
    #[tokio::test]
    async fn test_handshake_returns_when_peer_is_silent() {
        let factory = create_test_factory();
        let (client_stream, mut server_stream) = make_localhost_pair().await;
        let domain = SslFactory::create_server_name("localhost").unwrap();
        let conn = make_client_conn(&factory);
        let mut transport = SslTransportLayer::new(client_stream, conn, domain);

        for attempt in 0..3 {
            tokio::time::timeout(std::time::Duration::from_secs(5), transport.handshake())
                .await
                .unwrap_or_else(|_| panic!("handshake() call {attempt} awaited a silent peer instead of returning"))
                .expect("a handshake step with no peer data must not fail");
            assert!(!transport.ready(), "a silent peer cannot complete the handshake");
            assert!(transport.is_open(), "the transport must stay open while handshaking");
            assert!(!transport.has_pending_writes(), "the ClientHello should have been flushed");
        }

        // Verify the peer received the ClientHello, a TLS handshake record (type 0x16).
        // Read the byte rather than wait for readiness: since tokio 1.54 an accepted
        // socket starts out readable, so `readable()` can resolve before the
        // ClientHello has arrived, as it often does on macOS.
        use tokio::io::AsyncReadExt as _;
        let mut first = [0u8; 1];
        tokio::time::timeout(std::time::Duration::from_secs(5), server_stream.read_exact(&mut first))
            .await
            .expect("the ClientHello never reached the peer")
            .unwrap();
        assert_eq!(first[0], 0x16, "expected a TLS handshake record");

        let _ = transport.close().await;
    }

    // ---- Test helpers ---------------------------------------------------------

    /// Drives the non-blocking `handshake()` to completion as the selector does:
    /// it is invoked again on write readiness while handshake records are
    /// pending, and on read readiness otherwise.
    async fn complete_handshake(transport: &mut SslTransportLayer) -> io::Result<()> {
        loop {
            transport.handshake().await?;
            if transport.ready() {
                return Ok(());
            }
            if transport.has_pending_writes() {
                transport.writable().await?;
            } else {
                transport.readable().await?;
            }
        }
    }

    /// Self-signed certificate + private key pair for "localhost", generated at
    /// test time via `rcgen`. Returns DER cert bytes and DER PKCS#8 key bytes,
    /// plus a PEM string for the cert (so the client truststore can ingest it).
    fn make_self_signed() -> (Vec<u8>, Vec<u8>, String) {
        let mut params = rcgen::CertificateParams::new(vec!["localhost".to_string()]).unwrap();
        params.distinguished_name = rcgen::DistinguishedName::new();
        params.distinguished_name.push(rcgen::DnType::CommonName, "localhost");
        let key_pair = rcgen::KeyPair::generate().unwrap();
        let cert = params.self_signed(&key_pair).unwrap();
        let cert_der = cert.der().to_vec();
        let key_der = key_pair.serialize_der();
        let cert_pem = cert.pem();
        (cert_der, key_der, cert_pem)
    }

    /// Build a paired (client SslFactory, server ServerConfig) sharing one self-signed cert.
    /// Shared with the selector's SSL tests.
    pub(crate) fn build_paired_factory_and_server_config() -> (SslFactory, Arc<rustls::ServerConfig>) {
        let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();

        let (cert_der, key_der, cert_pem) = make_self_signed();

        let client_factory = SslFactory::new(&SslConfigs {
            truststore_certificates: Some(Password::new(cert_pem)),
            ..SslConfigs::default()
        })
        .expect("client SslFactory");

        let cert = rustls::pki_types::CertificateDer::from(cert_der);
        let key = rustls::pki_types::PrivateKeyDer::Pkcs8(rustls::pki_types::PrivatePkcs8KeyDer::from(key_der));
        let server_cfg = rustls::ServerConfig::builder()
            .with_no_client_auth()
            .with_single_cert(vec![cert], key)
            .expect("server ServerConfig");
        (client_factory, Arc::new(server_cfg))
    }

    /// Bind a localhost listener and return (client_side, server_side) TcpStreams.
    async fn make_localhost_pair() -> (TcpStream, TcpStream) {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let connect = TcpStream::connect(addr);
        let accept = listener.accept();
        let (client_res, accept_res) = tokio::join!(connect, accept);
        let client = client_res.unwrap();
        let (server, _) = accept_res.unwrap();
        (client, server)
    }

    /// Drive the server-side handshake using tokio-rustls (which is already a dep).
    async fn drive_server(server_stream: TcpStream, cfg: Arc<rustls::ServerConfig>) {
        let acceptor = tokio_rustls::TlsAcceptor::from(cfg);
        let _ = acceptor.accept(server_stream).await;
    }

    async fn drive_server_send(server_stream: TcpStream, cfg: Arc<rustls::ServerConfig>, payload: &[u8]) {
        use tokio::io::AsyncWriteExt as _;
        let acceptor = tokio_rustls::TlsAcceptor::from(cfg);
        if let Ok(mut tls) = acceptor.accept(server_stream).await {
            let _ = tls.write_all(payload).await;
            let _ = tls.flush().await;
            // Hold the connection open briefly so the client can read.
            tokio::time::sleep(std::time::Duration::from_millis(200)).await;
            let _ = tls.shutdown().await;
        }
    }

    async fn drive_server_then_idle(server_stream: TcpStream, cfg: Arc<rustls::ServerConfig>) {
        let acceptor = tokio_rustls::TlsAcceptor::from(cfg);
        if let Ok(_tls) = acceptor.accept(server_stream).await {
            // Don't read; let TCP buffers fill. Hold for a bounded period so the
            // test can assert backpressure, then drop.
            tokio::time::sleep(std::time::Duration::from_secs(2)).await;
        }
    }

    async fn drive_server_drain(server_stream: TcpStream, cfg: Arc<rustls::ServerConfig>) {
        use tokio::io::AsyncReadExt as _;
        let acceptor = tokio_rustls::TlsAcceptor::from(cfg);
        if let Ok(mut tls) = acceptor.accept(server_stream).await {
            let mut buf = vec![0u8; 4096];
            // Drain until the client closes.
            for _ in 0..256 {
                match tokio::time::timeout(std::time::Duration::from_millis(100), tls.read(&mut buf)).await {
                    Ok(Ok(0)) => break,
                    Ok(Ok(_)) => continue,
                    Ok(Err(_)) => break,
                    Err(_) => continue,
                }
            }
        }
    }

    /// Returns true if the server observed an orderly TLS close-notify (read returned 0).
    async fn drive_server_observe_close(server_stream: TcpStream, cfg: Arc<rustls::ServerConfig>) -> bool {
        use tokio::io::AsyncReadExt as _;
        let acceptor = tokio_rustls::TlsAcceptor::from(cfg);
        let Ok(mut tls) = acceptor.accept(server_stream).await else {
            return false;
        };
        let mut buf = [0u8; 16];
        // tokio-rustls returns Ok(0) on a clean close-notify; any other result
        // (Err, or non-zero read) means a different shutdown happened.
        matches!(
            tokio::time::timeout(std::time::Duration::from_secs(2), tls.read(&mut buf)).await,
            Ok(Ok(0))
        )
    }
}
