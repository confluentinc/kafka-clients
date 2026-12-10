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

//! Builder for creating memory record batches.
//!
//! This is the write path for [`MemoryRecords`]. It transparently handles
//! compression and exposes methods for appending new records.
//!
//! Corresponds to Java's `org.apache.kafka.common.record.internal.MemoryRecordsBuilder`.

use std::io::{self, Write};
use std::sync::Arc;

use bytes::{BufMut, Bytes, BytesMut};

use crate::common::Error;
use crate::common::compress::{CompressingWriter, Compression};
use crate::common::header::RecordHeader;
use crate::common::record::TimestampType;
use crate::common::record::internal::AbstractRecords;
use crate::common::record::internal::CompressionType;
use crate::common::record::internal::ControlRecordType;
use crate::common::record::internal::DefaultRecord;
use crate::common::record::internal::DefaultRecordBatch;
use crate::common::record::internal::EndTransactionMarker;
use crate::common::record::internal::MemoryRecords;
use crate::common::record::internal::PendingCompression;
use crate::common::record::internal::RecordBatch;
use crate::common::record::internal::SimpleRecord;
use crate::common::record::internal::StagingCharge;
use crate::common::utils::internals::ByteBufferOutputStream;
use crate::common::utils::internals::cpu_pool;

/// Estimation factor to account for compression overhead.
const COMPRESSION_RATE_ESTIMATION_FACTOR: f32 = 1.05;

/// The largest staging buffer a compressed builder reserves up front; past it, the buffer grows
/// as records are staged.
const MAX_INITIAL_STAGING_CAPACITY: usize = 64 * 1024;

/// State of the append stream.
///
/// Java's `appendStream` is the codec's output stream over the batch buffer, so a compressed
/// record is compressed as it is appended. A compressed builder over a single buffer, whatever the
/// codec, stages the uncompressed records instead and compresses them as one block once the batch
/// is closed for appends ([`PendingCompression`]), straight into the batch's buffer after the
/// header slot, so the batch-level work leaves the caller of `send()`. The producer starts that
/// compression on the CPU pool when a node's batches total at least
/// `cpu_pool::MIN_COMPRESSION_JOB_BYTES` staged; otherwise `close()` compresses the records in
/// place on its caller, the Sender task as it drains the batch. A builder over a chunked stream
/// compresses as Java does, through the codec's writer as each record is appended
/// ([`AppendState::Compressed`]).
///
/// Memory, for a staging builder: the staging buffer holds the batch's records **uncompressed**,
/// so an open compressed batch costs about `batch.size / (ratio × 1.05)` bytes besides its pooled
/// buffer, `ratio` being the topic's estimated compression ratio. The codec's output buffer it
/// replaces held the compressed bytes, so staging is larger by about `1 / ratio`; in exchange no
/// codec state is kept per open batch. The producer charges the staged bytes against `buffer.memory` while they exist,
/// through [`MemoryRecordsBuilder::set_staging_charge`] and a [`StagingCharge`]. The compressed
/// records are written into the pooled buffer itself, so a batch closed for appends holds no
/// second copy of them.
enum AppendState<W: Write> {
    /// No compression — records are written directly into the main buffer,
    /// eliminating one full copy of the record bytes.
    Direct,
    /// Compression as one block, over a single buffer — records are written uncompressed into
    /// this staging buffer, compressed once the batch is closed for appends, on the CPU pool or in
    /// place by `close()`.
    Staged(Vec<u8>),
    /// Compression as records are appended, over a chunked stream (KIP-1332) — records go through
    /// a `CompressingWriter` into a separate buffer, whose output is written after the batch header
    /// when appends close. The producer rejects compression with the incremental strategy, so only
    /// tests build it.
    Compressed(CompressingWriter<W>),
    /// Closed for appends, the staged records handed with the batch's buffer to a compression,
    /// started on the CPU pool or not yet, which holds the buffer meanwhile (the builder's
    /// `buffer_stream` is an empty placeholder); `close()`, `abort()`, `buffer()` and
    /// `take_buffer()` take it back, compressing on their caller records no job has started on.
    Compressing(Arc<PendingCompression>),
    /// Stream has been closed (records cannot be appended).
    Closed,
}

/// Builder for creating memory record batches.
///
/// Manages a compression stream and provides methods for appending records.
/// On [`close()`](Self::close) or [`build()`](Self::build), flushes compression
/// and writes the batch header (attributes, timestamps, CRC).
///
/// Corresponds to Java's `org.apache.kafka.common.record.internal.MemoryRecordsBuilder`.
#[doc(alias = "org.apache.kafka.common.record.internal.MemoryRecordsBuilder")]
pub struct MemoryRecordsBuilder {
    timestamp_type: TimestampType,
    compression: Compression,
    /// The underlying stream holding the batch data: a single growable buffer, or KIP-1332's
    /// fixed chunks (Java's `bufferStream`).
    buffer_stream: ByteBufferOutputStream,
    magic: i8,
    initial_position: usize,
    base_offset: i64,
    log_append_time: i64,
    is_control_batch: bool,
    partition_leader_epoch: i32,
    write_limit: usize,
    batch_header_size_in_bytes: usize,
    delete_horizon_ms: i64,

    /// Conservative estimate of the compression ratio.
    estimated_compression_ratio: f32,

    /// The compression stream state.
    append_stream: AppendState<Vec<u8>>,
    is_transactional: bool,
    producer_id: i64,
    producer_epoch: i16,
    base_sequence: i32,
    /// Number of bytes (excluding the header) written before compression.
    uncompressed_records_size_in_bytes: usize,
    num_records: i32,
    actual_compression_ratio: f32,
    max_timestamp: i64,
    offset_of_max_timestamp: i64,
    last_offset: Option<i64>,
    base_timestamp: Option<i64>,

    initial_buffer_capacity: usize,
    built_records: Option<MemoryRecords>,
    closed: bool,
    aborted: bool,
    /// The memory the staged records are charged against, while they are staged here; handed to
    /// the compression with them.
    staging_charge: Option<StagingCharge>,
}

impl MemoryRecordsBuilder {
    /// Create a new `MemoryRecordsBuilder`.
    ///
    /// The `buffer` is expected to have a position (initial_position) where the
    /// batch should start. The builder will skip `batch_header_size_in_bytes` bytes
    /// at the start for the header, then append records after that.
    ///
    /// Corresponds to Java's `MemoryRecordsBuilder(ByteBufferOutputStream, ...)`.
    ///
    /// # Panics
    ///
    /// When `compression` is a codec whose Cargo feature is off: the callers
    /// pass only the codecs the build enables.
    #[expect(clippy::too_many_arguments)]
    #[doc(alias = "org.apache.kafka.common.record.internal.MemoryRecordsBuilder#MemoryRecordsBuilder")]
    pub fn new(
        buffer: BytesMut,
        initial_position: usize,
        magic: i8,
        compression: Compression,
        timestamp_type: TimestampType,
        base_offset: i64,
        log_append_time: i64,
        producer_id: i64,
        producer_epoch: i16,
        base_sequence: i32,
        is_transactional: bool,
        is_control_batch: bool,
        partition_leader_epoch: i32,
        write_limit: usize,
        delete_horizon_ms: i64,
    ) -> Self {
        Self::with_stream_at(
            ByteBufferOutputStream::Single(buffer),
            initial_position,
            magic,
            compression,
            timestamp_type,
            base_offset,
            log_append_time,
            producer_id,
            producer_epoch,
            base_sequence,
            is_transactional,
            is_control_batch,
            partition_leader_epoch,
            write_limit,
            delete_horizon_ms,
        )
        .expect("a single-buffer stream never fails to position, and the codec is enabled")
    }

    /// Create a builder over an existing output stream, starting at the stream's current
    /// position. Corresponds to Java's `MemoryRecordsBuilder(ByteBufferOutputStream, ...)`; the
    /// incremental allocation strategy (KIP-1332) passes a
    /// [`ByteBufferOutputStream::Chunked`] stream here.
    ///
    /// # Errors
    ///
    /// The error from positioning the stream past the batch header (Java's
    /// `bufferStream.position(initialPosition + batchHeaderSizeInBytes)`), e.g. `IllegalState` for
    /// a chunked stream that has already been written to, or `IllegalArgument` when its chunks
    /// cannot hold the header.
    #[expect(clippy::too_many_arguments)]
    #[doc(alias = "org.apache.kafka.common.record.internal.MemoryRecordsBuilder#MemoryRecordsBuilder")]
    pub(crate) fn with_buffer_stream(
        buffer_stream: ByteBufferOutputStream,
        magic: i8,
        compression: Compression,
        timestamp_type: TimestampType,
        base_offset: i64,
        log_append_time: i64,
        producer_id: i64,
        producer_epoch: i16,
        base_sequence: i32,
        is_transactional: bool,
        is_control_batch: bool,
        partition_leader_epoch: i32,
        write_limit: usize,
        delete_horizon_ms: i64,
    ) -> Result<Self, Error> {
        let initial_position = buffer_stream.position()?;
        Self::with_stream_at(
            buffer_stream,
            initial_position,
            magic,
            compression,
            timestamp_type,
            base_offset,
            log_append_time,
            producer_id,
            producer_epoch,
            base_sequence,
            is_transactional,
            is_control_batch,
            partition_leader_epoch,
            write_limit,
            delete_horizon_ms,
        )
    }

    /// The constructor body shared by [`new`](Self::new) (Java's `ByteBuffer` constructors,
    /// which take the start from the buffer's position; Rust passes it explicitly) and
    /// [`with_buffer_stream`](Self::with_buffer_stream).
    #[expect(clippy::too_many_arguments)]
    fn with_stream_at(
        mut buffer_stream: ByteBufferOutputStream,
        initial_position: usize,
        magic: i8,
        compression: Compression,
        timestamp_type: TimestampType,
        base_offset: i64,
        log_append_time: i64,
        producer_id: i64,
        producer_epoch: i16,
        base_sequence: i32,
        is_transactional: bool,
        is_control_batch: bool,
        partition_leader_epoch: i32,
        write_limit: usize,
        delete_horizon_ms: i64,
    ) -> Result<Self, Error> {
        // Validate parameters
        if magic > RecordBatch::MAGIC_VALUE_V0 && timestamp_type == TimestampType::NoTimestampType {
            panic!("TimestampType must be set for magic >= 0");
        }
        if magic < RecordBatch::MAGIC_VALUE_V2 {
            if is_transactional {
                panic!("Transactional records are not supported for magic {}", magic);
            }
            if is_control_batch {
                panic!("Control records are not supported for magic {}", magic);
            }
            if compression.compression_type() == CompressionType::Zstd {
                panic!("ZStandard compression is not supported for magic {}", magic);
            }
            if delete_horizon_ms != RecordBatch::NO_TIMESTAMP {
                panic!("Delete horizon timestamp is not supported for magic {}", magic);
            }
        }

        let batch_header_size =
            AbstractRecords::record_batch_header_size_in_bytes(magic, compression.compression_type());
        let header_end = initial_position + batch_header_size;
        let initial_buffer_capacity = match &mut buffer_stream {
            ByteBufferOutputStream::Single(buffer) => {
                let initial_buffer_capacity = buffer.capacity();
                // Ensure the buffer is large enough for the header
                if buffer.len() < header_end {
                    buffer.resize(header_end, 0);
                }
                if compression.compression_type() == CompressionType::None {
                    // Truncate to header_end so Write::write_all appends records
                    // right after the header placeholder.
                    buffer.truncate(header_end);
                }
                initial_buffer_capacity
            },
            // A frozen buffer belongs to a closed builder; a new builder starts from a writable one.
            ByteBufferOutputStream::Frozen(_) => {
                return Err(Error::local_illegal_state(
                    "Cannot create a MemoryRecordsBuilder over a closed buffer",
                ));
            },
            ByteBufferOutputStream::Chunked(stream) => {
                // Java's `bufferStream.position(initialPosition + batchHeaderSizeInBytes)`: the
                // header slot is skipped in the chunks and written into the flattened buffer at
                // close. Compressed output is appended at close, so for both codecs the records
                // start right after the header.
                let initial_buffer_capacity = stream.initial_capacity()?;
                stream.set_position(header_end)?;
                initial_buffer_capacity
            },
        };

        let append_stream = if compression.compression_type() == CompressionType::None {
            AppendState::Direct
        } else if matches!(buffer_stream, ByteBufferOutputStream::Chunked(_)) {
            let append_buf = Vec::new();
            // Fails for a codec left out of the build, which the producer's
            // config already refuses.
            let writer = compression
                .wrap_for_output(append_buf, magic)
                .map_err(|e| Error::kafka_message(format!("Failed to create compression writer: {e}")))?;
            AppendState::Compressed(writer)
        } else {
            // The codec's writer is created when the staged records are compressed; refuse a
            // codec left out of the build here, as creating the writer would.
            if !Compression::is_enabled(compression.compression_type()) {
                return Err(Error::kafka_message(format!(
                    "Failed to create compression writer: {}",
                    Compression::disabled_message(compression.compression_type())
                )));
            }
            AppendState::Staged(Vec::with_capacity(write_limit.min(MAX_INITIAL_STAGING_CAPACITY)))
        };

        let has_delete_horizon = magic >= RecordBatch::MAGIC_VALUE_V2 && delete_horizon_ms >= 0;
        let base_timestamp = if has_delete_horizon {
            Some(delete_horizon_ms)
        } else {
            None
        };

        Ok(Self {
            timestamp_type,
            compression,
            buffer_stream,
            magic,
            initial_position,
            base_offset,
            log_append_time,
            is_control_batch,
            partition_leader_epoch,
            write_limit,
            batch_header_size_in_bytes: batch_header_size,
            delete_horizon_ms,
            estimated_compression_ratio: 1.0,
            append_stream,
            is_transactional,
            producer_id,
            producer_epoch,
            base_sequence,
            uncompressed_records_size_in_bytes: 0,
            num_records: 0,
            actual_compression_ratio: 1.0,
            max_timestamp: RecordBatch::NO_TIMESTAMP,
            offset_of_max_timestamp: -1,
            last_offset: None,
            base_timestamp,
            initial_buffer_capacity,
            built_records: None,
            closed: false,
            aborted: false,
            staging_charge: None,
        })
    }

    /// Create a new builder with default delete_horizon_ms (NO_TIMESTAMP).
    #[expect(clippy::too_many_arguments)]
    #[doc(alias = "org.apache.kafka.common.record.internal.MemoryRecordsBuilder#MemoryRecordsBuilder")]
    pub fn with_default(
        buffer: BytesMut,
        initial_position: usize,
        magic: i8,
        compression: Compression,
        timestamp_type: TimestampType,
        base_offset: i64,
        log_append_time: i64,
        producer_id: i64,
        producer_epoch: i16,
        base_sequence: i32,
        is_transactional: bool,
        is_control_batch: bool,
        partition_leader_epoch: i32,
        write_limit: usize,
    ) -> Self {
        Self::new(
            buffer,
            initial_position,
            magic,
            compression,
            timestamp_type,
            base_offset,
            log_append_time,
            producer_id,
            producer_epoch,
            base_sequence,
            is_transactional,
            is_control_batch,
            partition_leader_epoch,
            write_limit,
            RecordBatch::NO_TIMESTAMP,
        )
    }

    /// Returns the underlying buffer (Java's `bufferStream.buffer()`).
    ///
    /// Takes `&mut self` because a chunked stream flattens its chunks on the first call (Java's
    /// `ChunkedByteBufferOutputStream.buffer()`).
    ///
    /// # Errors
    ///
    /// `IllegalState` for a chunked stream that has not been closed for appends, or has been
    /// deallocated.
    #[doc(alias = "org.apache.kafka.common.record.internal.MemoryRecordsBuilder#buffer")]
    pub fn buffer(&mut self) -> Result<&[u8], Error> {
        // The pool holds the buffer while it compresses the records: take it back, compressed,
        // as Java's buffer holds the compressed records once appends are closed.
        if matches!(self.append_stream, AppendState::Compressing(_)) {
            self.finish_record_appends();
        }
        match &mut self.buffer_stream {
            ByteBufferOutputStream::Single(buffer) => Ok(&buffer[..]),
            ByteBufferOutputStream::Frozen(buffer) => Ok(&buffer[..]),
            ByteBufferOutputStream::Chunked(stream) => stream.buffer().map(|bytes| &bytes[..]),
        }
    }

    /// The underlying output stream, exposed so the incremental strategy can manage its
    /// chunk-backed stream. Rust needs the mutable form to attach and return chunks.
    #[doc(alias = "org.apache.kafka.common.record.internal.MemoryRecordsBuilder#bufferStream")]
    pub(crate) fn buffer_stream(&self) -> &ByteBufferOutputStream {
        &self.buffer_stream
    }

    /// Mutable access to the underlying output stream; see [`buffer_stream`](Self::buffer_stream).
    /// Rust-only: Java's single `bufferStream()` returns a mutable object.
    pub(crate) fn buffer_stream_mut(&mut self) -> &mut ByteBufferOutputStream {
        &mut self.buffer_stream
    }

    /// Returns the initial capacity of the buffer.
    #[doc(alias = "org.apache.kafka.common.record.internal.MemoryRecordsBuilder#initialCapacity")]
    pub fn initial_capacity(&self) -> usize {
        self.initial_buffer_capacity
    }

    /// Takes ownership of the underlying buffer, leaving an empty one in its place.
    ///
    /// This is used by [`RecordAccumulator::deallocate`] to return the actual batch
    /// buffer to the pool rather than allocating a new one.
    ///
    /// A closed builder's buffer is frozen (see [`ByteBufferOutputStream`]): it comes back as a
    /// writable buffer of its original capacity when every `MemoryRecords` view of it has been
    /// dropped, which is the case once the batch's produce request has been sent and its
    /// response handled. While a view is still alive the allocation stays with that view and the
    /// pool gets an empty buffer, which it accounts for (`deallocate` credits the batch's size
    /// either way) but does not pool. Either way the builder's own view is dropped here, so the
    /// builder is finished: `built_records` is cleared with it, the one place besides
    /// `reopen_and_rewrite_producer_state` that does.
    ///
    /// Single-buffer streams only: a chunked stream's memory is returned through
    /// [`buffer_stream_mut`](Self::buffer_stream_mut) and
    /// `ChunkedByteBufferOutputStream::deallocate` (Java's `ChunkedProducerBatch.deallocateBuffer`),
    /// so for it this returns an empty buffer and leaves the chunks attached.
    pub fn take_buffer(&mut self) -> BytesMut {
        self.built_records = None;
        // A buffer lent to a compression is taken back first, without its compressed records.
        if matches!(self.append_stream, AppendState::Compressing(_)) {
            self.discard_record_appends();
        }
        match &mut self.buffer_stream {
            ByteBufferOutputStream::Single(buffer) => std::mem::take(buffer),
            ByteBufferOutputStream::Frozen(buffer) => match std::mem::take(buffer).try_into_mut() {
                Ok(mut buffer) => {
                    buffer.clear();
                    buffer
                },
                Err(_shared) => BytesMut::new(),
            },
            ByteBufferOutputStream::Chunked(_) => BytesMut::new(),
        }
    }

    /// Returns the actual compression ratio after building.
    #[doc(alias = "org.apache.kafka.common.record.internal.MemoryRecordsBuilder#compressionRatio")]
    pub fn compression_ratio(&self) -> f64 {
        self.actual_compression_ratio as f64
    }

    /// Returns the compression configuration.
    #[doc(alias = "org.apache.kafka.common.record.internal.MemoryRecordsBuilder#compression")]
    pub fn compression(&self) -> &Compression {
        &self.compression
    }

    /// Returns whether this is a control batch.
    #[doc(alias = "org.apache.kafka.common.record.internal.MemoryRecordsBuilder#isControlBatch")]
    pub fn is_control_batch(&self) -> bool {
        self.is_control_batch
    }

    /// Returns whether this batch is transactional.
    #[doc(alias = "org.apache.kafka.common.record.internal.MemoryRecordsBuilder#isTransactional")]
    pub fn is_transactional(&self) -> bool {
        self.is_transactional
    }

    /// Returns whether the delete horizon is set.
    #[doc(alias = "org.apache.kafka.common.record.internal.MemoryRecordsBuilder#hasDeleteHorizonMs")]
    pub fn has_delete_horizon_ms(&self) -> bool {
        self.magic >= RecordBatch::MAGIC_VALUE_V2 && self.delete_horizon_ms >= 0
    }

    /// Close this builder and return the resulting `MemoryRecords`.
    ///
    /// Corresponds to Java's `MemoryRecordsBuilder#build`, and shares its **idempotence**: Java
    /// memoises the result in `builtRecords`, `MemoryRecordsBuilder#close` returns early once
    /// that field is set, and nothing but `reopenAndRewriteProducerState` ever clears
    /// it. So Java's `build()` may be called any number of times and hands back the
    /// same `MemoryRecords` view every time. Callers depend on that —
    /// `ProducerBatch#records` is `build()`, and it is
    /// called once to serialise the produce request and again by
    /// `ProducerBatch.split` → `ProducerBatch#validateAndGetRecordBatch` when the broker
    /// answers `MESSAGE_TOO_LARGE`.
    ///
    /// The returned value is a cheap clone: [`MemoryRecords`] wraps a refcounted
    /// [`bytes::Bytes`], so this is an O(1) refcount bump and copies no record bytes
    /// (CLAUDE.md §14). Nor does `close()` copy them: it freezes the builder's buffer in
    /// place and the batch is a slice of it ([`take_batch_data`](Self::take_batch_data)),
    /// as Java's `builtRecords` is a `duplicate().slice()` of the builder's `ByteBuffer`.
    ///
    /// Panics if the builder has been aborted.
    #[doc(alias = "org.apache.kafka.common.record.internal.MemoryRecordsBuilder#build")]
    pub fn build(&mut self) -> MemoryRecords {
        if self.aborted {
            panic!("Attempting to build an aborted record batch");
        }
        self.close();
        // `close()` always populates `built_records` unless it early-returned because
        // the builder was already closed, in which case the field was populated by the
        // earlier call. Only `reopen_and_rewrite_producer_state` clears it, and it
        // clears `closed` with it — so `closed ⇔ built_records.is_some()` holds at every
        // point, and this `expect` is unreachable. (`take_buffer` clears it too, but it
        // hands the buffer back to the pool, which ends the builder's life: Java's batch
        // is not read after `deallocate` either.)
        //
        // That invariant is worth stating because it is what aligns Rust's
        // [`is_closed`](Self::is_closed) with Java's. Java has no `closed` field: its
        // `org.apache.kafka.common.record.internal.MemoryRecordsBuilder#isClosed` *is*
        // `builtRecords != null`.
        // The deleted `take_built_records` broke the correspondence — it left
        // `closed == true` with `built_records == None` — and the `built_size` shadow
        // field existed precisely to paper over the gap in
        // [`estimated_size_in_bytes`](Self::estimated_size_in_bytes). With the
        // correspondence restored, that accessor collapses back to Java's two-arm form
        // (`MemoryRecordsBuilder#estimatedSizeInBytes`) as a consequence rather than a
        // coincidence. Raised by Critic 50.
        self.built_records.clone().expect("build() called but no records built")
    }

    /// Returns info about the records (max timestamp and shallow offset).
    ///
    /// Corresponds to Java's `MemoryRecordsBuilder.info()`.
    #[doc(alias = "org.apache.kafka.common.record.internal.MemoryRecordsBuilder#info")]
    pub fn info(&self) -> RecordsInfo {
        if self.timestamp_type == TimestampType::LogAppendTime {
            if self.compression.compression_type() != CompressionType::None || self.magic >= RecordBatch::MAGIC_VALUE_V2
            {
                RecordsInfo::new(self.log_append_time, self.last_offset.unwrap_or(-1))
            } else {
                RecordsInfo::new(self.log_append_time, self.base_offset)
            }
        } else if self.max_timestamp == RecordBatch::NO_TIMESTAMP {
            RecordsInfo::new(RecordBatch::NO_TIMESTAMP, -1)
        } else if self.compression.compression_type() != CompressionType::None
            || self.magic >= RecordBatch::MAGIC_VALUE_V2
        {
            RecordsInfo::new(self.max_timestamp, self.last_offset.unwrap_or(-1))
        } else {
            RecordsInfo::new(self.max_timestamp, self.offset_of_max_timestamp)
        }
    }

    /// Returns the number of records appended so far.
    #[doc(alias = "org.apache.kafka.common.record.internal.MemoryRecordsBuilder#numRecords")]
    pub fn num_records(&self) -> i32 {
        self.num_records
    }

    /// Return the sum of the size of the batch header (always uncompressed)
    /// and the records (before compression).
    #[doc(alias = "org.apache.kafka.common.record.internal.MemoryRecordsBuilder#uncompressedBytesWritten")]
    pub fn uncompressed_bytes_written(&self) -> usize {
        self.uncompressed_records_size_in_bytes + self.batch_header_size_in_bytes
    }

    /// Set the producer state.
    ///
    /// Panics if the builder is already closed.
    #[doc(alias = "org.apache.kafka.common.record.internal.MemoryRecordsBuilder#setProducerState")]
    pub fn set_producer_state(
        &mut self,
        producer_id: i64,
        producer_epoch: i16,
        base_sequence: i32,
        is_transactional: bool,
    ) {
        if self.is_closed() {
            panic!("Trying to set producer state of an already closed batch. This indicates a bug on the client.");
        }
        self.producer_id = producer_id;
        self.producer_epoch = producer_epoch;
        self.base_sequence = base_sequence;
        self.is_transactional = is_transactional;
    }

    /// Override the last offset (for compaction).
    ///
    /// Panics if the records have already been built.
    #[doc(alias = "org.apache.kafka.common.record.internal.MemoryRecordsBuilder#overrideLastOffset")]
    pub fn override_last_offset(&mut self, last_offset: i64) {
        if self.closed {
            panic!("Cannot override the last offset after the records have been built");
        }
        self.last_offset = Some(last_offset);
    }

    /// Release resources required for record appends.
    ///
    /// After this method is called, it's only possible to update the RecordBatch header.
    ///
    /// # Translation notes
    ///
    /// Staged records start compressing on the CPU pool here when they are at least
    /// `cpu_pool::MIN_COMPRESSION_JOB_BYTES`, and `close()` takes the result; fewer are left to
    /// `close()`, which compresses them in place on its caller. Over a chunked stream this finishes
    /// the codec's stream, as Java.
    #[doc(alias = "org.apache.kafka.common.record.internal.MemoryRecordsBuilder#closeForRecordAppends")]
    pub fn close_for_record_appends(&mut self) {
        if let Some(pending) = self.close_for_record_appends_deferring_compression()
            && pending
                .staged_size()
                .is_some_and(|staged| staged >= cpu_pool::MIN_COMPRESSION_JOB_BYTES)
        {
            PendingCompression::start_group(vec![pending]);
        }
    }

    /// [`close_for_record_appends`](Self::close_for_record_appends) without starting the
    /// compression of the staged records: returns it, not started, when this call created it,
    /// for the caller to start on the CPU pool with others
    /// ([`PendingCompression::start_group`]) or to leave to `close()`, which then compresses the
    /// records on its caller. `None` when there was nothing to compress or the appends were
    /// already closed.
    pub(crate) fn close_for_record_appends_deferring_compression(&mut self) -> Option<Arc<PendingCompression>> {
        match std::mem::replace(&mut self.append_stream, AppendState::Closed) {
            AppendState::Direct => {
                // Records already written directly into the stream — nothing to copy.
            },
            AppendState::Staged(staged) => {
                // An empty batch is reset by `close()`, so there is nothing to compress.
                let created = if self.num_records > 0 {
                    let buffer = self.lend_buffer();
                    let pending = PendingCompression::new_staged(
                        buffer,
                        staged,
                        self.staging_charge.take(),
                        self.compression.clone(),
                        self.magic,
                        self.header_end(),
                    );
                    self.append_stream = AppendState::Compressing(Arc::clone(&pending));
                    Some(pending)
                } else {
                    None
                };
                // Nothing staged is left here.
                self.staging_charge = None;
                // A staging builder is over a single buffer: there is no chunked stream to close.
                return created;
            },
            AppendState::Compressed(writer) => match writer.finish() {
                Ok(compressed_data) => self.append_compressed(&compressed_data),
                Err(e) => {
                    panic!("Failed to finish compression: {}", e);
                },
            },
            compressing @ AppendState::Compressing(_) => {
                self.append_stream = compressing;
                return None;
            },
            AppendState::Closed => return None,
        }
        // Java closes the append stream, which closes the underlying stream: a no-op for a single
        // buffer, and for a chunked stream it stops appends and releases the unused chunks.
        if let ByteBufferOutputStream::Chunked(stream) = &mut self.buffer_stream {
            stream.close();
        }
        None
    }

    /// The compression of the staged records, once the batch is closed for appends and until
    /// `close()` takes its result. `None` for a batch that stages no records: uncompressed, or
    /// over a chunked stream, compressed as its records are appended.
    pub(crate) fn pending_compression(&self) -> Option<&Arc<PendingCompression>> {
        match &self.append_stream {
            AppendState::Compressing(pending) => Some(pending),
            _ => None,
        }
    }

    /// The size [`estimated_size_in_bytes`](Self::estimated_size_in_bytes) will return once the
    /// batch is closed, when its records have already been compressed: the header plus the
    /// compressed records. `None` while they have not.
    pub(crate) fn compressed_size_in_bytes(&self) -> Option<usize> {
        self.pending_compression()?
            .compressed_size()
            .map(|compressed| self.batch_header_size_in_bytes + compressed)
    }

    /// The end of the batch header's slot in the buffer, where the records start.
    fn header_end(&self) -> usize {
        self.initial_position + self.batch_header_size_in_bytes
    }

    /// Hands the single buffer over to a compression, leaving an empty placeholder until
    /// [`Self::restore_buffer`] puts it back. Only a staging builder, over a single writable
    /// buffer, lends it.
    fn lend_buffer(&mut self) -> BytesMut {
        match &mut self.buffer_stream {
            ByteBufferOutputStream::Single(buffer) => std::mem::take(buffer),
            ByteBufferOutputStream::Frozen(_) | ByteBufferOutputStream::Chunked(_) => {
                unreachable!("a staging builder is over a single writable buffer")
            },
        }
    }

    /// Puts back the buffer a compression took with [`Self::lend_buffer`].
    fn restore_buffer(&mut self, buffer: BytesMut) {
        self.buffer_stream = ByteBufferOutputStream::Single(buffer);
    }

    /// Writes the compressed records after the batch header.
    fn append_compressed(&mut self, compressed_data: &[u8]) {
        match &mut self.buffer_stream {
            ByteBufferOutputStream::Single(buffer) => {
                let header_end = self.initial_position + self.batch_header_size_in_bytes;
                buffer.truncate(header_end);
                buffer.extend_from_slice(compressed_data);
            },
            // The buffer is frozen only by `close()`, which closes the appends first,
            // so the append stream is `Closed` by then.
            ByteBufferOutputStream::Frozen(_) => {
                panic!("Compressed appends finished on a closed MemoryRecordsBuilder");
            },
            ByteBufferOutputStream::Chunked(stream) => {
                // Java writes the compressor's output into the chunked stream, which
                // throws once the attached chunks are full (growth is KAFKA-20579); the
                // producer rejects compression with the incremental strategy.
                if let Err(e) = stream.write_with_bytes(compressed_data) {
                    panic!("Failed to finish compression: {}", e);
                }
            },
        }
    }

    /// `close()`'s part of closing the appends: finishes the compression of the records into the
    /// buffer after the header. Staged records not handed to the pool yet are compressed here;
    /// the buffer the pool has is taken back from it, waiting for at most the compression of this
    /// batch.
    fn finish_record_appends(&mut self) {
        let compressed = match std::mem::replace(&mut self.append_stream, AppendState::Closed) {
            AppendState::Staged(staged) if self.num_records > 0 => {
                let buffer = self.lend_buffer();
                PendingCompression::compress_inline(
                    buffer,
                    staged,
                    self.staging_charge.take(),
                    self.compression.clone(),
                    self.magic,
                    self.header_end(),
                )
            },
            AppendState::Compressing(pending) => pending.take(),
            other => {
                self.append_stream = other;
                self.close_for_record_appends();
                return;
            },
        };
        match compressed {
            Ok(buffer) => self.restore_buffer(buffer),
            Err(e) => panic!("Failed to finish compression: {}", e),
        }
    }

    /// Stops the appends without compressing what was staged: the records are being discarded.
    /// A buffer lent to a running compression is waited for and taken back, which takes at most
    /// the compression of this batch, so the pooled buffer can be reset and returned to the pool;
    /// a buffer lost with a failed compression is replaced by an empty one, which the pool
    /// accounts for at the batch's initial capacity all the same.
    fn discard_record_appends(&mut self) {
        match std::mem::replace(&mut self.append_stream, AppendState::Closed) {
            AppendState::Closed => return,
            AppendState::Compressing(pending) => {
                let buffer = pending.cancel().unwrap_or_default();
                self.restore_buffer(buffer);
            },
            AppendState::Direct | AppendState::Compressed(_) => {},
            AppendState::Staged(staged) => {
                drop(staged);
                self.staging_charge = None;
            },
        }
        // As `close_for_record_appends`: a chunked stream stops appends and releases its chunks.
        if let ByteBufferOutputStream::Chunked(stream) = &mut self.buffer_stream {
            stream.close();
        }
    }

    /// Abort the builder, releasing resources and resetting the buffer position.
    ///
    /// # Translation notes
    ///
    /// Records not compressed yet are dropped, staged or in the codec's stream, where Java
    /// finishes the codec's stream before resetting the buffer.
    #[doc(alias = "org.apache.kafka.common.record.internal.MemoryRecordsBuilder#abort")]
    pub fn abort(&mut self) {
        self.discard_record_appends();
        self.reset_buffer_to_initial_position();
        self.aborted = true;
    }

    /// Java's `buffer().position(initialPosition)`: discard everything written after the start
    /// of the batch.
    fn reset_buffer_to_initial_position(&mut self) {
        let initial_position = self.initial_position;
        // A closed builder's buffer is frozen and `built_records` still views it, so thawing it
        // would copy the whole batch only to truncate the copy. Shortening the builder's own
        // view moves its position as Java's does and leaves the other views unchanged.
        if let ByteBufferOutputStream::Frozen(frozen) = &mut self.buffer_stream {
            frozen.truncate(initial_position);
            return;
        }
        self.with_written_buffer(|buffer| buffer.truncate(initial_position));
    }

    /// Runs `f` on the written bytes as one contiguous, mutable buffer (Java's `bufferStream.buffer()`
    /// written to in place): the builder's own buffer for a single-buffer stream, thawed first if
    /// a previous `close()` froze it, the flattened buffer for a chunked one. Only called once the
    /// builder is closed for appends.
    fn with_written_buffer<R>(&mut self, f: impl FnOnce(&mut BytesMut) -> R) -> R {
        self.buffer_stream.thaw();
        match &mut self.buffer_stream {
            ByteBufferOutputStream::Single(buffer) => f(buffer),
            ByteBufferOutputStream::Frozen(_) => unreachable!("thawed just above"),
            // A builder's chunked stream is closed by `close_for_record_appends` and deallocated
            // only when its batch completes, after the builder's last use; any other state is a
            // bug in the caller (Java's `IllegalStateException`).
            ByteBufferOutputStream::Chunked(stream) => match stream.rewrite_buffer(f) {
                Ok(result) => result,
                Err(e) => panic!("{}", e.message()),
            },
        }
    }

    /// Reopen a closed (but not aborted) batch for rewriting producer state.
    #[doc(alias = "org.apache.kafka.common.record.internal.MemoryRecordsBuilder#reopenAndRewriteProducerState")]
    pub fn reopen_and_rewrite_producer_state(
        &mut self,
        producer_id: i64,
        producer_epoch: i16,
        base_sequence: i32,
        is_transactional: bool,
    ) {
        if self.aborted {
            panic!("Should not reopen a batch which is already aborted.");
        }
        // Drop the builder's own view before thawing, so that a buffer no other view holds (the
        // batch's produce request has been dropped, as it has when the response that reopens it
        // is handled) is made writable in place rather than copied.
        self.built_records = None;
        self.buffer_stream.thaw();
        self.closed = false;
        self.producer_id = producer_id;
        self.producer_epoch = producer_epoch;
        self.base_sequence = base_sequence;
        self.is_transactional = is_transactional;
    }

    /// Close the builder and finalize the batch.
    ///
    /// Panics if the builder has been aborted.
    #[doc(alias = "org.apache.kafka.common.record.internal.MemoryRecordsBuilder#close")]
    pub fn close(&mut self) {
        if self.aborted {
            panic!("Cannot close MemoryRecordsBuilder as it has already been aborted");
        }

        if self.closed {
            return;
        }

        self.validate_producer_state();

        self.finish_record_appends();

        if self.num_records == 0 {
            self.reset_buffer_to_initial_position();
            self.built_records = Some(MemoryRecords::empty());
        } else if self.magic > RecordBatch::MAGIC_VALUE_V1 {
            let written_compressed = self.write_default_batch_header();
            self.actual_compression_ratio = written_compressed as f32 / self.uncompressed_records_size_in_bytes as f32;

            let batch_data = self.take_batch_data();
            self.built_records = Some(MemoryRecords::new(batch_data));
        } else {
            // Legacy format not supported
            let batch_data = self.take_batch_data();
            self.built_records = Some(MemoryRecords::new(batch_data));
        }
        self.closed = true;
    }

    /// Extract the finalized batch bytes as a refcounted [`bytes::Bytes`].
    ///
    /// Java's `close()` leaves the batch where it was written and sets `builtRecords` to
    /// `buffer.duplicate().slice()`: a second view of the same `ByteBuffer`, positioned at
    /// `initialPosition`. This is the same thing: the single buffer is frozen in place (an O(1)
    /// `BytesMut` → `Bytes` conversion that keeps the allocation) and the batch is an O(1) slice
    /// of it, so finalisation copies no record bytes (CLAUDE.md §14). The frozen buffer stays in
    /// the stream for `take_buffer` to return to the pool and for
    /// `reopen_and_rewrite_producer_state` to thaw.
    ///
    /// A chunked stream (KIP-1332) made one copy when it flattened its chunks and caches the
    /// result as a `Bytes`, so its batch is an O(1) slice of that buffer too.
    fn take_batch_data(&mut self) -> Bytes {
        if let ByteBufferOutputStream::Single(buffer) = &mut self.buffer_stream {
            self.buffer_stream = ByteBufferOutputStream::Frozen(std::mem::take(buffer).freeze());
        }
        match &mut self.buffer_stream {
            ByteBufferOutputStream::Frozen(frozen) => frozen.slice(self.initial_position..),
            ByteBufferOutputStream::Single(_) => unreachable!("frozen just above"),
            ByteBufferOutputStream::Chunked(stream) => match stream.buffer() {
                Ok(flattened) => flattened.slice(self.initial_position..),
                // See `with_written_buffer`.
                Err(e) => panic!("{}", e.message()),
            },
        }
    }

    #[doc(alias = "org.apache.kafka.common.record.internal.MemoryRecordsBuilder#validateProducerState")]
    fn validate_producer_state(&self) {
        if self.is_transactional && self.producer_id == RecordBatch::NO_PRODUCER_ID {
            panic!("Cannot write transactional messages without a valid producer ID");
        }

        if self.producer_id != RecordBatch::NO_PRODUCER_ID {
            if self.producer_epoch == RecordBatch::NO_PRODUCER_EPOCH {
                panic!("Invalid negative producer epoch");
            }

            if self.base_sequence < 0 && !self.is_control_batch {
                panic!("Invalid negative sequence number used");
            }

            if self.magic < RecordBatch::MAGIC_VALUE_V2 {
                panic!("Idempotent messages are not supported for magic {}", self.magic);
            }
        }
    }

    /// Write the header to the default batch and return the number of
    /// compressed bytes written (excluding the header).
    #[doc(alias = "org.apache.kafka.common.record.internal.MemoryRecordsBuilder#writeDefaultBatchHeader")]
    fn write_default_batch_header(&mut self) -> usize {
        self.ensure_open_for_record_batch_write();
        let offset_delta = (self.last_offset.unwrap() - self.base_offset) as i32;

        let max_timestamp = if self.timestamp_type == TimestampType::LogAppendTime {
            self.log_append_time
        } else {
            self.max_timestamp
        };

        // Compute has_delete_horizon before borrowing the buffer stream mutably
        let has_delete_horizon = self.has_delete_horizon_ms();
        let initial_position = self.initial_position;
        let base_offset = self.base_offset;
        let magic = self.magic;
        let compression_type = self.compression.compression_type();
        let timestamp_type = self.timestamp_type;
        let base_timestamp = self.base_timestamp.unwrap_or(RecordBatch::NO_TIMESTAMP);
        let producer_id = self.producer_id;
        let producer_epoch = self.producer_epoch;
        let base_sequence = self.base_sequence;
        let is_transactional = self.is_transactional;
        let is_control_batch = self.is_control_batch;
        let partition_leader_epoch = self.partition_leader_epoch;
        let num_records = self.num_records;

        self.with_written_buffer(|buffer| {
            let size = buffer.len() - initial_position;
            DefaultRecordBatch::write_header_at(
                buffer,
                initial_position,
                base_offset,
                offset_delta,
                size,
                magic,
                compression_type,
                timestamp_type,
                base_timestamp,
                max_timestamp,
                producer_id,
                producer_epoch,
                base_sequence,
                is_transactional,
                is_control_batch,
                has_delete_horizon,
                partition_leader_epoch,
                num_records,
            );
            size - RecordBatch::RECORD_BATCH_OVERHEAD
        })
    }

    /// Append a new record at the given offset.
    #[doc(alias = "org.apache.kafka.common.record.internal.MemoryRecordsBuilder#append")]
    fn append_with_offset_internal(
        &mut self,
        offset: i64,
        is_control_record: bool,
        timestamp: i64,
        key: Option<&[u8]>,
        value: Option<&[u8]>,
        headers: &[RecordHeader],
    ) {
        if is_control_record != self.is_control_batch {
            panic!("Control records can only be appended to control batches");
        }

        if let Some(last) = self.last_offset
            && offset <= last
        {
            panic!(
                "Illegal offset {} following previous offset {} (Offsets must increase monotonically).",
                offset, last
            );
        }

        if timestamp < 0 && timestamp != RecordBatch::NO_TIMESTAMP {
            panic!("Invalid negative timestamp {}", timestamp);
        }

        if self.magic < RecordBatch::MAGIC_VALUE_V2 && !headers.is_empty() {
            panic!("Magic v{} does not support record headers", self.magic);
        }

        if self.base_timestamp.is_none() {
            self.base_timestamp = Some(timestamp);
        }

        if self.magic > RecordBatch::MAGIC_VALUE_V1 {
            self.append_default_record(offset, timestamp, key, value, headers);
        } else {
            // Legacy format not supported in producer path
            panic!("Legacy record format (magic {}) not supported", self.magic);
        }
    }

    /// Append a new record at the given offset.
    ///
    /// # Arguments
    /// * `offset` - The absolute offset of the record in the log buffer
    /// * `timestamp` - The record timestamp
    /// * `key` - The record key
    /// * `value` - The record value
    /// * `headers` - The record headers if there are any
    #[doc(alias = "org.apache.kafka.common.record.internal.MemoryRecordsBuilder#appendWithOffset")]
    pub fn append_with_offset(
        &mut self,
        offset: i64,
        timestamp: i64,
        key: Option<&[u8]>,
        value: Option<&[u8]>,
        headers: &[RecordHeader],
    ) {
        self.append_with_offset_internal(offset, false, timestamp, key, value, headers);
    }

    /// Append a new record at the given offset with byte slices.
    #[doc(alias = "org.apache.kafka.common.record.internal.MemoryRecordsBuilder#append")]
    pub fn append_with_offset_bytes(&mut self, offset: i64, timestamp: i64, key: Option<&[u8]>, value: Option<&[u8]>) {
        self.append_with_offset(offset, timestamp, key, value, RecordBatch::EMPTY_HEADERS);
    }

    /// Append a new record at the given offset using a `SimpleRecord`.
    #[doc(alias = "org.apache.kafka.common.record.internal.MemoryRecordsBuilder#append")]
    pub fn append_with_offset_simple(&mut self, offset: i64, record: &SimpleRecord) {
        self.append_with_offset(offset, record.timestamp(), record.key(), record.value(), record.headers());
    }

    /// Append a new record at the next sequential offset.
    #[doc(alias = "org.apache.kafka.common.record.internal.MemoryRecordsBuilder#append")]
    pub fn append(&mut self, timestamp: i64, key: Option<&[u8]>, value: Option<&[u8]>, headers: &[RecordHeader]) {
        let offset = self.next_sequential_offset();
        self.append_with_offset(offset, timestamp, key, value, headers);
    }

    /// Append a new record at the next sequential offset with just key and value.
    pub fn append_kv(&mut self, timestamp: i64, key: Option<&[u8]>, value: Option<&[u8]>) {
        self.append(timestamp, key, value, RecordBatch::EMPTY_HEADERS);
    }

    /// Append a `SimpleRecord` at the next sequential offset.
    pub fn append_simple(&mut self, record: &SimpleRecord) {
        let offset = self.next_sequential_offset();
        self.append_with_offset_simple(offset, record);
    }

    /// Append a record implementing the Record trait.
    pub fn append_record(&mut self, record: &dyn crate::common::record::internal::Record) {
        self.append_with_offset_internal(
            record.offset(),
            self.is_control_batch,
            record.timestamp(),
            record.key(),
            record.value(),
            record.headers(),
        );
    }

    /// Append a control record at the next sequential offset.
    ///
    /// Corresponds to Java's `MemoryRecordsBuilder.appendControlRecord`.
    pub(crate) fn append_control_record(
        &mut self,
        timestamp: i64,
        control_type: ControlRecordType,
        value: &[u8],
    ) -> Result<(), Error> {
        // Java performs this check inside the shared `appendWithOffset` (as
        // `isControlRecord != isControlBatch`). Because a control record always
        // sets `isControlRecord = true`, the check reduces to `!isControlBatch`
        // here. The Rust `append_with_offset_internal` treats the mismatch as an
        // unrecoverable precondition (`panic!`) on the normal record path, so we
        // surface the recoverable case as an `Error` before delegating (CLAUDE.md
        // §12.2) — the message matches Java's exactly.
        if !self.is_control_batch {
            return Err(Error::local_illegal_argument(
                "Control records can only be appended to control batches",
            ));
        }
        let key = control_type.record_key()?;
        let offset = self.next_sequential_offset();
        self.append_with_offset_internal(
            offset,
            true,
            timestamp,
            Some(key.as_slice()),
            Some(value),
            RecordBatch::EMPTY_HEADERS,
        );
        Ok(())
    }

    /// Append an end transaction marker (`COMMIT`/`ABORT`) at the next
    /// sequential offset.
    ///
    /// Corresponds to Java's `MemoryRecordsBuilder.appendEndTxnMarker`.
    pub(crate) fn append_end_txn_marker(&mut self, timestamp: i64, marker: &EndTransactionMarker) -> Result<(), Error> {
        if self.producer_id == RecordBatch::NO_PRODUCER_ID {
            return Err(Error::local_illegal_argument(
                "End transaction marker requires a valid producerId",
            ));
        }
        if !self.is_transactional {
            return Err(Error::local_illegal_argument(
                "End transaction marker depends on batch transactional flag being enabled",
            ));
        }
        let value = marker.serialize_value();
        self.append_control_record(timestamp, marker.control_type(), value)
    }

    /// Append a record without offset/magic validation (for testing).
    #[doc(alias = "org.apache.kafka.common.record.internal.MemoryRecordsBuilder#appendUncheckedWithOffset")]
    pub fn append_unchecked_with_offset(&mut self, offset: i64, record: &SimpleRecord) -> io::Result<()> {
        if self.magic >= RecordBatch::MAGIC_VALUE_V2 {
            let offset_delta = (offset - self.base_offset) as i32;
            let timestamp = record.timestamp();
            if self.base_timestamp.is_none() {
                self.base_timestamp = Some(timestamp);
            }

            let size_in_bytes = self.write_record(
                offset_delta,
                timestamp - self.base_timestamp.unwrap(),
                record.key(),
                record.value(),
                record.headers(),
            )?;
            self.record_written(offset, timestamp, size_in_bytes);
        }
        Ok(())
    }

    /// Internal method to append a default (v2) record.
    #[doc(alias = "org.apache.kafka.common.record.internal.MemoryRecordsBuilder#appendDefaultRecord")]
    fn append_default_record(
        &mut self,
        offset: i64,
        timestamp: i64,
        key: Option<&[u8]>,
        value: Option<&[u8]>,
        headers: &[RecordHeader],
    ) {
        self.ensure_open_for_record_append();
        let offset_delta = (offset - self.base_offset) as i32;
        let timestamp_delta = timestamp - self.base_timestamp.unwrap();
        let size_in_bytes = self
            .write_record(offset_delta, timestamp_delta, key, value, headers)
            .expect("I/O error when writing to the append stream, closing");
        self.record_written(offset, timestamp, size_in_bytes);
    }

    /// Write a record to the append stream and return the size in bytes.
    fn write_record(
        &mut self,
        offset_delta: i32,
        timestamp_delta: i64,
        key: Option<&[u8]>,
        value: Option<&[u8]>,
        headers: &[RecordHeader],
    ) -> io::Result<usize> {
        match &mut self.append_stream {
            AppendState::Direct => {
                let size = match &mut self.buffer_stream {
                    // `BytesMut` has no `io::Write` of its own; `BufMut::writer` adapts it
                    // without copying (each `write` is an `extend_from_slice`).
                    ByteBufferOutputStream::Single(buffer) => DefaultRecord::write_to(
                        &mut buffer.writer(),
                        offset_delta,
                        timestamp_delta,
                        key,
                        value,
                        headers,
                    )?,
                    // Appends are closed before the buffer is frozen (see `close`).
                    ByteBufferOutputStream::Frozen(_) => {
                        panic!("Tried to append a record, but MemoryRecordsBuilder is closed for record appends");
                    },
                    ByteBufferOutputStream::Chunked(stream) => {
                        DefaultRecord::write_to(stream, offset_delta, timestamp_delta, key, value, headers)?
                    },
                };
                Ok(size as usize)
            },
            AppendState::Staged(staged) => {
                let size = DefaultRecord::write_to(staged, offset_delta, timestamp_delta, key, value, headers)?;
                Ok(size as usize)
            },
            AppendState::Compressed(writer) => {
                let size = DefaultRecord::write_to(writer, offset_delta, timestamp_delta, key, value, headers)?;
                Ok(size as usize)
            },
            AppendState::Compressing(_) | AppendState::Closed => {
                panic!("Tried to append a record, but MemoryRecordsBuilder is closed for record appends");
            },
        }
    }

    /// Track that a record was written.
    #[doc(alias = "org.apache.kafka.common.record.internal.MemoryRecordsBuilder#recordWritten")]
    fn record_written(&mut self, offset: i64, timestamp: i64, size: usize) {
        if self.num_records == i32::MAX {
            panic!("Maximum number of records per batch exceeded, max records: {}", i32::MAX);
        }
        if offset - self.base_offset > i32::MAX as i64 {
            panic!(
                "Maximum offset delta exceeded, base offset: {}, last offset: {}",
                self.base_offset, offset
            );
        }

        self.num_records += 1;
        self.uncompressed_records_size_in_bytes += size;
        self.last_offset = Some(offset);

        if self.magic > RecordBatch::MAGIC_VALUE_V0 && timestamp > self.max_timestamp {
            self.max_timestamp = timestamp;
            self.offset_of_max_timestamp = offset;
        }
    }

    #[doc(alias = "org.apache.kafka.common.record.internal.MemoryRecordsBuilder#ensureOpenForRecordAppend")]
    fn ensure_open_for_record_append(&self) {
        if self.is_closed_for_record_appends() {
            panic!("Tried to append a record, but MemoryRecordsBuilder is closed for record appends");
        }
    }

    #[doc(alias = "org.apache.kafka.common.record.internal.MemoryRecordsBuilder#ensureOpenForRecordBatchWrite")]
    fn ensure_open_for_record_batch_write(&self) {
        if self.is_closed() {
            panic!("Tried to write record batch header, but MemoryRecordsBuilder is closed");
        }
        if self.aborted {
            panic!("Tried to write record batch header, but MemoryRecordsBuilder is aborted");
        }
    }

    /// Get an estimate of the number of bytes written.
    #[doc(alias = "org.apache.kafka.common.record.internal.MemoryRecordsBuilder#estimatedBytesWritten")]
    fn estimated_bytes_written(&self) -> usize {
        self.estimated_bytes_written_with_uncompressed_size(self.uncompressed_records_size_in_bytes)
    }

    /// Returns the projected number of bytes the builder would write for the given uncompressed
    /// record bytes: exact for uncompressed, a ratio-aware estimate for compressed.
    #[doc(alias = "org.apache.kafka.common.record.internal.MemoryRecordsBuilder#estimatedBytesWritten")]
    fn estimated_bytes_written_with_uncompressed_size(&self, uncompressed_size: usize) -> usize {
        if self.compression.compression_type() == CompressionType::None {
            self.batch_header_size_in_bytes + uncompressed_size
        } else {
            self.batch_header_size_in_bytes
                + (uncompressed_size as f32 * self.estimated_compression_ratio * COMPRESSION_RATE_ESTIMATION_FACTOR)
                    as usize
        }
    }

    /// Projected value of [`estimated_bytes_written`](Self::estimated_bytes_written) after
    /// appending one more record with the given fields, using the record's worst-case
    /// (upper-bound) per-record size. Used by the incremental strategy to size mid-batch chunk
    /// extensions.
    #[doc(alias = "org.apache.kafka.common.record.internal.MemoryRecordsBuilder#estimatedBytesWrittenAfter")]
    pub(crate) fn estimated_bytes_written_after(
        &self,
        key: Option<&[u8]>,
        value: Option<&[u8]>,
        headers: &[RecordHeader],
    ) -> usize {
        let record_size = if self.magic < RecordBatch::MAGIC_VALUE_V2 {
            // `Records.LOG_OVERHEAD + LegacyRecord.recordSize(magic, key, value)`. `LegacyRecord`
            // is not translated (this builder rejects legacy appends), so its
            // `recordOverhead(magic) + keySize + valueSize` is spelled out: the overhead is
            // `RECORD_OVERHEAD_V0` = 14 (crc 4, magic 1, attributes 1, key and value sizes 4 + 4)
            // for magic 0, and `RECORD_OVERHEAD_V1` = 22 (plus an 8-byte timestamp) for magic 1.
            let record_overhead = if self.magic == RecordBatch::MAGIC_VALUE_V0 {
                14
            } else {
                22
            };
            AbstractRecords::LOG_OVERHEAD + record_overhead + key.map_or(0, <[u8]>::len) + value.map_or(0, <[u8]>::len)
        } else {
            DefaultRecord::record_size_upper_bound(key, value, headers) as usize
        };
        self.estimated_bytes_written_with_uncompressed_size(self.uncompressed_records_size_in_bytes + record_size)
    }

    /// Set the estimated compression ratio.
    #[doc(alias = "org.apache.kafka.common.record.internal.MemoryRecordsBuilder#setEstimatedCompressionRatio")]
    pub fn set_estimated_compression_ratio(&mut self, ratio: f32) {
        self.estimated_compression_ratio = ratio;
    }

    /// Charges the records this builder stages to `charge`, which reserves more in steps as they
    /// grow, until they are compressed or discarded. A builder that stages nothing (no
    /// compression, or a chunked stream) drops the charge, releasing what it holds.
    ///
    /// Rust-only: Java's codec stream compresses each record into the batch's pooled buffer as it
    /// is appended, so it has nothing staged to charge.
    pub(crate) fn set_staging_charge(&mut self, charge: StagingCharge) {
        if let AppendState::Staged(staged) = &mut self.append_stream {
            debug_assert!(staged.is_empty(), "the charge is set before the first record");
            // The staging buffer's capacity never exceeds what is charged (`reserve_staging` grows
            // it to the charge, never past it): its initial capacity is what the charge holds.
            *staged = Vec::with_capacity(charge.reserved());
            self.staging_charge = Some(charge);
        }
    }

    /// Makes the staging charge cover the record with the given fields, reserving one more step
    /// when the staged bytes would cross a step boundary, and grows the staging buffer to exactly
    /// the charge. Call before appending the record.
    ///
    /// # Returns
    ///
    /// Whether the charge covers the record: `true` when nothing is charged (no budget set, or
    /// nothing staged), `false` when the budget has no room for another step.
    #[inline]
    pub(crate) fn reserve_staging(
        &mut self,
        key: Option<&[u8]>,
        value: Option<&[u8]>,
        headers: &[RecordHeader],
    ) -> bool {
        let (Some(charge), AppendState::Staged(staged)) = (&mut self.staging_charge, &mut self.append_stream) else {
            return true;
        };
        let record_size = DefaultRecord::record_size_upper_bound(key, value, headers) as usize;
        if !charge.cover(staged.len() + record_size) {
            return false;
        }
        // Invariant: the staging buffer's capacity never exceeds what is charged. A covered record
        // fits in the charge, so growing the buffer to exactly the charge here means its write
        // never grows it by doubling past the charge. The one exception is the first record of a
        // batch with no room for its step, appended uncovered (`ProducerBatch::try_append`),
        // after which the batch takes no more records.
        if staged.capacity() < charge.reserved() {
            staged.reserve_exact(charge.reserved() - staged.len());
        }
        true
    }

    /// The bytes the staging charge holds, `None` without one.
    #[cfg(test)]
    pub(crate) fn staging_reserved(&self) -> Option<usize> {
        self.staging_charge.as_ref().map(StagingCharge::reserved)
    }

    /// The staging buffer's length and capacity, `None` when nothing is staged.
    #[cfg(test)]
    pub(crate) fn staged(&self) -> Option<(usize, usize)> {
        match &self.append_stream {
            AppendState::Staged(staged) => Some((staged.len(), staged.capacity())),
            _ => None,
        }
    }

    /// Check if we have room for a new record containing the given key/value pair.
    ///
    /// If no records have been appended, then this returns true.
    #[doc(alias = "org.apache.kafka.common.record.internal.MemoryRecordsBuilder#hasRoomFor")]
    // `inline(always)`: on the producer's per-record path, and called from two places since
    // KIP-1332 (the plain append and the chunked extension check), so fat LTO otherwise keeps it
    // out of line (Critic 98 P1, measured in a production build).
    #[inline(always)]
    pub fn has_room_for(
        &self,
        timestamp: i64,
        key: Option<&[u8]>,
        value: Option<&[u8]>,
        headers: &[RecordHeader],
    ) -> bool {
        if self.is_full() {
            return false;
        }

        // We always allow at least one record to be appended
        if self.num_records == 0 {
            return true;
        }

        let record_size = if self.magic < RecordBatch::MAGIC_VALUE_V2 {
            // Legacy not supported, but provide a reasonable estimate
            0
        } else {
            let next_offset_delta = match self.last_offset {
                None => 0,
                Some(last) => (last - self.base_offset + 1) as i32,
            };
            let timestamp_delta = match self.base_timestamp {
                None => 0i64,
                Some(base) => timestamp - base,
            };
            DefaultRecord::do_size_in_bytes_with_key_value(next_offset_delta, timestamp_delta, key, value, headers)
                as usize
        };

        // Be conservative and not take compression of the new record into consideration.
        self.write_limit >= self.estimated_bytes_written() + record_size
    }

    /// Check if we have room for a given number of bytes.
    pub fn has_room_for_estimated(&self, estimated_records_size: usize) -> bool {
        if self.is_full() {
            return false;
        }
        self.write_limit >= self.estimated_bytes_written() + estimated_records_size
    }

    /// Returns the maximum number of bytes that can be written for records.
    #[doc(alias = "org.apache.kafka.common.record.internal.MemoryRecordsBuilder#maxAllowedBytes")]
    pub fn max_allowed_bytes(&self) -> usize {
        self.write_limit.saturating_sub(self.batch_header_size_in_bytes)
    }

    /// Returns whether the builder has been closed (records have been built).
    #[doc(alias = "org.apache.kafka.common.record.internal.MemoryRecordsBuilder#isClosed")]
    pub fn is_closed(&self) -> bool {
        self.closed
    }

    /// Returns whether the batch is full.
    #[doc(alias = "org.apache.kafka.common.record.internal.MemoryRecordsBuilder#isFull")]
    pub fn is_full(&self) -> bool {
        self.is_closed_for_record_appends()
            || (self.num_records > 0 && self.write_limit <= self.estimated_bytes_written())
    }

    /// Whether the appends are closed: Java's `appendStream == CLOSED_STREAM`.
    fn is_closed_for_record_appends(&self) -> bool {
        matches!(self.append_stream, AppendState::Compressing(_) | AppendState::Closed)
    }

    /// Get an estimate of the number of bytes written to the underlying buffer.
    ///
    /// The returned value is exactly correct if the record set is not compressed
    /// or if the builder has been closed.
    #[doc(alias = "org.apache.kafka.common.record.internal.MemoryRecordsBuilder#estimatedSizeInBytes")]
    pub fn estimated_size_in_bytes(&self) -> usize {
        if let Some(records) = &self.built_records {
            records.size_in_bytes()
        } else {
            self.estimated_bytes_written()
        }
    }

    /// Returns the magic version.
    #[doc(alias = "org.apache.kafka.common.record.internal.MemoryRecordsBuilder#magic")]
    pub fn magic(&self) -> i8 {
        self.magic
    }

    #[doc(alias = "org.apache.kafka.common.record.internal.MemoryRecordsBuilder#nextSequentialOffset")]
    fn next_sequential_offset(&self) -> i64 {
        match self.last_offset {
            None => self.base_offset,
            Some(last) => last + 1,
        }
    }

    /// Returns the producer ID.
    #[doc(alias = "org.apache.kafka.common.record.internal.MemoryRecordsBuilder#producerId")]
    pub fn producer_id(&self) -> i64 {
        self.producer_id
    }

    /// Returns the producer epoch.
    #[doc(alias = "org.apache.kafka.common.record.internal.MemoryRecordsBuilder#producerEpoch")]
    pub fn producer_epoch(&self) -> i16 {
        self.producer_epoch
    }

    /// Returns the base sequence.
    #[doc(alias = "org.apache.kafka.common.record.internal.MemoryRecordsBuilder#baseSequence")]
    pub fn base_sequence(&self) -> i32 {
        self.base_sequence
    }
}

impl Drop for MemoryRecordsBuilder {
    fn drop(&mut self) {
        // Ensure resources are released
        if !self.aborted && !self.closed {
            // Release the append resources without compressing records nobody will read, and
            // don't panic in Drop.
            let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                if let AppendState::Compressing(pending) = &self.append_stream {
                    // Nobody needs the buffer back: do not wait for a running compression.
                    pending.abandon();
                    self.append_stream = AppendState::Closed;
                } else {
                    self.discard_record_appends();
                }
            }));
        }
    }
}

/// Information about records in a batch (max timestamp and shallow offset).
///
/// Corresponds to Java's `MemoryRecordsBuilder.RecordsInfo`.
#[derive(Clone, Debug)]
#[doc(alias = "org.apache.kafka.common.record.internal.MemoryRecordsBuilder$RecordsInfo")]
pub struct RecordsInfo {
    /// The maximum timestamp in the batch.
    pub(crate) max_timestamp: i64,
    /// The shallow offset of the record with the maximum timestamp.
    pub(crate) shallow_offset_of_max_timestamp: i64,
}

impl RecordsInfo {
    /// Create a new `RecordsInfo`.
    #[doc(alias = "org.apache.kafka.common.record.internal.MemoryRecordsBuilder$RecordsInfo#RecordsInfo")]
    pub fn new(max_timestamp: i64, shallow_offset_of_max_timestamp: i64) -> Self {
        Self { max_timestamp, shallow_offset_of_max_timestamp }
    }

    /// The maximum timestamp in the batch. Java's public `RecordsInfo.maxTimestamp`.
    pub fn max_timestamp(&self) -> i64 {
        self.max_timestamp
    }

    /// The shallow offset of the record with the maximum timestamp. Java's public
    /// `RecordsInfo.shallowOffsetOfMaxTimestamp`.
    pub fn shallow_offset_of_max_timestamp(&self) -> i64 {
        self.shallow_offset_of_max_timestamp
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::common::record::internal::Record;

    /// All compression types to test with, each only for magic v2: those the
    /// build enables.
    fn all_compressions() -> Vec<Compression> {
        [
            Compression::none().build(),
            Compression::gzip().build(),
            Compression::snappy().build(),
            Compression::lz4().build(),
            Compression::zstd().build(),
        ]
        .into_iter()
        .filter(|compression| Compression::is_enabled(compression.compression_type()))
        .collect()
    }

    /// Corresponds to Java's `MemoryRecordsBuilderTest.testWriteEmptyRecordSet`.
    #[test]
    #[doc(alias = "org.apache.kafka.common.record.internal.MemoryRecordsBuilderTest#testWriteEmptyRecordSet")]
    fn test_write_empty_record_set() {
        for compression in all_compressions() {
            let mut builder = MemoryRecordsBuilder::with_default(
                BytesMut::with_capacity(128),
                0,
                RecordBatch::MAGIC_VALUE_V2,
                compression.clone(),
                TimestampType::CreateTime,
                0,
                0,
                RecordBatch::NO_PRODUCER_ID,
                RecordBatch::NO_PRODUCER_EPOCH,
                RecordBatch::NO_SEQUENCE,
                false,
                false,
                RecordBatch::NO_PARTITION_LEADER_EPOCH,
                128,
            );

            let records = builder.build();
            assert_eq!(
                0,
                records.size_in_bytes(),
                "Failed for compression {:?}",
                compression.compression_type()
            );
        }
    }

    /// Corresponds to Java's `MemoryRecordsBuilderTest.testWriteTransactionalRecordSet`.
    #[test]
    #[doc(alias = "org.apache.kafka.common.record.internal.MemoryRecordsBuilderTest#testWriteTransactionalRecordSet")]
    fn test_write_transactional_record_set() {
        let pid = 9809_i64;
        let epoch = 15_i16;
        let sequence = 2342_i32;

        for compression in all_compressions() {
            let mut builder = MemoryRecordsBuilder::with_default(
                BytesMut::with_capacity(128),
                0,
                RecordBatch::MAGIC_VALUE_V2,
                compression.clone(),
                TimestampType::CreateTime,
                0,
                0,
                pid,
                epoch,
                sequence,
                true,
                false,
                RecordBatch::NO_PARTITION_LEADER_EPOCH,
                128,
            );
            builder.append_kv(1_700_000_000_000, Some(b"foo"), Some(b"bar"));
            let records = builder.build();

            let batches: Vec<_> = records.batches().collect();
            assert_eq!(1, batches.len());
            assert!(batches[0].is_transactional());
        }
    }

    /// Corresponds to Java's `MemoryRecordsBuilderTest.testWriteTransactionalWithInvalidPID`.
    #[test]
    #[doc(
        alias = "org.apache.kafka.common.record.internal.MemoryRecordsBuilderTest#testWriteTransactionalWithInvalidPID"
    )]
    fn test_write_transactional_with_invalid_pid() {
        let pid = RecordBatch::NO_PRODUCER_ID;
        let epoch = 15_i16;
        let sequence = 2342_i32;

        for compression in all_compressions() {
            let mut builder = MemoryRecordsBuilder::with_default(
                BytesMut::with_capacity(128),
                0,
                RecordBatch::MAGIC_VALUE_V2,
                compression.clone(),
                TimestampType::CreateTime,
                0,
                0,
                pid,
                epoch,
                sequence,
                true,
                false,
                RecordBatch::NO_PARTITION_LEADER_EPOCH,
                128,
            );
            let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                builder.close();
            }));
            assert!(
                result.is_err(),
                "Should have panicked for compression {:?}",
                compression.compression_type()
            );
        }
    }

    /// Corresponds to Java's `MemoryRecordsBuilderTest.testWriteIdempotentWithInvalidEpoch`.
    #[test]
    #[doc(
        alias = "org.apache.kafka.common.record.internal.MemoryRecordsBuilderTest#testWriteIdempotentWithInvalidEpoch"
    )]
    fn test_write_idempotent_with_invalid_epoch() {
        let pid = 9809_i64;
        let epoch = RecordBatch::NO_PRODUCER_EPOCH;
        let sequence = 2342_i32;

        for compression in all_compressions() {
            let mut builder = MemoryRecordsBuilder::with_default(
                BytesMut::with_capacity(128),
                0,
                RecordBatch::MAGIC_VALUE_V2,
                compression.clone(),
                TimestampType::CreateTime,
                0,
                0,
                pid,
                epoch,
                sequence,
                true,
                false,
                RecordBatch::NO_PARTITION_LEADER_EPOCH,
                128,
            );
            let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                builder.close();
            }));
            assert!(
                result.is_err(),
                "Should have panicked for compression {:?}",
                compression.compression_type()
            );
        }
    }

    /// Corresponds to Java's `MemoryRecordsBuilderTest.testWriteIdempotentWithInvalidBaseSequence`.
    #[test]
    #[doc(
        alias = "org.apache.kafka.common.record.internal.MemoryRecordsBuilderTest#testWriteIdempotentWithInvalidBaseSequence"
    )]
    fn test_write_idempotent_with_invalid_base_sequence() {
        let pid = 9809_i64;
        let epoch = 15_i16;
        let sequence = RecordBatch::NO_SEQUENCE;

        for compression in all_compressions() {
            let mut builder = MemoryRecordsBuilder::with_default(
                BytesMut::with_capacity(128),
                0,
                RecordBatch::MAGIC_VALUE_V2,
                compression.clone(),
                TimestampType::CreateTime,
                0,
                0,
                pid,
                epoch,
                sequence,
                true,
                false,
                RecordBatch::NO_PARTITION_LEADER_EPOCH,
                128,
            );
            let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                builder.close();
            }));
            assert!(
                result.is_err(),
                "Should have panicked for compression {:?}",
                compression.compression_type()
            );
        }
    }

    /// Corresponds to Java's `MemoryRecordsBuilderTest.testEstimatedSizeInBytes`.
    #[test]
    #[doc(alias = "org.apache.kafka.common.record.internal.MemoryRecordsBuilderTest#testEstimatedSizeInBytes")]
    fn test_estimated_size_in_bytes() {
        for compression in all_compressions() {
            let mut builder = MemoryRecordsBuilder::with_default(
                BytesMut::with_capacity(1024),
                0,
                RecordBatch::MAGIC_VALUE_V2,
                compression.clone(),
                TimestampType::CreateTime,
                0,
                0,
                RecordBatch::NO_PRODUCER_ID,
                RecordBatch::NO_PRODUCER_EPOCH,
                RecordBatch::NO_SEQUENCE,
                false,
                false,
                RecordBatch::NO_PARTITION_LEADER_EPOCH,
                1024,
            );

            let mut previous_estimate = 0;
            for i in 0..10 {
                let value = format!("{}", i);
                builder.append_kv(i as i64, None, Some(value.as_bytes()));
                let current_estimate = builder.estimated_size_in_bytes();
                assert!(
                    current_estimate > previous_estimate,
                    "Estimate should increase after append for {:?}, iteration {}",
                    compression.compression_type(),
                    i
                );
                previous_estimate = current_estimate;
            }

            let bytes_written_before_close = builder.estimated_size_in_bytes();
            let records = builder.build();
            assert_eq!(records.size_in_bytes(), builder.estimated_size_in_bytes());
            if compression.compression_type() == CompressionType::None {
                assert_eq!(records.size_in_bytes(), bytes_written_before_close);
            }
        }
    }

    /// Corresponds to Java's `MemoryRecordsBuilderTest.buildUsingLogAppendTime`.
    #[test]
    fn test_build_using_log_append_time() {
        let log_append_time = 1_700_000_000_000_i64;

        for compression in all_compressions() {
            let mut builder = MemoryRecordsBuilder::with_default(
                BytesMut::with_capacity(1024),
                0,
                RecordBatch::MAGIC_VALUE_V2,
                compression.clone(),
                TimestampType::LogAppendTime,
                0,
                log_append_time,
                RecordBatch::NO_PRODUCER_ID,
                RecordBatch::NO_PRODUCER_EPOCH,
                RecordBatch::NO_SEQUENCE,
                false,
                false,
                RecordBatch::NO_PARTITION_LEADER_EPOCH,
                1024,
            );
            builder.append_kv(0, Some(b"a"), Some(b"1"));
            builder.append_kv(0, Some(b"b"), Some(b"2"));
            builder.append_kv(0, Some(b"c"), Some(b"3"));
            let records = builder.build();

            let info = builder.info();
            assert_eq!(log_append_time, info.max_timestamp);
            // For v2, offset_of_max_timestamp is always last offset
            assert_eq!(2, info.shallow_offset_of_max_timestamp);

            for batch in records.batches() {
                assert_eq!(TimestampType::LogAppendTime, batch.timestamp_type());
                for record in batch.iter_records().unwrap() {
                    assert_eq!(log_append_time, record.timestamp());
                }
            }
        }
    }

    /// Corresponds to Java's `MemoryRecordsBuilderTest.buildUsingCreateTime`.
    #[test]
    fn test_build_using_create_time() {
        let log_append_time = 1_700_000_000_000_i64;

        for compression in all_compressions() {
            let mut builder = MemoryRecordsBuilder::with_default(
                BytesMut::with_capacity(1024),
                0,
                RecordBatch::MAGIC_VALUE_V2,
                compression.clone(),
                TimestampType::CreateTime,
                0,
                log_append_time,
                RecordBatch::NO_PRODUCER_ID,
                RecordBatch::NO_PRODUCER_EPOCH,
                RecordBatch::NO_SEQUENCE,
                false,
                false,
                RecordBatch::NO_PARTITION_LEADER_EPOCH,
                1024,
            );
            builder.append_kv(0, Some(b"a"), Some(b"1"));
            builder.append_kv(2, Some(b"b"), Some(b"2"));
            builder.append_kv(1, Some(b"c"), Some(b"3"));
            let records = builder.build();

            let info = builder.info();
            assert_eq!(2, info.max_timestamp);
            // For v2, offset_of_max_timestamp is always the last offset
            assert_eq!(2, info.shallow_offset_of_max_timestamp);

            let expected_timestamps = [0_i64, 2, 1];
            let mut i = 0;
            for batch in records.batches() {
                assert_eq!(TimestampType::CreateTime, batch.timestamp_type());
                for record in batch.iter_records().unwrap() {
                    assert_eq!(expected_timestamps[i], record.timestamp());
                    i += 1;
                }
            }
        }
    }

    /// Corresponds to Java's `MemoryRecordsBuilderTest.testAppendedChecksumConsistency`.
    #[test]
    #[doc(alias = "org.apache.kafka.common.record.internal.MemoryRecordsBuilderTest#testAppendedChecksumConsistency")]
    fn test_appended_checksum_consistency() {
        for compression in all_compressions() {
            let mut builder = MemoryRecordsBuilder::with_default(
                BytesMut::with_capacity(512),
                0,
                RecordBatch::MAGIC_VALUE_V2,
                compression.clone(),
                TimestampType::CreateTime,
                0,
                RecordBatch::NO_TIMESTAMP,
                RecordBatch::NO_PRODUCER_ID,
                RecordBatch::NO_PRODUCER_EPOCH,
                RecordBatch::NO_SEQUENCE,
                false,
                false,
                RecordBatch::NO_PARTITION_LEADER_EPOCH,
                512,
            );
            builder.append_kv(1, Some(b"key"), Some(b"value"));
            let records = builder.build();
            let all_records: Vec<_> = records.records().collect();
            assert_eq!(1, all_records.len());
        }
    }

    /// Corresponds to Java's `MemoryRecordsBuilderTest.testSmallWriteLimit`.
    #[test]
    #[doc(alias = "org.apache.kafka.common.record.internal.MemoryRecordsBuilderTest#testSmallWriteLimit")]
    fn test_small_write_limit() {
        let key = b"foo";
        let value = b"bar";
        let write_limit = 0;

        for compression in all_compressions() {
            let mut builder = MemoryRecordsBuilder::with_default(
                BytesMut::with_capacity(512),
                0,
                RecordBatch::MAGIC_VALUE_V2,
                compression.clone(),
                TimestampType::CreateTime,
                0,
                RecordBatch::NO_TIMESTAMP,
                RecordBatch::NO_PRODUCER_ID,
                RecordBatch::NO_PRODUCER_EPOCH,
                RecordBatch::NO_SEQUENCE,
                false,
                false,
                RecordBatch::NO_PARTITION_LEADER_EPOCH,
                write_limit,
            );

            assert!(!builder.is_full());
            assert!(builder.has_room_for(0, Some(key), Some(value), RecordBatch::EMPTY_HEADERS));
            builder.append_kv(0, Some(key), Some(value));

            assert!(builder.is_full());
            assert!(!builder.has_room_for(0, Some(key), Some(value), RecordBatch::EMPTY_HEADERS));

            let records = builder.build();
            let all_records: Vec<_> = records.records().collect();
            assert_eq!(
                1,
                all_records.len(),
                "Failed for compression {:?}",
                compression.compression_type()
            );

            let record = &all_records[0];
            assert_eq!(Some(key.as_slice()), record.key());
            assert_eq!(Some(value.as_slice()), record.value());
        }
    }

    /// Corresponds to Java's `MemoryRecordsBuilderTest.writePastLimit`.
    #[test]
    fn test_write_past_limit() {
        let log_append_time = 1_700_000_000_000_i64;

        for compression in all_compressions() {
            let mut builder = MemoryRecordsBuilder::with_default(
                BytesMut::with_capacity(64),
                0,
                RecordBatch::MAGIC_VALUE_V2,
                compression.clone(),
                TimestampType::CreateTime,
                0,
                log_append_time,
                RecordBatch::NO_PRODUCER_ID,
                RecordBatch::NO_PRODUCER_EPOCH,
                RecordBatch::NO_SEQUENCE,
                false,
                false,
                RecordBatch::NO_PARTITION_LEADER_EPOCH,
                64,
            );
            builder.set_estimated_compression_ratio(0.5);
            builder.append_kv(0, Some(b"a"), Some(b"1"));
            builder.append_kv(1, Some(b"b"), Some(b"2"));

            assert!(!builder.has_room_for(2, Some(b"c"), Some(b"3"), RecordBatch::EMPTY_HEADERS));
            builder.append_kv(2, Some(b"c"), Some(b"3"));
            let records = builder.build();

            let info = builder.info();
            assert_eq!(2, info.shallow_offset_of_max_timestamp);
            assert_eq!(2, info.max_timestamp);

            let mut i = 0_i64;
            for batch in records.batches() {
                assert_eq!(TimestampType::CreateTime, batch.timestamp_type());
                for record in batch.iter_records().unwrap() {
                    assert_eq!(i, record.timestamp());
                    i += 1;
                }
            }
        }
    }

    /// Corresponds to Java's `MemoryRecordsBuilderTest.testAppendAtInvalidOffset`.
    #[test]
    #[doc(alias = "org.apache.kafka.common.record.internal.MemoryRecordsBuilderTest#testAppendAtInvalidOffset")]
    fn test_append_at_invalid_offset() {
        for compression in all_compressions() {
            let mut builder = MemoryRecordsBuilder::with_default(
                BytesMut::with_capacity(1024),
                0,
                RecordBatch::MAGIC_VALUE_V2,
                compression.clone(),
                TimestampType::CreateTime,
                0,
                1_700_000_000_000,
                RecordBatch::NO_PRODUCER_ID,
                RecordBatch::NO_PRODUCER_EPOCH,
                RecordBatch::NO_SEQUENCE,
                false,
                false,
                RecordBatch::NO_PARTITION_LEADER_EPOCH,
                1024,
            );

            builder.append_with_offset_bytes(0, 1_700_000_000_000, Some(b"a"), None);

            // offsets must increase monotonically
            let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                builder.append_with_offset_bytes(0, 1_700_000_000_000, Some(b"b"), None);
            }));
            assert!(
                result.is_err(),
                "Should panic for duplicate offset with compression {:?}",
                compression.compression_type()
            );
        }
    }

    /// Corresponds to Java's `MemoryRecordsBuilderTest.shouldThrowIllegalStateExceptionOnBuildWhenAborted`.
    #[test]
    fn test_throw_on_build_when_aborted() {
        for compression in all_compressions() {
            let mut builder = MemoryRecordsBuilder::with_default(
                BytesMut::with_capacity(128),
                0,
                RecordBatch::MAGIC_VALUE_V2,
                compression.clone(),
                TimestampType::CreateTime,
                0,
                0,
                RecordBatch::NO_PRODUCER_ID,
                RecordBatch::NO_PRODUCER_EPOCH,
                RecordBatch::NO_SEQUENCE,
                false,
                false,
                RecordBatch::NO_PARTITION_LEADER_EPOCH,
                128,
            );
            builder.abort();
            let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                builder.build();
            }));
            let payload = result.expect_err("build() on an aborted builder must panic");
            assert_eq!(
                payload.downcast_ref::<&str>().copied(),
                Some("Attempting to build an aborted record batch"),
                "compression {:?}",
                compression.compression_type()
            );
        }
    }

    /// `build()` is **idempotent**, matching Java: `MemoryRecordsBuilder#build`
    /// memoises into `builtRecords`, `MemoryRecordsBuilder#close`
    /// returns early once that field is set, and nothing but
    /// `reopenAndRewriteProducerState` clears it. Every call therefore yields the same
    /// bytes.
    ///
    /// Regression cover for PLAN §9.18: the Rust `build()` used to hand its only copy
    /// away through a `take_built_records()` sibling that `ProducerBatch::records()`
    /// called on the send path, so the second call — `ProducerBatch::split` re-reading
    /// the batch after a `MESSAGE_TOO_LARGE` response — panicked with `build() called
    /// but no records built`.
    #[test]
    fn test_build_is_idempotent() {
        for compression in all_compressions() {
            let mut builder = MemoryRecordsBuilder::with_default(
                BytesMut::with_capacity(1024),
                0,
                RecordBatch::MAGIC_VALUE_V2,
                compression.clone(),
                TimestampType::CreateTime,
                0,
                0,
                RecordBatch::NO_PRODUCER_ID,
                RecordBatch::NO_PRODUCER_EPOCH,
                RecordBatch::NO_SEQUENCE,
                false,
                false,
                RecordBatch::NO_PARTITION_LEADER_EPOCH,
                1024,
            );
            builder.append_with_offset_bytes(0, 1_700_000_000_000, Some(b"k1"), Some(b"v1"));
            builder.append_with_offset_bytes(1, 1_700_000_000_001, Some(b"k2"), Some(b"v2"));

            let first = builder.build();
            let second = builder.build();
            let third = builder.build();
            assert_eq!(
                first.buffer(),
                second.buffer(),
                "compression {:?}",
                compression.compression_type()
            );
            assert_eq!(
                first.buffer(),
                third.buffer(),
                "compression {:?}",
                compression.compression_type()
            );
            assert_eq!(first.batches().count(), 1);
            // The size accessor keeps reporting the built size, as Java's
            // `estimatedSizeInBytes()` does while `builtRecords != null`.
            assert_eq!(builder.estimated_size_in_bytes(), first.size_in_bytes());
        }
    }

    /// Corresponds to Java's `MemoryRecordsBuilderTest.shouldResetBufferToInitialPositionOnAbort`.
    #[test]
    fn test_reset_buffer_on_abort() {
        for compression in all_compressions() {
            let mut builder = MemoryRecordsBuilder::with_default(
                BytesMut::with_capacity(128),
                0,
                RecordBatch::MAGIC_VALUE_V2,
                compression.clone(),
                TimestampType::CreateTime,
                0,
                0,
                RecordBatch::NO_PRODUCER_ID,
                RecordBatch::NO_PRODUCER_EPOCH,
                RecordBatch::NO_SEQUENCE,
                false,
                false,
                RecordBatch::NO_PARTITION_LEADER_EPOCH,
                128,
            );
            builder.append_kv(0, Some(b"a"), Some(b"1"));
            builder.abort();
            // After abort, the buffer should be truncated to initial_position (0)
            assert_eq!(0, builder.buffer().unwrap().len());
        }
    }

    /// Corresponds to Java's `MemoryRecordsBuilderTest.shouldThrowIllegalStateExceptionOnCloseWhenAborted`.
    #[test]
    fn test_throw_on_close_when_aborted() {
        for compression in all_compressions() {
            let mut builder = MemoryRecordsBuilder::with_default(
                BytesMut::with_capacity(128),
                0,
                RecordBatch::MAGIC_VALUE_V2,
                compression.clone(),
                TimestampType::CreateTime,
                0,
                0,
                RecordBatch::NO_PRODUCER_ID,
                RecordBatch::NO_PRODUCER_EPOCH,
                RecordBatch::NO_SEQUENCE,
                false,
                false,
                RecordBatch::NO_PARTITION_LEADER_EPOCH,
                128,
            );
            builder.abort();
            let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                builder.close();
            }));
            assert!(result.is_err());
        }
    }

    /// Corresponds to Java's `MemoryRecordsBuilderTest.shouldThrowIllegalStateExceptionOnAppendWhenAborted`.
    #[test]
    fn test_throw_on_append_when_aborted() {
        for compression in all_compressions() {
            let mut builder = MemoryRecordsBuilder::with_default(
                BytesMut::with_capacity(128),
                0,
                RecordBatch::MAGIC_VALUE_V2,
                compression.clone(),
                TimestampType::CreateTime,
                0,
                0,
                RecordBatch::NO_PRODUCER_ID,
                RecordBatch::NO_PRODUCER_EPOCH,
                RecordBatch::NO_SEQUENCE,
                false,
                false,
                RecordBatch::NO_PARTITION_LEADER_EPOCH,
                128,
            );
            builder.abort();
            let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                builder.append_kv(0, Some(b"a"), Some(b"1"));
            }));
            assert!(result.is_err());
        }
    }

    /// Corresponds to Java's `MemoryRecordsBuilderTest.shouldThrowIllegalStateExceptionOnAppendWhenClosed`.
    #[test]
    fn test_throw_on_append_when_closed() {
        for compression in all_compressions() {
            let mut builder = MemoryRecordsBuilder::with_default(
                BytesMut::with_capacity(128),
                0,
                RecordBatch::MAGIC_VALUE_V2,
                compression.clone(),
                TimestampType::CreateTime,
                0,
                0,
                RecordBatch::NO_PRODUCER_ID,
                RecordBatch::NO_PRODUCER_EPOCH,
                RecordBatch::NO_SEQUENCE,
                false,
                false,
                RecordBatch::NO_PARTITION_LEADER_EPOCH,
                128,
            );
            builder.append_kv(0, Some(b"a"), Some(b"1"));
            builder.build();

            let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                builder.append_kv(0, Some(b"a"), Some(b"1"));
            }));
            assert!(result.is_err());
        }
    }

    /// Corresponds to Java's `MemoryRecordsBuilderTest.testRecordTimestampsWithDeleteHorizon`.
    #[test]
    #[doc(
        alias = "org.apache.kafka.common.record.internal.MemoryRecordsBuilderTest#testRecordTimestampsWithDeleteHorizon"
    )]
    fn test_record_timestamps_with_delete_horizon() {
        let delete_horizon = 100_i64;

        for compression in all_compressions() {
            let mut builder = MemoryRecordsBuilder::new(
                BytesMut::with_capacity(2 * 1024 * 1024),
                0,
                RecordBatch::MAGIC_VALUE_V2,
                compression.clone(),
                TimestampType::CreateTime,
                0,
                0,
                RecordBatch::NO_PRODUCER_ID,
                RecordBatch::NO_PRODUCER_EPOCH,
                RecordBatch::NO_SEQUENCE,
                false,
                false,
                RecordBatch::NO_PARTITION_LEADER_EPOCH,
                0,
                delete_horizon,
            );

            builder.append_kv(50, Some(b"0"), Some(b"0"));
            builder.append_kv(100, Some(b"1"), None);
            builder.append_kv(150, Some(b"2"), Some(b"2"));

            let records = builder.build();
            let batches: Vec<_> = records.batches().collect();
            assert_eq!(Some(delete_horizon), batches[0].delete_horizon_ms());

            let record_list = batches[0].iter_records().unwrap();
            assert_eq!(50, record_list[0].timestamp());
            assert_eq!(100, record_list[1].timestamp());
            assert_eq!(150, record_list[2].timestamp());
        }
    }

    // Note: testUnsupportedCompress, testLegacyCompressionRate are skipped because
    // they test magic v0/v1 which we do not support in the Rust producer path.

    /// Corresponds to Java's
    /// `MemoryRecordsBuilderTest.testWriteEndTxnMarkerNonTransactionalBatch`.
    ///
    /// Java is a `@ParameterizedTest` over `MemoryRecordsBuilderArgumentsProvider`
    /// (buffer offset x compression x magic). Following this file's established
    /// convention for that provider (see `test_write_transactional_record_set`),
    /// we loop the compression dimension at `MAGIC_VALUE_V2` only: the Rust
    /// producer path does not support magic v0/v1, and `MemoryRecordsBuilder::new`
    /// panics on a control/transactional batch below v2 rather than offering a
    /// returnable error — so Java's `magic < MAGIC_VALUE_V2` branch (which asserts
    /// the *constructor* throws) has no v2-path analog here. The buffer offset
    /// does not affect the guard under test.
    ///
    /// Java uses `assertThrows(IllegalArgumentException.class, ...)`. Because
    /// `appendEndTxnMarker`'s transactional guard is a recoverable throw, the Rust
    /// `append_end_txn_marker` returns `Err` (CLAUDE.md §12.2); DoD #3 additionally
    /// pins the message text.
    #[test]
    fn test_write_end_txn_marker_non_transactional_batch() {
        let pid = 9809_i64;
        let epoch = 15_i16;
        let sequence = RecordBatch::NO_SEQUENCE;

        for compression in all_compressions() {
            let mut builder = MemoryRecordsBuilder::with_default(
                BytesMut::with_capacity(128),
                0,
                RecordBatch::MAGIC_VALUE_V2,
                compression.clone(),
                TimestampType::CreateTime,
                0,
                0,
                pid,
                epoch,
                sequence,
                false, // is_transactional
                true,  // is_control_batch
                RecordBatch::NO_PARTITION_LEADER_EPOCH,
                128,
            );
            let marker =
                EndTransactionMarker::new(ControlRecordType::Abort, 0).expect("ABORT is a valid end txn marker type");
            let error = builder
                .append_end_txn_marker(RecordBatch::NO_TIMESTAMP, &marker)
                .expect_err("appending an end txn marker to a non-transactional batch must fail");
            assert_eq!(
                error.message(),
                "End transaction marker depends on batch transactional flag being enabled",
                "Failed for compression {:?}",
                compression.compression_type()
            );
        }
    }

    /// Corresponds to Java's
    /// `MemoryRecordsBuilderTest.testWriteEndTxnMarkerNonControlBatch`. See
    /// `test_write_end_txn_marker_non_transactional_batch` for why only the
    /// `MAGIC_VALUE_V2` compression dimension is exercised and why the guard
    /// surfaces as an `Err` rather than a panic.
    #[test]
    fn test_write_end_txn_marker_non_control_batch() {
        let pid = 9809_i64;
        let epoch = 15_i16;
        let sequence = RecordBatch::NO_SEQUENCE;

        for compression in all_compressions() {
            let mut builder = MemoryRecordsBuilder::with_default(
                BytesMut::with_capacity(128),
                0,
                RecordBatch::MAGIC_VALUE_V2,
                compression.clone(),
                TimestampType::CreateTime,
                0,
                0,
                pid,
                epoch,
                sequence,
                true,  // is_transactional
                false, // is_control_batch
                RecordBatch::NO_PARTITION_LEADER_EPOCH,
                128,
            );
            let marker =
                EndTransactionMarker::new(ControlRecordType::Abort, 0).expect("ABORT is a valid end txn marker type");
            let error = builder
                .append_end_txn_marker(RecordBatch::NO_TIMESTAMP, &marker)
                .expect_err("appending a control record to a non-control batch must fail");
            assert_eq!(
                error.message(),
                "Control records can only be appended to control batches",
                "Failed for compression {:?}",
                compression.compression_type()
            );
        }
    }

    // Note: testWriteLeaderChangeControlBatchWithoutLeaderEpoch and
    // testWriteLeaderChangeControlBatch are skipped because they require
    // LeaderChangeMessage and ControlRecordUtils, which are not yet translated.
}

/// Rust tests for the KIP-1332 chunked stream behind the builder (KAFKA-20578). Java covers the
/// builder's chunked path only through `ChunkedRecordAccumulatorTest` (Phase 8); these pin the
/// builder-level contract that test relies on.
#[cfg(test)]
mod chunked_stream_tests {
    use std::sync::Arc;

    use super::*;
    use crate::producer::internals::{BufferPool, ChunkedByteBufferOutputStream};

    /// Small chunks, so the 61-byte batch header and the records both straddle chunk boundaries.
    const CHUNK_SIZE: usize = 32;

    fn chunked_builder(pool: &Arc<BufferPool>, chunks: usize, compression: Compression) -> MemoryRecordsBuilder {
        let initial = pool.try_allocate_chunks((chunks * CHUNK_SIZE) as i32).unwrap();
        let stream = ChunkedByteBufferOutputStream::new(initial, CHUNK_SIZE, Some(Arc::clone(pool))).unwrap();
        MemoryRecordsBuilder::with_buffer_stream(
            ByteBufferOutputStream::Chunked(stream),
            RecordBatch::CURRENT_MAGIC_VALUE,
            compression,
            TimestampType::CreateTime,
            0,
            RecordBatch::NO_TIMESTAMP,
            RecordBatch::NO_PRODUCER_ID,
            RecordBatch::NO_PRODUCER_EPOCH,
            RecordBatch::NO_SEQUENCE,
            false,
            false,
            RecordBatch::NO_PARTITION_LEADER_EPOCH,
            1024,
            RecordBatch::NO_TIMESTAMP,
        )
        .unwrap()
    }

    fn single_builder() -> MemoryRecordsBuilder {
        MemoryRecordsBuilder::with_default(
            BytesMut::with_capacity(1024),
            0,
            RecordBatch::CURRENT_MAGIC_VALUE,
            Compression::none().build(),
            TimestampType::CreateTime,
            0,
            RecordBatch::NO_TIMESTAMP,
            RecordBatch::NO_PRODUCER_ID,
            RecordBatch::NO_PRODUCER_EPOCH,
            RecordBatch::NO_SEQUENCE,
            false,
            false,
            RecordBatch::NO_PARTITION_LEADER_EPOCH,
            1024,
        )
    }

    fn append_records(builder: &mut MemoryRecordsBuilder) {
        for i in 0..5u8 {
            builder.append(1_700_000_000_000 + i as i64, Some(&[i; 7]), Some(&[i; 23]), &[]);
        }
    }

    /// The chunked stream produces byte-for-byte the batch the single-buffer stream does, and
    /// closing releases the chunks the records never reached.
    #[test]
    fn test_chunked_stream_builds_the_same_batch_as_a_single_buffer() {
        let pool = Arc::new(BufferPool::new_incremental_for_test(64 * CHUNK_SIZE as i64, CHUNK_SIZE));
        let mut chunked = chunked_builder(&pool, 16, Compression::none().build());
        assert!(chunked.buffer_stream().is_chunked());
        assert_eq!(CHUNK_SIZE, chunked.initial_capacity());
        let mut single = single_builder();
        append_records(&mut chunked);
        append_records(&mut single);
        assert_eq!(single.estimated_size_in_bytes(), chunked.estimated_size_in_bytes());

        let expected = single.build();
        let records = chunked.build();
        assert_eq!(expected.buffer(), records.buffer());
        assert_eq!(5, records.records().count());

        // 61-byte header + 5 records of 37 bytes = 246 bytes: 8 chunks hold data, 8 were released
        // at close.
        assert_eq!(246, records.size_in_bytes());
        assert_eq!(56 * CHUNK_SIZE as i64, pool.available_memory());
        // The data-bearing chunks stay until the batch completes.
        chunked.buffer_stream_mut().as_chunked_mut().unwrap().deallocate();
        assert_eq!(64 * CHUNK_SIZE as i64, pool.available_memory());
        // The built batch lives in the flattened buffer, not the chunks.
        assert_eq!(expected.buffer(), records.buffer());
    }

    /// `reopen_and_rewrite_producer_state` on a chunked builder: the second close rewrites the
    /// header of the flattened buffer with the new producer state, leaving the records intact and
    /// the batch handed out by the first close unchanged — the same result as the single-buffer
    /// path.
    #[test]
    fn test_reopen_and_rewrite_producer_state_on_chunked_stream() {
        let pool = Arc::new(BufferPool::new_incremental_for_test(64 * CHUNK_SIZE as i64, CHUNK_SIZE));
        let mut chunked = chunked_builder(&pool, 16, Compression::none().build());
        let mut single = single_builder();
        for builder in [&mut chunked, &mut single] {
            builder.set_producer_state(1000, 5, 7, false);
            append_records(builder);
        }
        let first = chunked.build();
        let first_bytes = first.buffer().to_vec();
        assert_eq!(1000, first.batches().next().unwrap().producer_id());

        for builder in [&mut chunked, &mut single] {
            builder.reopen_and_rewrite_producer_state(2000, 6, 42, true);
        }
        assert!(!chunked.is_closed());
        let rewritten = chunked.build();
        let expected = single.build();
        assert_eq!(expected.buffer(), rewritten.buffer(), "same bytes as the single-buffer path");
        let batch = rewritten.batches().next().unwrap();
        assert_eq!(2000, batch.producer_id());
        assert_eq!(6, batch.producer_epoch());
        assert_eq!(42, batch.base_sequence());
        assert!(batch.is_transactional());
        assert!(batch.is_valid(), "the CRC covers the rewritten header");
        assert_eq!(5, rewritten.records().count());
        assert_eq!(first_bytes, first.buffer(), "the earlier batch is not mutated");
        assert_eq!(&first_bytes[61..], &rewritten.buffer()[61..], "the records are untouched");
    }

    /// Abort and an empty close leave a chunked builder with nothing written past the batch
    /// start, as `buffer().position(initialPosition)` does in Java.
    #[test]
    fn test_abort_and_empty_close_on_chunked_stream() {
        let pool = Arc::new(BufferPool::new_incremental_for_test(64 * CHUNK_SIZE as i64, CHUNK_SIZE));
        let mut aborted = chunked_builder(&pool, 16, Compression::none().build());
        append_records(&mut aborted);
        aborted.abort();
        assert_eq!(0, aborted.buffer().unwrap().len());

        let mut empty = chunked_builder(&pool, 4, Compression::none().build());
        let records = empty.build();
        assert_eq!(0, records.size_in_bytes());
        assert_eq!(0, empty.buffer().unwrap().len());
        drop(aborted);
        drop(empty);
        assert_eq!(
            64 * CHUNK_SIZE as i64,
            pool.available_memory(),
            "dropping the builders returns their chunks"
        );
    }

    /// The chunked stream must be positioned before any write, so a stream that was already
    /// written to is refused with the stream's error instead of a panic.
    #[test]
    fn test_with_buffer_stream_rejects_a_written_stream() {
        let pool = Arc::new(BufferPool::new_incremental_for_test(64 * CHUNK_SIZE as i64, CHUNK_SIZE));
        let initial = pool.try_allocate_chunks(4 * CHUNK_SIZE as i32).unwrap();
        let mut stream = ChunkedByteBufferOutputStream::new(initial, CHUNK_SIZE, Some(Arc::clone(&pool))).unwrap();
        stream.write_with_b(1).unwrap();
        let err = MemoryRecordsBuilder::with_buffer_stream(
            ByteBufferOutputStream::Chunked(stream),
            RecordBatch::CURRENT_MAGIC_VALUE,
            Compression::none().build(),
            TimestampType::CreateTime,
            0,
            RecordBatch::NO_TIMESTAMP,
            RecordBatch::NO_PRODUCER_ID,
            RecordBatch::NO_PRODUCER_EPOCH,
            RecordBatch::NO_SEQUENCE,
            false,
            false,
            RecordBatch::NO_PARTITION_LEADER_EPOCH,
            1024,
            RecordBatch::NO_TIMESTAMP,
        )
        .err()
        .expect("a written stream cannot be positioned");
        assert_eq!("position() can only be called before any writes", err.message());
    }

    /// The single-buffer stream ignores its `Vec`'s contents past the position, as before.
    #[test]
    fn test_with_buffer_stream_single_starts_at_the_position() {
        let mut builder = MemoryRecordsBuilder::with_buffer_stream(
            ByteBufferOutputStream::Single(BytesMut::from(&[0xAB; 3][..])),
            RecordBatch::CURRENT_MAGIC_VALUE,
            Compression::none().build(),
            TimestampType::CreateTime,
            0,
            RecordBatch::NO_TIMESTAMP,
            RecordBatch::NO_PRODUCER_ID,
            RecordBatch::NO_PRODUCER_EPOCH,
            RecordBatch::NO_SEQUENCE,
            false,
            false,
            RecordBatch::NO_PARTITION_LEADER_EPOCH,
            1024,
            RecordBatch::NO_TIMESTAMP,
        )
        .unwrap();
        append_records(&mut builder);
        let records = builder.build();
        let mut expected = single_builder();
        append_records(&mut expected);
        assert_eq!(expected.build().buffer(), records.buffer());
        assert_eq!(
            &[0xAB; 3][..],
            &builder.buffer().unwrap()[..3],
            "bytes before the batch are kept"
        );
    }

    /// `estimated_bytes_written_after` (Java's `estimatedBytesWrittenAfter`): the current estimate
    /// plus the record's upper-bound size, ratio-adjusted when compressed.
    #[cfg(feature = "gzip")]
    #[test]
    fn test_estimated_bytes_written_after() {
        let key = [1u8; 7];
        let value = [2u8; 23];
        let upper_bound = DefaultRecord::record_size_upper_bound(Some(&key), Some(&value), &[]) as usize;

        let mut builder = single_builder();
        assert_eq!(
            61 + upper_bound,
            builder.estimated_bytes_written_after(Some(&key), Some(&value), &[])
        );
        append_records(&mut builder);
        assert_eq!(61 + 5 * 37, builder.estimated_size_in_bytes());
        assert_eq!(
            61 + 5 * 37 + upper_bound,
            builder.estimated_bytes_written_after(Some(&key), Some(&value), &[])
        );
        assert_eq!(
            61 + 5 * 37 + DefaultRecord::record_size_upper_bound(None, None, &[]) as usize,
            builder.estimated_bytes_written_after(None, None, &[])
        );

        let mut compressed = MemoryRecordsBuilder::with_default(
            BytesMut::with_capacity(1024),
            0,
            RecordBatch::CURRENT_MAGIC_VALUE,
            Compression::gzip().build(),
            TimestampType::CreateTime,
            0,
            RecordBatch::NO_TIMESTAMP,
            RecordBatch::NO_PRODUCER_ID,
            RecordBatch::NO_PRODUCER_EPOCH,
            RecordBatch::NO_SEQUENCE,
            false,
            false,
            RecordBatch::NO_PARTITION_LEADER_EPOCH,
            1024,
        );
        compressed.set_estimated_compression_ratio(0.5);
        append_records(&mut compressed);
        let uncompressed = 5 * 37 + upper_bound;
        assert_eq!(
            61 + (uncompressed as f32 * 0.5 * COMPRESSION_RATE_ESTIMATION_FACTOR) as usize,
            compressed.estimated_bytes_written_after(Some(&key), Some(&value), &[])
        );
    }
}

/// Rust tests for the frozen single buffer: `close()` leaves the batch where it was written, as
/// Java's `builtRecords = buffer.duplicate().slice()` does, so these pin that no copy happens
/// (CLAUDE.md §14) and that the buffer still makes it back to the pool and through a reopen.
#[cfg(test)]
mod frozen_buffer_tests {
    use super::*;

    const CAPACITY: usize = 1024;

    fn builder_with_producer_id(producer_id: i64) -> MemoryRecordsBuilder {
        MemoryRecordsBuilder::with_default(
            BytesMut::with_capacity(CAPACITY),
            0,
            RecordBatch::CURRENT_MAGIC_VALUE,
            Compression::none().build(),
            TimestampType::CreateTime,
            0,
            RecordBatch::NO_TIMESTAMP,
            producer_id,
            RecordBatch::NO_PRODUCER_EPOCH,
            RecordBatch::NO_SEQUENCE,
            false,
            false,
            RecordBatch::NO_PARTITION_LEADER_EPOCH,
            CAPACITY,
        )
    }

    fn new_builder() -> MemoryRecordsBuilder {
        builder_with_producer_id(RecordBatch::NO_PRODUCER_ID)
    }

    fn append_records(builder: &mut MemoryRecordsBuilder) {
        for i in 0..5u8 {
            builder.append(1_700_000_000_000 + i as i64, Some(&[i; 7]), Some(&[i; 23]), &[]);
        }
    }

    /// The batch `build()` hands out starts at the address the records were written to: closing
    /// copies nothing.
    #[test]
    fn test_close_leaves_the_batch_where_it_was_written() {
        let mut builder = new_builder();
        append_records(&mut builder);
        let written_at = builder.buffer().unwrap().as_ptr();
        let written_len = builder.buffer().unwrap().len();

        let records = builder.build();
        assert_eq!(
            written_at,
            records.buffer().as_ptr(),
            "the batch must be a view of the write buffer"
        );
        assert_eq!(written_len, records.size_in_bytes());
        assert_eq!(5, records.records().count());
        assert_eq!(
            written_at,
            builder.buffer().unwrap().as_ptr(),
            "the builder still reads the same buffer after close"
        );
    }

    /// Once every `MemoryRecords` view is gone, `take_buffer` hands the pool the very allocation
    /// the batch was written into, at its full capacity and emptied.
    #[test]
    fn test_take_buffer_reclaims_the_buffer_once_the_views_are_dropped() {
        let mut builder = new_builder();
        append_records(&mut builder);
        let written_at = builder.buffer().unwrap().as_ptr();

        let records = builder.build();
        let again = builder.build();
        drop(records);
        drop(again);

        let reclaimed = builder.take_buffer();
        assert_eq!(written_at, reclaimed.as_ptr(), "the pool must get the same allocation back");
        assert_eq!(CAPACITY, reclaimed.capacity());
        assert!(reclaimed.is_empty());
    }

    /// While a view is alive, `take_buffer` leaves the allocation with it, and the pool gets an
    /// empty buffer: the bytes a request may still be sending are never recycled under it.
    #[test]
    fn test_take_buffer_leaves_the_allocation_with_a_live_view() {
        let mut builder = new_builder();
        append_records(&mut builder);
        let records = builder.build();
        let mut expected = new_builder();
        append_records(&mut expected);
        let expected = expected.build();

        let taken = builder.take_buffer();
        assert_eq!(0, taken.capacity(), "the live view keeps the allocation");
        assert_eq!(expected.buffer(), records.buffer(), "the view is intact");
        assert_eq!(5, records.records().count());
    }

    /// Aborting a closed batch whose `MemoryRecords` view is still alive (an in-flight batch
    /// aborted on a fatal error or a forced close) shortens the builder's own view instead of
    /// copying the batch, and the pool gets the original allocation back once the view is gone.
    #[test]
    fn test_abort_after_close_keeps_the_allocation() {
        let mut builder = new_builder();
        append_records(&mut builder);
        let records = builder.build();
        let written_at = records.buffer().as_ptr();
        let written = records.buffer().to_vec();

        builder.abort();
        assert_eq!(0, builder.buffer().unwrap().len());
        assert_eq!(&written[..], records.buffer(), "the live view is intact");
        drop(records);

        let reclaimed = builder.take_buffer();
        assert_eq!(written_at, reclaimed.as_ptr(), "the pool must get the same allocation back");
        assert_eq!(CAPACITY, reclaimed.capacity());
    }

    /// Reopening a batch whose views are gone rewrites the header in the same allocation.
    #[test]
    fn test_reopen_rewrites_in_place_when_no_view_is_outstanding() {
        let mut builder = new_builder();
        append_records(&mut builder);
        let first = builder.build();
        let written_at = first.buffer().as_ptr();
        drop(first);

        builder.reopen_and_rewrite_producer_state(42, 7, 0, false);
        let second = builder.build();
        assert_eq!(written_at, second.buffer().as_ptr(), "the rewrite must reuse the allocation");
        let batch = second.batches().next().unwrap();
        assert_eq!(42, batch.producer_id());
        assert_eq!(7, batch.producer_epoch());
        assert_eq!(5, second.records().count());
    }

    /// Reopening a batch while an earlier `MemoryRecords` is still held leaves that view
    /// unchanged, as Java's earlier `builtRecords` are a view a reopen cannot reach.
    #[test]
    fn test_reopen_keeps_an_outstanding_view_unchanged() {
        let mut builder = new_builder();
        append_records(&mut builder);
        let first = builder.build();

        builder.reopen_and_rewrite_producer_state(42, 7, 0, false);
        let second = builder.build();
        assert_ne!(first.buffer().as_ptr(), second.buffer().as_ptr(), "the live view forces a copy");
        let first_batch = first.batches().next().unwrap();
        assert_eq!(RecordBatch::NO_PRODUCER_ID, first_batch.producer_id());
        let second_batch = second.batches().next().unwrap();
        assert_eq!(42, second_batch.producer_id());
        assert_eq!(first.records().count(), second.records().count());
    }
}

/// Rust tests for the staged compression: a compressed builder over a single buffer stages its
/// records uncompressed and compresses them as one block once closed for appends
/// ([`PendingCompression`]): on the CPU pool when they are at least
/// `cpu_pool::MIN_COMPRESSION_JOB_BYTES` or when the producer starts them there, otherwise in
/// place by `close()`, which writes the result after the header.
#[cfg(test)]
mod staged_compression_tests {
    use std::io::Read;

    use super::*;
    use crate::common::record::internal::Record;

    const CAPACITY: usize = 4096;

    /// The compressed codecs the build enables.
    fn all_codecs() -> Vec<Compression> {
        [
            Compression::gzip().build(),
            Compression::snappy().build(),
            Compression::lz4().build(),
            Compression::zstd().build(),
        ]
        .into_iter()
        .filter(|compression| Compression::is_enabled(compression.compression_type()))
        .collect()
    }

    /// The codecs the builder stages: every enabled one.
    fn compressions() -> Vec<Compression> {
        all_codecs()
    }

    /// Closes `builder` for appends and starts the compression of its staged records on the CPU
    /// pool, as the producer does for a node with enough staged bytes.
    fn start_on_pool(builder: &mut MemoryRecordsBuilder) -> Arc<PendingCompression> {
        let pending = builder
            .close_for_record_appends_deferring_compression()
            .expect("records to compress");
        PendingCompression::start_group(vec![Arc::clone(&pending)]);
        pending
    }

    /// Every codec stages its records.
    #[test]
    fn test_every_codec_stages_its_records() {
        for compression in all_codecs() {
            let mut builder = builder(&compression);
            append_records(&mut builder);
            assert!(builder.staged().is_some(), "{compression:?}");
            assert!(matches!(builder.append_stream, AppendState::Staged(_)), "{compression:?}");
        }
    }

    /// Fewer staged bytes than `cpu_pool::MIN_COMPRESSION_JOB_BYTES`: closing for appends starts no
    /// pool job and leaves the compression pending, not started; `close()` compresses the records in
    /// place, into the batch's own buffer, with the bytes one write through the codec gives, and the
    /// batch decodes to the records appended.
    #[test]
    fn test_small_batch_closed_for_appends_is_compressed_in_place() {
        for compression in compressions() {
            let mut builder = builder(&compression);
            let allocation = buffer_address(&builder);
            append_records(&mut builder);
            PendingCompression::take_started_groups_on_this_thread();
            builder.close_for_record_appends();
            assert!(
                PendingCompression::take_started_groups_on_this_thread().is_empty(),
                "{compression:?}: no job"
            );
            let pending = builder.pending_compression().expect("closed for appends");
            assert!(pending.staged_size().is_some(), "{compression:?}: not started");
            assert_eq!(None, builder.compressed_size_in_bytes(), "{compression:?}");
            assert!(builder.is_full());
            assert!(!builder.has_room_for(0, Some(b"k"), Some(b"v"), &[]));
            let before = PendingCompression::inline_takes_on_this_thread();
            let records = builder.build();
            assert_eq!(before + 1, PendingCompression::inline_takes_on_this_thread(), "{compression:?}");
            assert!(builder.pending_compression().is_none());
            assert_eq!(allocation, records.buffer().as_ptr(), "{compression:?}");
            assert_records(&records, &compression);
            let header = builder.batch_header_size_in_bytes;
            assert_eq!(
                compressed_in_one_write(&compression),
                &records.buffer()[header..],
                "{compression:?}"
            );
            assert_eq!(records.size_in_bytes(), builder.estimated_size_in_bytes());
        }
    }

    /// At least `cpu_pool::MIN_COMPRESSION_JOB_BYTES` staged: closing for appends starts one pool
    /// job for the batch, and `close()` takes its result, which decodes to the records.
    #[tokio::test]
    async fn test_batch_of_the_minimum_starts_a_job_when_closed_for_appends() {
        const VALUE: usize = 1000;
        let count = cpu_pool::MIN_COMPRESSION_JOB_BYTES / VALUE + 1;
        for compression in compressions() {
            let capacity = 2 * cpu_pool::MIN_COMPRESSION_JOB_BYTES;
            let mut builder = builder_with_capacity(&compression, capacity);
            for i in 0..count {
                builder.append(i as i64, Some(b"k"), Some(&[b'v'; VALUE]), &[]);
            }
            PendingCompression::take_started_groups_on_this_thread();
            builder.close_for_record_appends();
            assert_eq!(
                vec![1],
                PendingCompression::take_started_groups_on_this_thread(),
                "{compression:?}"
            );
            let pending = Arc::clone(builder.pending_compression().unwrap());
            pending.wait().await;
            let before = PendingCompression::inline_takes_on_this_thread();
            let records = builder.build();
            assert_eq!(before, PendingCompression::inline_takes_on_this_thread(), "taken from the pool");
            assert_eq!(count, records.records().count(), "{compression:?}");
            assert!(records.records().all(|record| record.value() == Some(&[b'v'; VALUE][..])));
        }
    }

    /// The bytes reserved from it.
    struct Budget(std::sync::atomic::AtomicI64);

    impl crate::common::record::internal::StagingBudget for Budget {
        fn try_reserve_staging(&self, bytes: usize) -> bool {
            self.0.fetch_add(bytes as i64, std::sync::atomic::Ordering::SeqCst);
            true
        }
        fn release_staging(&self, bytes: usize) {
            self.0.fetch_sub(bytes as i64, std::sync::atomic::Ordering::SeqCst);
        }
    }

    /// A batch compressed in place holds its staging charge while closed for appends, as no job
    /// has compressed its records, and gives it back once `close()` compresses them, or once it is
    /// aborted.
    #[test]
    fn test_staging_charge_released_when_compressed_in_place_or_aborted() {
        use crate::common::record::internal::StagingBudget;
        use std::sync::atomic::{AtomicI64, Ordering};

        for compression in compressions() {
            for abort in [false, true] {
                // A charge holding one step, reserved with the buffer.
                let budget = Arc::new(Budget(AtomicI64::new(100)));
                let charge = StagingCharge::with_reserved(Arc::clone(&budget) as Arc<dyn StagingBudget>, 100, 100);
                let mut builder = builder(&compression);
                builder.set_staging_charge(charge);
                assert_eq!(Some(100), builder.staging_reserved(), "{compression:?}");
                assert!(builder.reserve_staging(Some(b"k"), Some(&[b'v'; 1000]), &[]));
                builder.append(1_700_000_000_000, Some(b"k"), Some(&[b'v'; 1000]), &[]);
                let charged = budget.0.load(Ordering::SeqCst);
                assert!(charged >= 1000, "{compression:?}: {charged}");
                builder.close_for_record_appends();
                assert_eq!(charged, budget.0.load(Ordering::SeqCst), "{compression:?}: still staged");
                if abort {
                    builder.abort();
                } else {
                    let records = builder.build();
                    assert_eq!(1, records.records().count(), "{compression:?}");
                }
                assert_eq!(0, budget.0.load(Ordering::SeqCst), "{compression:?}, abort {abort}");
            }
        }
    }

    /// Aborting a batch compressed in place, with or without closing it for appends first, leaves
    /// the buffer reset to the batch's start and nothing pending, without compressing.
    #[test]
    fn test_abort_without_a_job_never_compresses() {
        for compression in compressions() {
            for close_for_appends_first in [true, false] {
                let mut builder = builder(&compression);
                append_records(&mut builder);
                if close_for_appends_first {
                    builder.close_for_record_appends();
                }
                let before = PendingCompression::inline_takes_on_this_thread();
                builder.abort();
                assert_eq!(before, PendingCompression::inline_takes_on_this_thread(), "never compressed");
                assert!(builder.pending_compression().is_none());
                assert_eq!(0, builder.buffer().unwrap().len(), "{compression:?}");
            }
        }
    }

    fn builder_with_capacity(compression: &Compression, capacity: usize) -> MemoryRecordsBuilder {
        MemoryRecordsBuilder::with_default(
            BytesMut::with_capacity(capacity),
            0,
            RecordBatch::CURRENT_MAGIC_VALUE,
            compression.clone(),
            TimestampType::CreateTime,
            0,
            RecordBatch::NO_TIMESTAMP,
            RecordBatch::NO_PRODUCER_ID,
            RecordBatch::NO_PRODUCER_EPOCH,
            RecordBatch::NO_SEQUENCE,
            false,
            false,
            RecordBatch::NO_PARTITION_LEADER_EPOCH,
            capacity,
        )
    }

    fn builder(compression: &Compression) -> MemoryRecordsBuilder {
        MemoryRecordsBuilder::with_default(
            BytesMut::with_capacity(CAPACITY),
            0,
            RecordBatch::CURRENT_MAGIC_VALUE,
            compression.clone(),
            TimestampType::CreateTime,
            0,
            RecordBatch::NO_TIMESTAMP,
            RecordBatch::NO_PRODUCER_ID,
            RecordBatch::NO_PRODUCER_EPOCH,
            RecordBatch::NO_SEQUENCE,
            false,
            false,
            RecordBatch::NO_PARTITION_LEADER_EPOCH,
            CAPACITY,
        )
    }

    fn key(i: u8) -> Vec<u8> {
        format!("key-{i}").into_bytes()
    }

    fn value(i: u8) -> Vec<u8> {
        format!("value-{i}-{}", "x".repeat(i as usize * 3)).into_bytes()
    }

    fn append_records(builder: &mut MemoryRecordsBuilder) {
        for i in 0..20u8 {
            builder.append(1_700_000_000_000 + i as i64, Some(&key(i)), Some(&value(i)), &[]);
        }
    }

    fn assert_records(records: &MemoryRecords, compression: &Compression) {
        let batches: Vec<_> = records.batches().collect();
        assert_eq!(1, batches.len(), "{compression:?}");
        assert_eq!(compression.compression_type(), batches[0].compression_type());
        let decoded: Vec<_> = records.records().collect();
        assert_eq!(20, decoded.len(), "{compression:?}");
        for (i, record) in decoded.iter().enumerate() {
            let i = i as u8;
            assert_eq!(i as i64, record.offset());
            assert_eq!(1_700_000_000_000 + i as i64, record.timestamp());
            assert_eq!(Some(&key(i)[..]), record.key());
            assert_eq!(Some(&value(i)[..]), record.value());
        }
    }

    /// The records of an uncompressed batch of the same records: what the staging buffer holds.
    fn uncompressed_records() -> Vec<u8> {
        let mut plain = builder(&Compression::none().build());
        append_records(&mut plain);
        let records = plain.build();
        let header =
            AbstractRecords::record_batch_header_size_in_bytes(RecordBatch::CURRENT_MAGIC_VALUE, CompressionType::None);
        records.buffer()[header..].to_vec()
    }

    /// One write of the uncompressed records through a fresh encoder.
    fn compressed_in_one_write(compression: &Compression) -> Vec<u8> {
        let mut writer = compression
            .wrap_for_output(Vec::new(), RecordBatch::CURRENT_MAGIC_VALUE)
            .unwrap();
        writer.write_all(&uncompressed_records()).unwrap();
        writer.finish().unwrap()
    }

    /// Closed without closing for appends first: `close()` compresses the staged records on the
    /// caller, and the batch decodes to the records appended. The record bytes after the header
    /// are those one write through the codec gives, and they decompress to the uncompressed
    /// batch's records.
    #[test]
    fn test_staged_batch_closed_directly_decodes_to_the_records() {
        for compression in compressions() {
            let mut builder = builder(&compression);
            append_records(&mut builder);
            assert!(builder.pending_compression().is_none());
            let records = builder.build();
            assert_records(&records, &compression);

            let header = builder.batch_header_size_in_bytes;
            let compressed = &records.buffer()[header..];
            assert_eq!(compressed_in_one_write(&compression), compressed, "{compression:?}");
            let mut decompressed = Vec::new();
            compression
                .wrap_for_input(compressed, RecordBatch::CURRENT_MAGIC_VALUE)
                .unwrap()
                .read_to_end(&mut decompressed)
                .unwrap();
            assert_eq!(uncompressed_records(), decompressed, "{compression:?}");
        }
    }

    /// Closed for appends and started on the pool: the records compress there, the builder is full and
    /// refuses appends, and `close()` takes the result, giving the same bytes as compressing on
    /// the caller. Before `close()`, the size the pool reports is the size of the closed batch.
    #[tokio::test]
    async fn test_staged_batch_compressed_on_the_pool_matches_the_inline_batch() {
        for compression in compressions() {
            let mut inline = builder(&compression);
            append_records(&mut inline);
            let inline = inline.build();

            let mut pooled = builder(&compression);
            append_records(&mut pooled);
            start_on_pool(&mut pooled);
            assert!(pooled.is_full());
            assert!(!pooled.has_room_for(0, Some(b"k"), Some(b"v"), &[]));
            assert!(!pooled.is_closed(), "closed for appends only");
            let pending = Arc::clone(pooled.pending_compression().expect("compressing"));
            // Closing for appends again changes nothing.
            pooled.close_for_record_appends();
            assert!(Arc::ptr_eq(&pending, pooled.pending_compression().unwrap()));
            pending.wait().await;
            let size = pooled.compressed_size_in_bytes().expect("compressed");

            let before = PendingCompression::inline_takes_on_this_thread();
            let records = pooled.build();
            assert_eq!(before, PendingCompression::inline_takes_on_this_thread(), "taken from the pool");
            assert!(pooled.pending_compression().is_none());
            assert_eq!(size, records.size_in_bytes());
            assert_eq!(size, pooled.estimated_size_in_bytes());
            assert_eq!(inline.buffer(), records.buffer(), "{compression:?}");
            assert_records(&records, &compression);
        }
    }

    /// The address of the builder's single buffer.
    fn buffer_address(builder: &MemoryRecordsBuilder) -> *const u8 {
        match builder.buffer_stream() {
            ByteBufferOutputStream::Single(buffer) => buffer.as_ptr(),
            ByteBufferOutputStream::Frozen(buffer) => buffer.as_ptr(),
            ByteBufferOutputStream::Chunked(_) => unreachable!("a single-buffer builder"),
        }
    }

    /// The pool compresses into the batch's own buffer: the closed batch is a view of the buffer
    /// the builder was given, with no separate copy of the compressed records, both when the pool
    /// compressed it and when `close()` compressed it itself.
    #[tokio::test]
    async fn test_compressed_records_are_written_into_the_batch_buffer() {
        for compression in compressions() {
            for pooled in [true, false] {
                let mut builder = builder(&compression);
                let allocation = buffer_address(&builder);
                append_records(&mut builder);
                assert_eq!(allocation, buffer_address(&builder), "staging leaves the buffer alone");
                if pooled {
                    start_on_pool(&mut builder).wait().await;
                }
                let records = builder.build();
                assert_eq!(allocation, records.buffer().as_ptr(), "{compression:?}, pooled {pooled}");
                assert_records(&records, &compression);
            }
        }
    }

    /// While the pool holds the buffer, `buffer()` takes it back compressed and `take_buffer()`
    /// takes it back for the pool, the same allocation either way, and the batch still builds or
    /// aborts correctly.
    #[tokio::test]
    async fn test_buffer_lent_to_the_pool_is_taken_back() {
        for compression in compressions() {
            let mut builder = builder(&compression);
            let allocation = buffer_address(&builder);
            append_records(&mut builder);
            start_on_pool(&mut builder);
            let header = builder.batch_header_size_in_bytes;
            let expected = compressed_in_one_write(&compression);
            let buffer = builder.buffer().unwrap();
            assert_eq!(allocation, buffer.as_ptr());
            assert_eq!(&expected[..], &buffer[header..], "{compression:?}");
            assert!(builder.pending_compression().is_none());
            let records = builder.build();
            assert_records(&records, &compression);

            let mut builder = self::builder(&compression);
            let allocation = buffer_address(&builder);
            append_records(&mut builder);
            start_on_pool(&mut builder);
            let taken = builder.take_buffer();
            assert_eq!(allocation, taken.as_ptr(), "the pooled buffer comes back");
            assert!(taken.capacity() >= CAPACITY);
            assert!(builder.pending_compression().is_none());
        }
    }

    /// Appending to a builder closed for appends panics with Java's message, as after a close.
    #[test]
    fn test_append_after_close_for_record_appends_panics() {
        for compression in compressions() {
            let mut builder = builder(&compression);
            append_records(&mut builder);
            builder.close_for_record_appends();
            let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                builder.append(1_700_000_000_000, Some(b"k"), Some(b"v"), &[]);
            }));
            let payload = result.expect_err("append after close_for_record_appends");
            assert_eq!(
                Some(&"Tried to append a record, but MemoryRecordsBuilder is closed for record appends"),
                payload.downcast_ref::<&str>()
            );
        }
    }

    /// `abort` drops the staged records without compressing them, and a batch aborted while its
    /// records compress gives up on the result.
    #[tokio::test]
    async fn test_abort_never_compresses() {
        for compression in compressions() {
            let mut builder = builder(&compression);
            append_records(&mut builder);
            builder.abort();
            assert!(builder.pending_compression().is_none());
            assert_eq!(0, builder.buffer().unwrap().len());

            let mut builder = self::builder(&compression);
            append_records(&mut builder);
            let pending = start_on_pool(&mut builder);
            builder.abort();
            assert!(builder.pending_compression().is_none());
            // Cancelled, or, when a pool thread had already started on it, finished for nobody.
            tokio::time::timeout(std::time::Duration::from_secs(10), pending.wait())
                .await
                .expect("an aborted compression ends");
            assert_eq!(0, builder.buffer().unwrap().len());
        }
    }

    /// An empty staged batch has nothing to compress: closing it for appends starts no job, and
    /// it builds to empty records.
    #[test]
    fn test_empty_staged_batch_starts_no_compression() {
        for compression in compressions() {
            let mut builder = builder(&compression);
            builder.close_for_record_appends();
            assert!(builder.pending_compression().is_none());
            assert!(builder.is_full());
            assert_eq!(0, builder.build().size_in_bytes());
        }
    }

    /// A batch reopened to rewrite its producer state after a pooled compression keeps its
    /// records.
    #[tokio::test]
    async fn test_reopen_after_pooled_compression_keeps_the_records() {
        for compression in compressions() {
            let mut builder = builder(&compression);
            append_records(&mut builder);
            start_on_pool(&mut builder).wait().await;
            drop(builder.build());
            builder.reopen_and_rewrite_producer_state(42, 7, 0, false);
            let records = builder.build();
            assert_eq!(42, records.batches().next().unwrap().producer_id());
            assert_records(&records, &compression);
        }
    }
}
