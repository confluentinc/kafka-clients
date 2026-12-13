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

//! `CompletedFetch` — per-partition batch state and record iteration.
//!
//! Translated from
//! `org.apache.kafka.clients.consumer.internals.CompletedFetch`.
//!
//! **THIS IS THE ZERO-COPY HOT PATH** per `consumer-threading.md` §27.
//!
//! Per-record allocation budget (expected, asserted in Phase 7b's
//! `FetchCollector` allocation test): only the user-supplied
//! `Deserializer<T>` allocations for the key and value `T`, plus the
//! `RecordHeaders` clone (which §27 explicitly allows in Milestone-8), plus,
//! for a compressed batch, one output buffer per chunk of batches for the
//! records read ahead of the cursor, and past that buffer the buffer each record is decompressed
//! into, the one Java allocates per record, which §27 does not allow
//! ([`RecordStream`] says why it is taken).
//! Specifically preserved here:
//!
//! - `partition_data.records: Option<Vec<u8>>` arrives owning the fetch
//!   payload. We never call `.clone()` or `Bytes::copy_from_slice` on it; on
//!   first batch access the buffer is *moved* (not copied) into the cursor's
//!   `MemoryRecords`, which then becomes the single canonical owner of the
//!   record bytes (Java's `recordsOrFail` is the analog).
//! - `topic_arc: Arc<str>` is allocated ONCE per `CompletedFetch` from
//!   `partition.topic()` and cloned cheaply per `ConsumerRecord` — no
//!   `String::from_utf8` or `Arc::from(&str)` per record.
//! - Per-record reads go through `peek_current_record`, which parses a
//!   borrowing `DefaultRecordRef` directly out of the batch's record bytes
//!   on demand — the key and value bytes are `&[u8]` slices into the fetch
//!   buffer (or, for compressed batches, into the buffer the record was
//!   decompressed into). We never copy key/value bytes out of the buffer;
//!   the only deep copy of record payload is whatever the user's
//!   `Deserializer<T>` does internally.
//! - Headers are owned per the milestone-8 §27 ruling (`RecordHeaders` built
//!   from `DefaultRecordRef::headers()`, the single owned-copy point); a
//!   future revisit may borrow.
//! - No per-record `tokio::spawn`. The whole struct is sync.
//! - Iteration is lazy via a `BatchCursor`: records are decoded one at a
//!   time, on demand, by walking the current batch's record bytes with a
//!   byte cursor. We never materialize a `Vec<DefaultRecord>` of owned
//!   copies — neither across batches nor within a batch. Batches of a codec
//!   the CPU pool decompresses, gzip only (`cpu_pool::decompresses`: snappy,
//!   lz4 and zstd decompress faster than a pool job hands off, so the cursor
//!   reads them, as without a pool, a batch of theirs ending a run like an
//!   uncompressed one), are decompressed off the application's task: as soon as the fetch is
//!   offered the CPU pool, queued or being read, its run of compressed
//!   batches is split into up to [`DECODE_AHEAD_MAX_CHUNKS`] chunks of
//!   consecutive batches of at least [`DECODE_AHEAD_MIN_CHUNK_BYTES`] on the
//!   wire ([`DecodeRun`]), one job per chunk ([`ChunkDecode`]) decoding
//!   them in parallel. A chunk's job walks its batches in order, checks each
//!   batch's CRC and decompresses its records into the chunk's one output
//!   buffer, up to [`DECODE_AHEAD_MAX_BYTES`] for the whole chunk, the
//!   records being slices of it; it keeps one small entry per batch (the CRC
//!   verdict and the batch's records, or the stream it stopped in). The
//!   cursor reads the rest one record at a time, as `poll()` asks for them,
//!   the way Java's `streamingIterator` reads them ([`RecordStream`]), each
//!   into a buffer of its own. A fetch holding
//!   [`DECODE_AHEAD_MIN_CHUNK_BYTES`] or less from a batch to its end has
//!   those batches read by the cursor alone, as it reaches them, and so is a
//!   batch whose chunk no pool thread has started by then: the cursor waits
//!   only for a chunk that is running, and a chunk is read as soon as its
//!   job ends, whatever the later chunks are doing. A whole batch is never
//!   decompressed into one buffer, since a few kilobytes of compressed data
//!   can expand to gigabytes.
//!
//! # READ_COMMITTED
//!
//! Fully translated as of Milestone 11 Phase 8. `containsAbortMarker`
//! (`CompletedFetch#containsAbortMarker`) is [`CompletedFetch::contains_abort_marker`],
//! which parses the first record of a control batch through
//! [`ControlRecordType`], and an ABORT marker drops the producer id from
//! `aborted_producer_ids` before `isBatchAborted` is consulted — Java's order
//! in `CompletedFetch#nextFetchedRecord`.
//!
//! Phase 7a had deferred this, returning `Error::unsupported_version` on
//! any control batch from an already-aborted producer id, and recorded the gap
//! as low-impact: "production readers will hit it only if their producers reuse
//! producer IDs after an abort, which is rare". **That assessment was wrong,
//! and the Phase-8 broker integration test
//! `test_aborted_transaction_records_are_discarded` is what falsified it.**
//!
//! The true trigger is narrower to state and far wider in effect: **any
//! `read_committed` fetch that reached an ABORT marker at all.** The removed
//! guard sat *after* `consume_aborted_transactions_up_to`, and the ABORT marker
//! batch is itself a control batch carrying the aborted transaction's own
//! producer id — which that call has just inserted, since the response's
//! `AbortedTransaction.first_offset` is ≤ the marker's `last_offset` by
//! construction. So the bail fired on the marker of the very transaction just
//! skipped, in the same fetch. No producer-id reuse and no later commit were
//! needed: a single aborted transaction with nothing after it was enough, as was
//! an empty aborted transaction whose marker is its only batch. `read_committed`
//! was unusable on any partition that had ever had an abort.
//!
//! Producer-id stability is the rebuttal of Phase 7a's *stated premise* — a
//! producer id is allocated once per incarnation and is stable across that
//! producer's transactions, so "reuse" is what every transactional producer does
//! — but it is not the description of the trigger, and an earlier revision of
//! this comment let it stand as one. The lesson is about the shape of the claim
//! rather than the branch: "rare" was asserted about a *client* behaviour
//! without checking what the client actually does.

use std::any::Any;
use std::collections::{BinaryHeap, VecDeque};
use std::io::{self, BufRead, Read};
use std::panic::{AssertUnwindSafe, catch_unwind, resume_unwind};
use std::pin::pin;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use bytes::Buf;
use log::{debug, error};
use rustc_hash::FxHashSet;
use tokio::sync::Notify;

use crate::common::Error;
use crate::common::InvalidRecordError;
use crate::common::IsolationLevel;
use crate::common::KafkaError;
use crate::common::TopicPartition;
use crate::common::compress::{Compression, DecompressingReader};
use crate::common::errors::DeserializationErrorOrigin;
use crate::common::errors::RecordDeserializationError;
use crate::common::header::RecordHeaders;
use crate::common::protocol::Errors;
use crate::common::record::TimestampType;
use crate::common::record::internal::{
    AbstractRecords, ByteBufferLogInputStream, CompressionType, ControlRecordType, DefaultRecord, DefaultRecordBatch,
    DefaultRecordBatchRef, DefaultRecordRef, MemoryRecords, RecordBatch, RecordVersion,
};
use crate::common::serialization::DynDeserializer;
use crate::common::utils::internals::BufferSupplier;
use crate::common::utils::internals::ByteUtils;
use crate::common::utils::internals::ChunkedBytesStream;
use crate::common::utils::internals::cpu_pool;
use crate::consumer::internals::FetchConfig;
use crate::consumer::internals::FetchMetricsAggregator;
use crate::consumer::internals::SubscriptionState;
use crate::consumer::{ConsumerRecord, ConsumerRecordOptionsBuilder};
use crate::fetch_response_data::{AbortedTransaction, PartitionData};

/// Sentinel value: a partition leader epoch that is unknown / unset.
const NO_PARTITION_LEADER_EPOCH: i32 = -1;

/// The most room a compressed record is given before its bytes have arrived
/// ([`RecordStream::read_record`]). Java allocates a record's declared size at
/// once (`ByteBuffer.allocate(sizeOfBodyInBytes)`, `DefaultRecord#readFrom(InputStream,long,long,int,Long,int)`),
/// trusting the size up to `maxRecordBodySize`; a record declared bigger than
/// this grows as its bytes are decompressed instead, so a forged size costs no
/// more than the bytes behind it, and in Rust a failed allocation aborts the
/// process where Java throws `OutOfMemoryError`.
const MAX_RECORD_PREALLOCATION: usize = 64 * 1024;

/// The most bytes a record's size field takes: a varint holding an `i32`.
const MAX_RECORD_SIZE_LENGTH: usize = 5;

/// A min-heap wrapper that orders `AbortedTransaction`s by `first_offset`
/// ascending — matches Java's `PriorityQueue` with `Comparator.comparingLong`.
#[derive(Clone, Debug)]
struct AbortedTxnByFirstOffset(AbortedTransaction);

impl PartialEq for AbortedTxnByFirstOffset {
    fn eq(&self, other: &Self) -> bool {
        self.0.first_offset == other.0.first_offset
    }
}
impl Eq for AbortedTxnByFirstOffset {}
impl Ord for AbortedTxnByFirstOffset {
    fn cmp(&self, other: &Self) -> std::cmp::Ordering {
        // Reverse so BinaryHeap (max-heap) yields smallest first_offset first.
        other.0.first_offset.cmp(&self.0.first_offset)
    }
}
impl PartialOrd for AbortedTxnByFirstOffset {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(other))
    }
}

/// Snapshot of the metadata of the current batch the cursor is on. Captures
/// the fields the per-record path needs after the iter_records borrow is
/// dropped.
#[derive(Clone, Debug)]
struct BatchMetadata {
    base_offset: i64,
    base_timestamp: i64,
    base_sequence: i32,
    /// The batch's log-append timestamp (max timestamp), used when
    /// `timestamp_type == LogAppendTime` to override per-record timestamps.
    last_offset_timestamp: i64,
    last_offset: i64,
    next_offset: i64,
    timestamp_type: TimestampType,
    partition_leader_epoch: i32,
    is_control_batch: bool,
    is_transactional: bool,
    has_producer_id: bool,
    producer_id: i64,
    magic: i8,
}

/// A batch of records returned for a single partition by a fetch request.
///
/// Corresponds to
/// `org.apache.kafka.clients.consumer.internals.CompletedFetch`.
#[doc(alias = "org.apache.kafka.clients.consumer.internals.CompletedFetch")]
pub(crate) struct CompletedFetch {
    /// The partition this batch belongs to.
    pub(crate) partition: TopicPartition,
    /// Topic name as `Arc<str>` — allocated once at construction time
    /// from `partition.topic()` and cloned cheaply (atomic pointer bump)
    /// per emitted `ConsumerRecord`. Mirrors `consumer-threading.md` §27.
    topic_arc: Arc<str>,
    /// Raw response data — owns the byte buffer. Borrowed by the cursor.
    pub(crate) partition_data: PartitionData,

    /// Subscription state used for `move_partition_to_end` on drain.
    subscriptions: Option<Arc<Mutex<SubscriptionState>>>,
    /// The pool compressed batches' read buffers come from and go back to:
    /// Java's `CompletedFetch#decompressionBufferSupplier`.
    decompression_buffer_supplier: Arc<BufferSupplier>,

    /// In-progress batch iteration state. Lazily initialized on first
    /// `fetch_records` call so that empty fetches incur no setup cost.
    cursor: Option<BatchCursor>,
    /// The next compressed batches, being decoded ahead of the cursor on the
    /// CPU pool ([`ChunkDecode`]), in batch order: consecutive batches from
    /// the one the cursor installs next, in chunks decoded by one job each
    /// ([`DecodeRun`]), each chunk started once the fetch is given a slot of
    /// its consumer's [`DecodeBudget`]. Kept here rather than in a
    /// `fetch_records` future, so a call dropped while it waits for a
    /// decoding loses nothing.
    decode_ahead: VecDeque<DecodeAhead>,
    /// The consumer's budget of decodings ahead, given by the [`FetchBuffer`]
    /// the fetch is added to; without one the fetch decodes nothing ahead and
    /// its cursor reads every batch itself.
    decode_budget: Option<Arc<DecodeBudget>>,
    /// How the run of decodable batches the fetch decodes ahead is split into
    /// chunks, computed once when the run starts, so the chunks a fetch
    /// starts later, once it gets a slot, keep the same marks.
    decode_run: Option<DecodeRun>,
    /// The start of a batch no chunk is decoded ahead from, as it is not
    /// decodable ([`DecodeAhead::decodable`]), the fetch holds
    /// [`DecodeBudget::min_chunk_bytes`] or less from it to its end, or the
    /// chunk from it, cut short by a batch that is not decodable, holds that
    /// or less, so the fetch does not parse its headers again each time it
    /// is offered a slot.
    undecodable_batch: Option<usize>,
    /// The start of a batch whose chunk is decoded ahead, so the fetch does
    /// not walk the chunk's headers again each time it is offered a slot.
    decodable_chunk: Option<usize>,
    /// Set while the fetch is parked because its partition is paused
    /// ([`Self::park_decode_ahead`]): it decodes nothing ahead until the
    /// application reads it again.
    decode_parked: bool,
    /// Whether the [`FetchBuffer`] holding the fetch counts it among the
    /// fetches that want a decode slot (`FetchBuffer::top_up_decodes`). Set
    /// and cleared only by the buffer, together with its count.
    pub(super) counted_as_wanting_decode_slot: bool,
    /// How many chunk jobs were started ahead of the cursor, how many
    /// batches it installed as a pool thread read them ahead, how many it
    /// claimed before a pool thread started them and read itself, and how
    /// many it read itself as their chunk's job left them to it at the
    /// chunk's cap, so a test can tell which path a batch took.
    #[cfg(test)]
    decodes_started: usize,
    #[cfg(test)]
    decoded_ahead_batches: usize,
    #[cfg(test)]
    decodes_claimed: usize,
    #[cfg(test)]
    decodes_left_to_cursor: usize,
    /// Test seam: whether the cursor claims a decoding no pool thread has
    /// started, as it always does outside tests. Off, it waits for the pool
    /// as for a running decoding, so a test reads a batch decoded ahead
    /// whoever would win the race; the tests of the claim turn it on.
    #[cfg(test)]
    claims_unstarted_decodes: bool,

    /// Per-batch READ_COMMITTED state.
    ///
    /// FxHash (non-cryptographic) keyed by the internal producer id (`i64`);
    /// checked per record on the abort path. The keys are not
    /// attacker-controlled, so SipHash buys nothing here (Phase 25).
    aborted_producer_ids: FxHashSet<i64>,
    aborted_transactions: BinaryHeap<AbortedTxnByFirstOffset>,

    /// Cached deserialization exception for retry semantics. Java
    /// re-raises on every call until the user seeks past the offset.
    cached_record_error: Option<Error>,
    corrupt_last_record: bool,

    /// Stats. `drain()` reports these to the per-response
    /// [`FetchMetricsAggregator`] (Java `recordAggregatedMetrics`) — once per
    /// partition, NEVER per record. The per-record loop only increments these
    /// `i32`s (no `Sensor.record`, no alloc). `drain()` also consults
    /// `bytes_read` to decide whether to nudge `move_partition_to_end`.
    records_read: i32,
    bytes_read: i32,

    /// Per-response metric aggregator shared across this fetch's partitions.
    /// `None` for the lightweight test / [`FetchBuffer`] constructor that has no
    /// metrics wiring; `drain()` records the partition's totals exactly once.
    metric_aggregator: Option<Arc<FetchMetricsAggregator>>,

    /// Offset the next fetch should start at.
    next_fetch_offset: i64,
    /// Last partition-leader epoch we observed (used by Phase 7b's
    /// FetchCollector to update SubscriptionState).
    last_epoch: Option<i32>,
    /// Whether `drain` has been called. Java declares it `volatile`
    /// (KAFKA-15529) because the background thread reads it through
    /// `FetchBuffer.bufferedPartitions()` while the application thread works on
    /// the fetch. Here the background task reads it only under the
    /// [`FetchBuffer`] mutex, and the collector puts the fetch back under that
    /// mutex after the position update, so a plain `bool` suffices.
    is_consumed: bool,
    /// Whether iteration reached the end of the records. Set where Java used to
    /// call `drain()` directly; [`FetchCollector`] drains an exhausted fetch
    /// only after it has advanced the subscription position, so `is_consumed`
    /// never reads `true` next to a stale position (KAFKA-15529).
    ///
    /// [`FetchCollector`]: super::FetchCollector
    exhausted: bool,
    /// Whether the cursor has been positioned at the first batch.
    initialized: bool,

    /// Test seam standing in for Java's Mockito `spy(completedFetch)` +
    /// `doAnswer(...).when(completedFetch).drain()`: runs at every
    /// [`Self::drain`] call, before the real body, so a test can observe the
    /// state at the moment of the drain (`FetchCollectorTest
    /// .testPositionUpdatedBeforeDrainOnExhaustedFetch`).
    #[cfg(test)]
    pub(crate) on_drain_for_test: Option<Box<dyn FnMut() + Send>>,

    /// DIAGNOSTIC (not in Java): instant this `CompletedFetch` was constructed
    /// on the background task (when the fetch response was received). Logged
    /// under the `fetch_diag` target when the app first touches this fetch in
    /// `FetchCollector::initialize`, to measure the bg-receipt -> app-delivery
    /// handoff (FetchBuffer drain depth). `None` when `fetch_diag` is disabled.
    pub(crate) created_at: Option<std::time::Instant>,
}

/// Cursor through the batches and records inside a [`CompletedFetch`].
///
/// Owns the `MemoryRecords` *moved* out of the partition's `records` buffer —
/// there is no copy of the fetch payload (§27 "one buffer"). That buffer is
/// the single canonical owner of the record bytes; individual records are
/// parsed as borrowing [`DefaultRecordRef`]s pointing into it, and batch
/// headers are parsed in place via [`DefaultRecordBatchRef`] — no per-record
/// and no per-batch copy.
#[derive(Debug)]
struct BatchCursor {
    /// Records buffer moved out of `partition_data.records` exactly once
    /// per `CompletedFetch` (no clone).
    memory_records: MemoryRecords,
    /// Absolute byte offset of the next batch header in
    /// `memory_records.buffer()`. Advanced incrementally as each batch is
    /// consumed (NOT recomputed from 0), so locating the next batch is O(1).
    /// `None` means iteration has terminated.
    next_batch_start: Option<usize>,
    /// Metadata of the batch we're currently iterating; `None` before the
    /// first batch is loaded.
    current_batch: Option<BatchMetadata>,
    /// Where the current batch's record bytes live, and how to decode the
    /// next record. The key/value/header bytes of each record are borrowed
    /// from this source — never copied.
    record_source: RecordSource,
    /// Byte offset of the next record to decode, relative to the start of
    /// the current batch's record section. Unused for a compressed batch,
    /// whose stream holds the current record in a buffer of its own instead.
    record_byte_offset: usize,
    /// Number of records left to decode in the current batch.
    records_remaining: i32,
}

/// Where the current batch's record bytes come from. Uncompressed batches
/// borrow their bytes directly from the cursor's `MemoryRecords` buffer (we
/// remember the byte range so we don't re-walk the batch iterator per
/// record). Compressed batches are decompressed one record at a time.
#[derive(Debug)]
enum RecordSource {
    /// No record bytes held: no batch loaded yet, the current batch was
    /// exhausted and released by [`CompletedFetch::maybe_close_record_stream`],
    /// or iteration finished.
    None,
    /// Uncompressed: record bytes are `memory_records.buffer()[range]`.
    Borrowed(std::ops::Range<usize>),
    /// Compressed: records are decompressed ahead of the cursor into a shared
    /// chunk, and past it as the cursor reaches them, each into a refcounted
    /// buffer of its own ([`RecordStream`]), so per-record key/value slices can
    /// be handed out zero-copy via [`bytes::Bytes::slice_ref`] (§27). Boxed, as the
    /// decompressor is large next to the other variants.
    Stream(Box<RecordStream>),
    /// Compressed, read whole ahead of the cursor by its chunk's job
    /// ([`ChunkDecode`]): the batch's records, a slice of the chunk's output,
    /// iterated in place as an uncompressed batch's are.
    Decoded(bytes::Bytes),
}

/// Where a batch's record bytes live *before* the batch is installed: the
/// descriptor [`CompletedFetch::load_next_batch`] carries through the
/// READ_COMMITTED skip and the record-count check, and turns into a
/// [`RecordSource`] only once both have passed. So a compressed batch is not
/// visibly inflated for its count to be refused, nor when it is skipped as
/// aborted: the decoding started ahead of the cursor ([`ChunkDecode`]) is
/// dropped unseen, and reports nothing. Java reads nothing either:
/// `compressedIterator` wraps the records in a decompression stream but reads
/// nothing through it until `RecordIterator`'s constructor
/// has accepted the count (`DefaultRecordBatch#compressedIterator` and the
/// `DefaultRecordBatch.RecordIterator` constructor), and a skipped batch never
/// gets an iterator (`CompletedFetch#nextFetchedRecord`).
#[derive(Debug)]
enum PendingRecordSource {
    /// Uncompressed: the records section is `memory_records.buffer()[range]`,
    /// borrowed as-is once installed.
    Borrowed(std::ops::Range<usize>),
    /// Compressed: the batch's records section, still to be decompressed, and
    /// its codec. The records share the fetch buffer; nothing is copied.
    Compressed {
        records: bytes::Bytes,
        compression_type: CompressionType,
    },
}

/// A compressed batch's records, decompressed one at a time as the cursor
/// reaches them, the way Java's `streamingIterator` reads them.
///
/// This is the state of Java's `DefaultRecordBatch.StreamRecordIterator` —
/// the decompression stream over the batch's records
/// (`DefaultRecordBatch#compressedIterator`) — held by the cursor, which
/// does the counting `RecordIterator` does (DoD #7). Each record is read into
/// a buffer of its own, as Java reads it
/// (`DefaultRecord#readFrom(InputStream,long,long,int,Long,int)`): its size field, then as many bytes as
/// it declares, in one allocation. The record is handed out as a slice of that
/// buffer (§27), which lives for as long as the user holds any of it, so what
/// a batch's records pin once handed out is their own size and nothing more.
/// Single-record batches are common, from producers that send at a low rate
/// per partition and from compacted topics, and a poll can return hundreds of
/// them.
///
/// The stream is read through the codec's [`ChunkedBytesStream`], as Java
/// reads it, with the buffer size Java gives it
/// ([`Compression::decompression_output_size`]): a record's size field is read
/// a byte at a time, and a small record a few bytes at a time, and each such
/// read would otherwise go to the codec. The buffer comes from the fetch's
/// pool and goes back to it when the batch is done, so the batches of a fetch
/// share one buffer, as they do in Java (`CompletedFetch#nextFetchedRecord`).
///
/// The first records of a batch are read ahead of the cursor, on the CPU pool
/// ([`ChunkDecode`]), into the one output of up to [`DECODE_AHEAD_MAX_BYTES`]
/// that the batches of a chunk share, ending on a record boundary
/// ([`Self::read_ahead`]); those records are slices of that output, as an uncompressed batch's records are slices of the
/// fetch buffer (`consumer-threading.md` §27), so they cost one allocation
/// per chunk, not per record. A record the application holds keeps its whole
/// chunk alive, at most [`DECODE_AHEAD_MAX_BYTES`], as an uncompressed record
/// keeps the fetch buffer alive.
///
/// The rest of a bigger batch is read by the cursor, a record at a time, so
/// a compressed batch takes the codec's own state, the read buffer, the chunk
/// and one record, whatever its decompressed size. The whole batch is never
/// decompressed at once: a few kilobytes of compressed data can expand to
/// gigabytes, and in Rust a failed allocation aborts the process where Java
/// throws `OutOfMemoryError`. For the same reason a record read by the cursor
/// is given room for its declared size up front only up to
/// [`MAX_RECORD_PREALLOCATION`]; a bigger one grows as its bytes arrive
/// ([`Self::read_record`]).
///
/// A record the cursor reads past the chunk gets a buffer of its own, which
/// it keeps alive alone. That costs one allocation per record beyond the
/// deserializer's output, Java's cost, and so deviates from
/// `consumer-threading.md` §27, which budgets none for a record's bytes: a
/// shared buffer past the chunk would have to hold the rest of the batch,
/// which the paragraph above rules out.
struct RecordStream {
    /// The decompression stream over the batch's records section, read
    /// through a buffer of the codec's size taken from the fetch's pool, which
    /// gets it back when the stream is dropped. Let go of by
    /// [`Self::read_ahead`] once it has read every record and the stream has
    /// ended or failed, so a batch read ahead whole holds its records and no
    /// codec; nothing reads it after that.
    reader: Option<BatchReader>,
    /// The record last read, its size field first, less what
    /// [`Self::consume`] dropped: the whole record, or as much of it as the
    /// stream held.
    record: bytes::Bytes,
    /// The chunk [`Self::read_ahead`] read records into ahead of the cursor,
    /// on the CPU pool ([`ChunkDecode`]), held until the last of them is
    /// handed out.
    chunk: bytes::Bytes,
    /// Where each record read ahead lies in `chunk`, in stream order, served
    /// by [`Self::next_record`] before it reads the stream.
    prefetched: VecDeque<std::ops::Range<usize>>,
    /// The record [`Self::read_ahead`] read last, in a buffer of its own,
    /// served after `prefetched`: one that did not fit in the chunk, or a size
    /// field the parser is to refuse.
    prefetched_alone: Option<bytes::Bytes>,
    /// Whether `record` was read ahead, so that an `error` or `eof` the
    /// read-ahead met after it is not reported until it is consumed, and its
    /// buffer is not reused for the next record.
    record_prefetched: bool,
    /// Whether `reader` has reached the end of the stream.
    eof: bool,
    /// The error `reader` failed with, kept so that every later read reports
    /// it rather than reading on.
    error: Option<io::Error>,
}

/// The stream a compressed batch's records are decompressed through.
type BatchReader = ChunkedBytesStream<DecompressingReader<io::Cursor<bytes::Bytes>>>;

// A stream is opened and read ahead on a pool thread and handed back to the cursor.
const _: fn() = || {
    fn assert_send<T: Send>() {}
    assert_send::<RecordStream>();
};

impl RecordStream {
    /// Opens the decompression stream over a batch's `records` section, its
    /// read buffer taken from `buffer_supplier`. Reads nothing yet, except
    /// what the codec reads to set itself up (a gzip header).
    fn open(
        records: bytes::Bytes,
        compression_type: CompressionType,
        magic: i8,
        buffer_supplier: Arc<BufferSupplier>,
    ) -> io::Result<Self> {
        let compression = Compression::of(compression_type).build();
        // Defined for every codec; an uncompressed batch's records are borrowed
        // in place and never reach here.
        let buffer_size = compression.decompression_output_size().map_err(io::Error::other)?;
        let reader = compression.wrap_for_input(io::Cursor::new(records), magic)?;
        // Java's `wrapForInput` returns the codec's stream already wrapped
        // (`org.apache.kafka.common.compress.GzipCompression#wrapForInput`,
        // `org.apache.kafka.common.compress.SnappyCompression#wrapForInput`,
        // `org.apache.kafka.common.compress.ZstdCompression#wrapForInput`,
        // `org.apache.kafka.common.compress.Lz4Compression#wrapForInput`), lz4 alone
        // skipping through its own stream. `wrap_for_input` is public and
        // `ChunkedBytesStream` crate-private, so the stream is wrapped here.
        let delegate_skip_to_source_stream = compression_type == CompressionType::Lz4;
        Ok(Self {
            reader: Some(ChunkedBytesStream::new(
                reader,
                buffer_supplier,
                buffer_size,
                delegate_skip_to_source_stream,
            )),
            record: bytes::Bytes::new(),
            chunk: bytes::Bytes::new(),
            prefetched: VecDeque::new(),
            prefetched_alone: None,
            record_prefetched: false,
            eof: false,
            error: None,
        })
    }

    /// Reads up to `records_count` records off the stream into one chunk of
    /// at most `max_bytes`, ending on a record boundary, stopping at the end
    /// of the stream, its failure, or a record not read whole. It makes the
    /// same reads, in the same order, as the cursor's [`Self::next_record`]
    /// calls would, so a record comes out as it would have, and a failure is
    /// reported at the same record: a record the stream fails inside of is
    /// dropped, as `next_record` reports the failure rather than the record,
    /// and one the stream ends inside of is kept as far as it was read, for
    /// the parser to reject.
    ///
    /// A record that does not fit in what is left of `max_bytes`, or for
    /// which the chunk cannot grow (`try_reserve_exact`), is read into a
    /// buffer of its own, as the cursor reads it ([`Self::read_record`]), and
    /// ends the read-ahead; so does a size field the parser is to refuse.
    /// Records past the read-ahead are read by the cursor, one at a time. The
    /// chunk grows by doubling, up to `max_bytes`, so it never takes more room
    /// than that whatever sizes the records declare.
    ///
    /// Once every record is read, the stream is read one byte further, as
    /// [`Self::has_remaining`] reads it at the last record, and let go of when
    /// it has ended or failed, giving its read buffer back to the fetch's
    /// pool: what that byte showed is kept in `eof` and `error`, which is all
    /// the cursor asks of the stream from there. So a batch read ahead whole
    /// holds its records and no codec.
    ///
    /// The records are appended to `chunk`, the output a chunk of batches
    /// shares ([`ChunkDecode`]), and their ranges are in it; `max_bytes`
    /// bounds the whole of it. The caller points the stream's `chunk` at it
    /// once it is frozen.
    ///
    /// # Returns
    ///
    /// Whether every record was read whole and the stream ended right after
    /// the last: the records are then the bytes appended to `chunk`, and the
    /// stream has nothing more to say.
    fn read_ahead(&mut self, chunk: &mut Vec<u8>, records_count: i32, max_bytes: usize) -> bool {
        let mut records_read = 0;
        for _ in 0..records_count {
            // Where each record lies counts against `max_bytes` too, so a
            // batch of tiny records holds no more than one of big ones.
            let range_count = self.prefetched.capacity().max(self.prefetched.len() + 1);
            let ranges = Self::range_bytes(range_count);
            if chunk.len() + ranges >= max_bytes {
                break;
            }
            let field = self.read_size_field();
            let Some(size) = field.body else {
                if self.error.is_none() && field.length > 0 {
                    self.prefetched_alone = Some(bytes::Bytes::copy_from_slice(field.bytes()));
                }
                break;
            };
            let start = chunk.len();
            let total = field.length + size;
            let room = max_bytes - ranges;
            // The chunk leaves room for the ranges to double once more, so
            // it is not the chunk's last growth that ends the read-ahead.
            let chunk_room = max_bytes.saturating_sub(Self::range_bytes(2 * range_count));
            if total > room - start
                || !Self::grow_chunk(chunk, start + total, chunk_room)
                || !Self::grow_ranges(&mut self.prefetched, max_bytes.saturating_sub(chunk.capacity()))
            {
                self.read_body(field.bytes(), size);
                let record = std::mem::take(&mut self.record);
                if self.error.is_none() && !record.is_empty() {
                    self.prefetched_alone = Some(record);
                }
                break;
            }
            chunk.extend_from_slice(field.bytes());
            // The chunk has room for the whole record, so `read_to_end` does
            // not grow it, and keeps the bytes read before a failure.
            let read = match self.reader.as_mut() {
                Some(reader) => reader.by_ref().take(size as u64).read_to_end(chunk),
                None => Ok(0),
            };
            match read {
                Ok(read) if read < size => self.eof = true,
                Ok(_) => {},
                Err(e) => self.error = Some(e),
            }
            if self.error.is_some() {
                chunk.truncate(start);
                break;
            }
            self.prefetched.push_back(start..chunk.len());
            records_read += 1;
            if self.eof {
                break;
            }
        }
        let probed = records_read == records_count && !self.eof && self.error.is_none();
        if probed {
            self.probe_end();
        }
        if self.eof || self.error.is_some() {
            self.reader = None;
        }
        probed && self.eof && self.error.is_none()
    }

    /// Reads whether any byte follows what has been read, setting `eof` when
    /// the stream has ended and `error` when it failed. Returns whether a byte
    /// follows.
    fn probe_end(&mut self) -> bool {
        let ended = match self.reader.as_mut() {
            Some(reader) => reader.fill_buf().map(<[u8]>::is_empty),
            None => Ok(true),
        };
        match ended {
            Ok(true) => {
                self.eof = true;
                false
            },
            Ok(false) => true,
            Err(e) => {
                self.error = Some(e);
                false
            },
        }
    }

    /// Whether the batch was read ahead whole, its stream let go of
    /// ([`Self::read_ahead`]).
    fn is_read_whole(&self) -> bool {
        self.reader.is_none()
    }

    /// The bytes `count` read-ahead ranges take.
    fn range_bytes(count: usize) -> usize {
        count.saturating_mul(std::mem::size_of::<std::ops::Range<usize>>())
    }

    /// Makes room in `ranges` for one more, in at most `max_bytes`: doubles
    /// it, without going past `max_bytes`. Returns whether there is room, so a
    /// failed allocation ends the read-ahead instead of aborting the process.
    fn grow_ranges(ranges: &mut VecDeque<std::ops::Range<usize>>, max_bytes: usize) -> bool {
        if ranges.len() < ranges.capacity() {
            return true;
        }
        let most = max_bytes / std::mem::size_of::<std::ops::Range<usize>>();
        let capacity = ranges.capacity().saturating_mul(2).max(16).min(most);
        capacity > ranges.len() && ranges.try_reserve_exact(capacity - ranges.len()).is_ok()
    }

    /// Makes room in `chunk` for `needed` bytes, at most `max_bytes`: doubles
    /// it, or grows it to `needed` when that is more, without going past
    /// `max_bytes`. Returns whether there is room, so a failed allocation
    /// ends the read-ahead instead of aborting the process.
    fn grow_chunk(chunk: &mut Vec<u8>, needed: usize, max_bytes: usize) -> bool {
        if needed <= chunk.capacity() {
            return true;
        }
        let capacity = needed.max(chunk.capacity().saturating_mul(2).min(max_bytes));
        chunk.try_reserve_exact(capacity - chunk.len()).is_ok()
    }

    /// The buffer the current record was read into, once [`Self::next_record`]
    /// has read it: the record's bytes and nothing else.
    fn record(&self) -> &bytes::Bytes {
        &self.record
    }

    /// Reads the next record, once the one before it has been consumed, and
    /// returns its bytes: the whole record; as much of it as the stream holds,
    /// for the record parser to reject; or nothing, once the stream has ended.
    /// A record is kept until it is consumed, so reading it again, after a
    /// deserializer failed on it, reads nothing more.
    ///
    /// # Errors
    ///
    /// The stream failed before the record was whole. Java's
    /// `StreamRecordIterator.readNext` reports any `IOException` this way
    /// (`DefaultRecordBatch.StreamRecordIterator#readNext`).
    fn next_record(&mut self) -> Result<&[u8], InvalidRecordError> {
        if self.record.is_empty() {
            if let Some(range) = self.prefetched.pop_front() {
                self.record = self.chunk.slice(range);
                if self.prefetched.is_empty() {
                    // The records read ahead hold the chunk from here on.
                    self.chunk = bytes::Bytes::new();
                }
                self.record_prefetched = true;
            } else if let Some(record) = self.prefetched_alone.take() {
                self.record = record;
                self.record_prefetched = true;
            } else {
                if std::mem::take(&mut self.record_prefetched) {
                    // A slice of the chunk is not a buffer to read the next
                    // record into.
                    self.record = bytes::Bytes::new();
                }
                if !self.eof && self.error.is_none() {
                    self.read_record();
                }
            }
        }
        if !self.record_prefetched
            && let Some(e) = &self.error
        {
            return Err(DefaultRecordBatch::decompression_error(e));
        }
        Ok(&self.record)
    }

    /// Drops the record just read, its first `consumed` bytes. A buffer of up
    /// to [`MAX_RECORD_PREALLOCATION`] bytes is kept, for
    /// [`Self::read_record`] to read the next record into when nothing else
    /// holds it any more; a bigger one is let go of once all of it is
    /// consumed, so a big record is not held while the next is read. A record
    /// a deserializer sliced keeps the buffer alive through its own reference,
    /// and the next record then gets a buffer of its own. Java keeps the record
    /// in `CompletedFetch#lastRecord` until the next one is read;
    /// nothing a caller sees depends on that.
    fn consume(&mut self, consumed: usize) {
        let size = self.record.len();
        self.record.advance(consumed.min(size));
        if self.record.is_empty() && size > MAX_RECORD_PREALLOCATION {
            self.record = bytes::Bytes::new();
        }
    }

    /// Whether any bytes follow the record last read, consumed or not: Java's
    /// `ensureNoneRemaining`, which reads one more byte to find out
    /// (`DefaultRecordBatch.StreamRecordIterator#ensureNoneRemaining`). Reaching the end of the stream
    /// also makes the codec verify its trailing checksum, where it has one.
    ///
    /// # Errors
    ///
    /// The stream failed before its end, with Java's text for that.
    fn has_remaining(&mut self) -> Result<bool, InvalidRecordError> {
        if !self.prefetched.is_empty() || self.prefetched_alone.is_some() {
            return Ok(true);
        }
        if !self.eof && self.error.is_none() && self.probe_end() {
            return Ok(true);
        }
        match &self.error {
            Some(e) => Err(InvalidRecordError::new(format!(
                "Error checking for remaining bytes after reading batch: {e}"
            ))),
            None => Ok(false),
        }
    }

    /// Reads the next record into a buffer of its own, as Java's
    /// `DefaultRecord.readFrom(InputStream, ...)` does
    /// (`DefaultRecord#readFrom(InputStream,long,long,int,Long,int)`): the size field a byte at a time, then
    /// the body. The size field is kept in front of the body, so the record is
    /// parsed as an uncompressed batch's records are. A size that is
    /// malformed, negative or above Java's maximum is kept without its body,
    /// for the record's reader to refuse with Java's text for each
    /// ([`record_size_is_premature_eof`], [`read_record`]); no more of the
    /// stream would change what it makes of them.
    ///
    /// The buffer is allocated once, at the record's size, up to
    /// [`MAX_RECORD_PREALLOCATION`]; a bigger record's buffer grows only as its
    /// bytes arrive, doubling each time it fills, and the last step stops at
    /// the record's size, so the record ends up in a buffer of exactly its
    /// size. Allocating is fallible (`try_reserve_exact`), so an allocation
    /// that cannot be met fails the stream instead of aborting the process. A
    /// record the stream ends or fails inside of is kept as far as it was
    /// read, for the parser to reject.
    ///
    /// Returns whether the record was read whole, so that the stream may be
    /// read on past it.
    fn read_record(&mut self) -> bool {
        let field = self.read_size_field();
        match field.body {
            Some(size) => self.read_body(field.bytes(), size),
            None => {
                self.record = bytes::Bytes::copy_from_slice(field.bytes());
                false
            },
        }
    }

    /// Reads a record's size field, a byte at a time, up to its last byte or
    /// the end or failure of the stream.
    fn read_size_field(&mut self) -> SizeField {
        let mut field = SizeField { bytes: [0; MAX_RECORD_SIZE_LENGTH], length: 0, body: None };
        while field.length < MAX_RECORD_SIZE_LENGTH {
            let Some(byte) = self.read_byte() else {
                return field;
            };
            field.bytes[field.length] = byte;
            field.length += 1;
            if byte & 0x80 == 0 {
                break;
            }
        }
        field.body = ByteUtils::read_varint(field.bytes())
            .ok()
            .filter(|&(size, _)| {
                DefaultRecord::check_record_body_size(size, AbstractRecords::SOFT_MAX_ARRAY_LENGTH).is_ok()
            })
            .and_then(|(size, _)| usize::try_from(size).ok());
        field
    }

    /// Reads the body of `size` bytes of the record whose size field is
    /// `size_bytes` into a buffer of its own, the second half of
    /// [`Self::read_record`], and returns whether it was read whole.
    fn read_body(&mut self, size_bytes: &[u8], size: usize) -> bool {
        let total = size_bytes.len() + size;
        let mut record = self.take_spare_buffer();
        if let Err(e) = record.try_reserve_exact(total.min(MAX_RECORD_PREALLOCATION)) {
            self.error = Some(e.into());
            return false;
        }
        record.extend_from_slice(size_bytes);
        while record.len() < total {
            if record.len() == record.capacity() {
                let step = record.len().min(total - record.len());
                if let Err(e) = record.try_reserve_exact(step) {
                    self.error = Some(e.into());
                    break;
                }
            }
            // `take` stops the read at the room there is: `read_to_end` grows a
            // buffer only past what it was given room for, and keeps the bytes
            // read before a failure.
            // A reused buffer may hold more than this record: read no further.
            let wanted = record.capacity().min(total) - record.len();
            let read = match self.reader.as_mut() {
                Some(reader) => reader.by_ref().take(wanted as u64).read_to_end(&mut record),
                None => Ok(0),
            };
            match read {
                Ok(read) if read < wanted => {
                    self.eof = true;
                    break;
                },
                Ok(_) => {},
                Err(e) => {
                    self.error = Some(e);
                    break;
                },
            }
        }
        let whole = record.len() == total && self.error.is_none();
        // Adopts the allocation; nothing is copied.
        self.record = bytes::Bytes::from(record);
        whole
    }

    /// The buffer of the record read last, emptied, for the next record to be
    /// read into, when nothing else holds it: the key and value handed to the
    /// deserializers share it (`Bytes::slice_ref`), and once they are dropped
    /// it is this stream's alone again. Reusing it keeps a compressed record
    /// at one allocation, the reference count the first slice of it adds,
    /// rather than two, a buffer and its reference count. A buffer still held
    /// elsewhere (a deserializer kept a slice of it) is left to its holder, and
    /// the next record gets a new one, so no record shares a buffer with the
    /// records around it.
    fn take_spare_buffer(&mut self) -> Vec<u8> {
        match std::mem::take(&mut self.record).try_into_mut() {
            Ok(spare) => {
                let mut spare = Vec::from(spare);
                spare.clear();
                spare
            },
            Err(_) => Vec::new(),
        }
    }

    /// The next byte of the stream, or nothing once it has ended or failed,
    /// the failure kept in `error`.
    fn read_byte(&mut self) -> Option<u8> {
        if self.eof || self.error.is_some() {
            return None;
        }
        let read = match self.reader.as_mut() {
            Some(reader) => reader.read(),
            None => Ok(None),
        };
        match read {
            Ok(Some(byte)) => Some(byte),
            Ok(None) => {
                self.eof = true;
                None
            },
            Err(e) => {
                self.error = Some(e);
                None
            },
        }
    }
}

impl std::fmt::Debug for RecordStream {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        // The decompressor has no `Debug` of its own.
        f.debug_struct("RecordStream")
            .field("record_len", &self.record.len())
            .field("chunk_len", &self.chunk.len())
            .field("prefetched", &self.prefetched.len())
            .field("prefetched_alone", &self.prefetched_alone.as_ref().map(bytes::Bytes::len))
            .field("eof", &self.eof)
            .field("error", &self.error)
            .finish_non_exhaustive()
    }
}

/// A record's size field as [`RecordStream::read_size_field`] read it: a
/// stack buffer, so that a record read ahead into a chunk and one read into a
/// buffer of its own start the same way. Rust-only, no Java counterpart
/// (DoD #7): Java reads the varint straight off the stream.
struct SizeField {
    bytes: [u8; MAX_RECORD_SIZE_LENGTH],
    /// How many bytes of `bytes` were read.
    length: usize,
    /// The body size the field declares, when it was read whole and passes
    /// Java's checks; otherwise the parser refuses the bytes read.
    body: Option<usize>,
}

impl SizeField {
    fn bytes(&self) -> &[u8] {
        &self.bytes[..self.length]
    }
}

/// The most decompressed record bytes one chunk of batches decoded ahead
/// together ([`ChunkDecode::run`]) holds read ahead. Past it, the
/// rest of the batch the chunk's job stops in, and the batches after it in
/// the chunk, are read by the cursor, a record at a time, as [`RecordStream`]
/// describes, so a few kilobytes of compressed data that expand to gigabytes
/// cost no more memory read ahead than this, plus the one record the job was
/// reading when it got there.
const DECODE_AHEAD_MAX_BYTES: usize = 4 * 1024 * 1024;

/// The smallest chunk of batches, by their size on the wire (whole batches,
/// headers included), a consumer decodes ahead of its cursor on the CPU pool
/// as one job ([`ChunkDecode::run`]), whatever the codec it decodes ahead. A fetch
/// holding this or less from its first batch not yet installed or decoded
/// ahead to its end is read by the cursor, as `poll()` reaches its records,
/// as it is without a pool; a larger one is split into chunks of at least
/// this ([`DecodeRun`]). Not configurable.
///
/// A pool job costs 35 to 50 µs on top of the decoding itself. An earlier
/// scheme, which started one group of batches of a fetch at a time, measured
/// its break-even with gzip near 290 KiB; that figure measured one job at a
/// time against the cursor, not chunks decoded in parallel, and is not the
/// reason for this floor.
const DECODE_AHEAD_MIN_CHUNK_BYTES: usize = 64 * 1024;

/// Into how many chunks, at most, a consumer splits the run of decodable
/// batches of a fetch ([`DecodeRun`]), each decoded by a job on a pool thread
/// of its own, so the batches of one partition are decoded in parallel; the
/// pool's thread count when it has fewer threads. Not configurable.
const DECODE_AHEAD_MAX_CHUNKS: usize = 4;

/// How a fetch splits the run of decodable batches from `start` into chunks,
/// one job each ([`ChunkDecode::run`]): the `total` bytes from
/// `start` to the end of the fetch's records, known without walking the
/// batches, give `chunk_size = max(total / P, min_chunk_bytes)`, `P` the
/// budget's [`DecodeBudget::max_chunks`], and `total / chunk_size` chunks, at
/// most `P`. The chunk starting at `x` ends at the first batch boundary at or
/// past the next mark after `x`, the marks lying at `start` plus multiples of
/// `chunk_size`; the last chunk takes the rest, so a tail smaller than a
/// chunk joins it. A batch that is not decodable ends the run: the chunk it
/// cuts short ends before it, and once the cursor has installed it a new run
/// starts from the batch after it, from the bytes left.
///
/// Computed once per run, so a fetch that gets only some of its slots starts
/// its other chunks later with the same marks. Rust-only (DoD #7), like the
/// decoding ahead it serves.
#[derive(Debug)]
struct DecodeRun {
    start: usize,
    chunk_size: usize,
    chunks: usize,
}

impl DecodeRun {
    /// The split of the `total` bytes from `start` into up to `max_chunks`
    /// chunks of at least `min_chunk_bytes`.
    fn new(start: usize, total: usize, min_chunk_bytes: usize, max_chunks: usize) -> Self {
        let max_chunks = max_chunks.max(1);
        let chunk_size = (total / max_chunks).max(min_chunk_bytes).max(1);
        let chunks = (total / chunk_size).clamp(1, max_chunks);
        Self { start, chunk_size, chunks }
    }

    /// Where the chunk starting at `chunk_start` ends at the earliest: the
    /// next mark after it, or `None` for the last chunk, which takes the rest.
    fn mark_after(&self, chunk_start: usize) -> Option<usize> {
        let next = (chunk_start.saturating_sub(self.start)) / self.chunk_size + 1;
        (next < self.chunks).then(|| self.start + next * self.chunk_size)
    }
}

/// What a chunk's job needs to read one of its batches ahead.
struct DecodeInput {
    /// The whole batch, its header included, for its checksum; its records
    /// section is what is decompressed. Shares the fetch buffer.
    batch: bytes::Bytes,
    compression_type: CompressionType,
    magic: i8,
    records_count: i32,
}

impl DecodeInput {
    /// Opens the stream over the batch's records, as the cursor would.
    fn open(&self, buffer_supplier: &Arc<BufferSupplier>) -> io::Result<RecordStream> {
        RecordStream::open(
            self.batch.slice(RecordBatch::RECORD_BATCH_OVERHEAD..),
            self.compression_type,
            self.magic,
            Arc::clone(buffer_supplier),
        )
    }

    /// The checksum half of Java's `maybeEnsureValid(batch)`, which the
    /// cursor makes under `check.crcs` ([`CompletedFetch::load_next_batch`]),
    /// computed by the job so the cursor does not.
    fn checksum(&self) -> Result<(), InvalidRecordError> {
        match DefaultRecordBatchRef::new(&self.batch) {
            Ok(batch) if batch.magic() >= RecordVersion::V2.value() => batch.ensure_valid(),
            // The batch passed this check to be decodable; the cursor checks
            // it again.
            _ => Ok(()),
        }
    }
}

/// How a chunk's job left one of its batches, for the cursor to take.
enum BatchRead {
    /// Every record read whole, the stream ending right after the last: the
    /// batch's records, a slice of the chunk's output, iterated as an
    /// uncompressed batch's are.
    Records(bytes::Bytes),
    /// Anything else: the records read ahead are slices of the chunk's
    /// output, and the stream says what follows them (more records, its end
    /// or failure inside the batch, a record not read whole), as the cursor
    /// reads a batch it opened itself ([`RecordStream`]).
    Stream(Box<RecordStream>),
    /// The codec failed to open the stream.
    OpenFailed(io::Error),
    /// The job panicked on the batch: resumed on the cursor's task when it
    /// installs the batch, so `poll()` panics (an `IllegalStateError` through
    /// the C FFI). Deliberate: a panic there is a bug of the decoding ahead,
    /// which stays loud rather than being hidden by the cursor reading the
    /// batch itself.
    Panicked(Box<dyn Any + Send + 'static>),
}

/// What a chunk's job made of one of its batches.
struct BatchDecoded {
    /// The batch's checksum verdict, `None` when the job panicked before it.
    checksum: Option<Result<(), InvalidRecordError>>,
    read: BatchRead,
}

/// What a chunk's job made of the chunk's batches from `first`, in order;
/// the batches after the last are left to the cursor.
struct ChunkOutput {
    first: usize,
    batches: Vec<Option<BatchDecoded>>,
    /// What the job allocated, counted on the thread that takes the first
    /// batch.
    #[cfg(test)]
    counts: Option<crate::AllocCounts>,
}

impl ChunkOutput {
    /// Where the batches the job read end.
    fn stop(&self) -> usize {
        self.first + self.batches.len()
    }
}

/// Where the decoding of a chunk is.
enum ChunkPhase {
    /// Not started.
    Queued,
    /// A pool thread runs the job.
    Running,
    /// The job has finished.
    Done(ChunkOutput),
    /// Every batch the job read has been let go of: nothing of it is held.
    GivenUp,
}

struct ChunkState {
    phase: ChunkPhase,
    /// The batches before this one were claimed by the cursor before the job
    /// started ([`ChunkDecode::claim_unless_running`]): the job starts after
    /// them.
    claimed: usize,
    /// The batches before this one have been let go of by the fetch
    /// ([`ChunkDecode::let_go`]), always in batch order.
    let_go: usize,
}

/// The decoding of one chunk of consecutive compressed batches of a fetch,
/// ahead of the cursor, by one job on the CPU pool
/// (`common::utils::internals::cpu_pool`): for each batch in turn, its
/// checksum, then its records decompressed into one output shared by the
/// chunk ([`RecordStream::read_ahead`]), up to [`DECODE_AHEAD_MAX_BYTES`] for
/// the chunk.
///
/// Rust-only, with no Java counterpart (DoD #7). Java decompresses a batch's
/// records as `poll()` reaches them, on the application thread. Here a
/// fetch splits its run of compressed batches into up to
/// [`DECODE_AHEAD_MAX_CHUNKS`] chunks of at least
/// [`DECODE_AHEAD_MIN_CHUNK_BYTES`] on the wire ([`DecodeRun`]), one job per
/// chunk ([`Self::run`]), and starts every chunk its consumer's
/// [`DecodeBudget`] has a slot for as soon as the fetch is buffered, whether
/// it waits in the buffer or is being read; the chunks that found no free
/// slot start later, when a slot comes back. The job publishes the chunk's
/// batches when it ends, each one's records a slice of the chunk's output,
/// which the cursor iterates as an uncompressed batch's; a batch the job read
/// whole leaves no codec, stream or buffer of its own behind. So
/// decompression and the checksum overlap the network and run in parallel
/// across partitions and across the chunks of the partition being read,
/// while the deserializers still run on the caller's task. Only the reads
/// move: the cursor's checks run in the same order as before
/// ([`CompletedFetch::load_next_batch`]), a batch they skip or refuse drops
/// what the job made of it unseen, and what the stream read is reported
/// record by record as the cursor reaches it.
///
/// When the cursor reaches a batch of a chunk no pool thread has started yet,
/// queued behind other jobs, it claims the batch
/// ([`Self::claim_unless_running`]) and reads it itself, as when nothing was
/// decoded ahead; the job, when it starts, begins after it, so a batch the
/// cursor claimed stays the cursor's whatever the job does next. A chunk a
/// pool thread runs is awaited by the fetch's `fetch_records`
/// ([`Self::wait`]) before it installs the batch, unless the batch is one the
/// cursor claimed, so the cursor never blocks on a pool thread, and
/// [`Self::take`] never waits. The mutex is a leaf lock, and the job runs
/// outside it.
///
/// That wait is for the whole job, not for the one batch: the job publishes
/// its batches only when it ends. So `poll()` can wait for a running chunk
/// even when it already holds records and needs only one more, or has a
/// zero timeout, and a `wakeup()` waits as long, since neither is raced
/// against the wait. The wait is bounded by one chunk's decoding, at most
/// [`DECODE_AHEAD_MAX_BYTES`] of output plus one record (a few milliseconds of
/// gzip), at most once per chunk, and it never hangs. A checksum failure of
/// the chunk's first batch is likewise reported only once the job has ended.
/// Java decodes inline, only as far as the records `poll()` returns, so its
/// overrun of the timeout is at most that decoding.
struct ChunkDecode {
    state: Mutex<ChunkState>,
    inputs: Vec<DecodeInput>,
    /// The fetch's pool, which the streams' read buffers come from.
    buffer_supplier: Arc<BufferSupplier>,
    /// Wakes the asynchronous [`wait`](Self::wait).
    notify: Notify,
    /// The consumer's [`DecodeBudget`] slot the chunk holds, given back once
    /// every batch the job read has been let go of, or the chunk is given up
    /// on, and not while the job runs, so a slot given back holds no memory
    /// read ahead.
    slot: Mutex<Option<DecodeSlot>>,
    /// Test seam: runs on the job's thread before it decodes each batch, to
    /// hold the job while it is running or to make it panic.
    #[cfg(test)]
    before_decode: Option<Arc<dyn Fn() + Send + Sync>>,
}

#[cfg(test)]
thread_local! {
    /// Test seam: the hook the next [`ChunkDecode`] created on this thread
    /// runs before it decodes each batch ([`ChunkDecode::before_decode`]), so
    /// a test can reach a decoding the fetch starts itself.
    static NEXT_DECODE_HOOK: std::cell::RefCell<Option<Arc<dyn Fn() + Send + Sync>>> =
        const { std::cell::RefCell::new(None) };
}

/// What [`ChunkDecode::take`] gives the cursor for a batch.
enum Taken {
    /// What the job made of it.
    Decoded(BatchDecoded),
    /// Claimed by the cursor before the job started: read by the cursor.
    Claimed,
    /// Left to the cursor by the job, which stopped before it: read by the
    /// cursor.
    LeftToCursor,
}

impl ChunkDecode {
    /// The decoding of the batches `inputs`, not started yet, holding `slot`.
    fn new(inputs: Vec<DecodeInput>, buffer_supplier: Arc<BufferSupplier>, slot: Option<DecodeSlot>) -> Self {
        Self {
            state: Mutex::new(ChunkState { phase: ChunkPhase::Queued, claimed: 0, let_go: 0 }),
            inputs,
            buffer_supplier,
            notify: Notify::new(),
            slot: Mutex::new(slot),
            #[cfg(test)]
            before_decode: NEXT_DECODE_HOOK.with(|hook| hook.borrow().clone()),
        }
    }

    /// The decoding of the one batch `input`, not started, holding no slot.
    #[cfg(test)]
    fn for_test(input: DecodeInput, buffer_supplier: &Arc<BufferSupplier>) -> Arc<Self> {
        Arc::new(Self::new(vec![input], Arc::clone(buffer_supplier), None))
    }

    /// The decoding of the one batch `input` started on the pool alone, in a
    /// slot of a budget of its own.
    #[cfg(test)]
    fn start_for_test(input: DecodeInput, buffer_supplier: &Arc<BufferSupplier>) -> Arc<Self> {
        let slot = DecodeBudget::with_slots(1).try_acquire().expect("a free slot");
        let chunk = Arc::new(Self::new(vec![input], Arc::clone(buffer_supplier), Some(slot)));
        chunk.start();
        chunk
    }

    /// The stream the job left batch `index` in, when it did not read it
    /// whole.
    #[cfg(test)]
    fn take_stream_for_test(&self, index: usize) -> Box<RecordStream> {
        match self.take(index) {
            Taken::Decoded(BatchDecoded { read: BatchRead::Stream(stream), .. }) => stream,
            Taken::Decoded(BatchDecoded { read: BatchRead::Records(..), .. }) => panic!("read whole"),
            Taken::Decoded(..) => panic!("failed"),
            Taken::Claimed => panic!("claimed"),
            Taken::LeftToCursor => panic!("left to the cursor"),
        }
    }

    /// Starts the job on the CPU pool.
    fn start(self: &Arc<Self>) {
        let chunk = Arc::clone(self);
        cpu_pool::spawn(move || chunk.run());
    }

    fn lock(&self) -> MutexGuard<'_, ChunkState> {
        // No code panics while holding the lock, so a poisoned lock still
        // holds a valid state.
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Gives the chunk's slot back.
    fn release_slot(&self) {
        let slot = self.slot.lock().unwrap_or_else(PoisonError::into_inner).take();
        drop(slot);
    }

    /// The job: reads the chunk's batches in order, from the first the cursor
    /// has neither claimed nor let go of, until the chunk's output reaches
    /// [`DECODE_AHEAD_MAX_BYTES`] or a batch is not read ahead whole; the
    /// batches after it are left to the cursor. So the chunk holds at most
    /// that many bytes of records, one record past it, and the codec of the
    /// one batch it stopped in.
    fn run(&self) {
        let first = {
            let mut state = self.lock();
            if !matches!(state.phase, ChunkPhase::Queued) {
                return;
            }
            state.phase = ChunkPhase::Running;
            state.claimed.max(state.let_go)
        };
        let job = || self.decode_from(first);
        #[cfg(test)]
        let (batches, counts) = crate::AllocCounts::measure(job);
        #[cfg(not(test))]
        let batches = job();
        let output = ChunkOutput {
            first,
            batches,
            #[cfg(test)]
            counts: Some(counts),
        };
        let mut state = self.lock();
        let given_up = state.let_go >= output.stop() || output.batches.is_empty();
        let output = if given_up {
            state.phase = ChunkPhase::GivenUp;
            Some(output)
        } else {
            state.phase = ChunkPhase::Done(output);
            None
        };
        drop(state);
        if given_up {
            // Freed here, before the slot comes back.
            drop(output);
            self.release_slot();
        }
        self.notify.notify_waiters();
    }

    /// Reads the chunk's batches from `first` (see [`Self::run`]).
    fn decode_from(&self, first: usize) -> Vec<Option<BatchDecoded>> {
        let inputs = &self.inputs[first.min(self.inputs.len())..];
        let wire: usize = inputs.iter().map(|input| input.batch.len()).sum();
        let mut out: Vec<u8> = Vec::new();
        // Room for about as much as the batches take on the wire, so the
        // output does not grow through every small size.
        let _ = out.try_reserve_exact(wire.min(DECODE_AHEAD_MAX_BYTES / 2));
        let mut ranges = VecDeque::new();
        let mut batches = Vec::with_capacity(inputs.len());
        // Records read whole are in `out` at these ranges, until it is frozen.
        let mut whole: Vec<(usize, std::ops::Range<usize>)> = Vec::new();
        for input in inputs {
            if !batches.is_empty() && self.lock().let_go >= self.inputs.len() {
                // Given up on while running: nothing more is wanted.
                break;
            }
            let start = out.len();
            let mut go_on = false;
            let decoded = catch_unwind(AssertUnwindSafe(|| {
                #[cfg(test)]
                if let Some(hook) = &self.before_decode {
                    hook();
                }
                let checksum = input.checksum();
                let mut stream = match input.open(&self.buffer_supplier) {
                    Ok(stream) => stream,
                    Err(e) => return BatchDecoded { checksum: Some(checksum), read: BatchRead::OpenFailed(e) },
                };
                stream.prefetched = std::mem::take(&mut ranges);
                if stream.read_ahead(&mut out, input.records_count, DECODE_AHEAD_MAX_BYTES) {
                    ranges = std::mem::take(&mut stream.prefetched);
                    ranges.clear();
                    whole.push((batches.len(), start..out.len()));
                    go_on = out.len() + RecordStream::range_bytes(ranges.capacity()) < DECODE_AHEAD_MAX_BYTES;
                    // Placeholder, replaced once `out` is frozen.
                    BatchDecoded { checksum: Some(checksum), read: BatchRead::Records(bytes::Bytes::new()) }
                } else {
                    go_on = stream.is_read_whole()
                        && out.len() + RecordStream::range_bytes(stream.prefetched.capacity()) < DECODE_AHEAD_MAX_BYTES;
                    BatchDecoded { checksum: Some(checksum), read: BatchRead::Stream(Box::new(stream)) }
                }
            }));
            let decoded = decoded.unwrap_or_else(|payload| {
                out.truncate(start);
                go_on = false;
                BatchDecoded { checksum: None, read: BatchRead::Panicked(payload) }
            });
            batches.push(Some(decoded));
            if !go_on {
                break;
            }
        }
        // Adopts the allocation; nothing is copied.
        let data = bytes::Bytes::from(out);
        for (at, range) in whole {
            if let Some(Some(decoded)) = batches.get_mut(at) {
                decoded.read = BatchRead::Records(data.slice(range));
            }
        }
        for decoded in batches.iter_mut().flatten() {
            if let BatchRead::Stream(stream) = &mut decoded.read
                && !stream.prefetched.is_empty()
            {
                stream.chunk = data.clone();
            }
        }
        batches
    }

    /// Whether the job has finished, or will not run.
    fn is_done(&self) -> bool {
        matches!(self.lock().phase, ChunkPhase::Done(..) | ChunkPhase::GivenUp)
    }

    /// Claims batch `index` for the cursor when no pool thread has started
    /// the job, so the cursor reads it itself and the job starts after it.
    ///
    /// # Returns
    ///
    /// Whether a pool thread is running the job and will read the batch,
    /// which the cursor then waits for ([`Self::wait`]). A batch the cursor
    /// claimed earlier is not the job's, which began after it, so the cursor
    /// reads it without waiting.
    fn claim_unless_running(&self, index: usize) -> bool {
        let mut state = self.lock();
        match state.phase {
            ChunkPhase::Queued => {
                state.claimed = state.claimed.max(index + 1);
                if state.claimed >= self.inputs.len() {
                    // The job has nothing left to read.
                    state.phase = ChunkPhase::GivenUp;
                    drop(state);
                    self.release_slot();
                    self.notify.notify_waiters();
                }
                false
            },
            ChunkPhase::Running => index >= state.claimed,
            ChunkPhase::Done(..) | ChunkPhase::GivenUp => false,
        }
    }

    /// Waits, without blocking the thread, until the job has finished.
    async fn wait(&self) {
        loop {
            // Registered before the state is checked, so a finish between the
            // check and the await is not missed (`notify_waiters` stores no
            // permit).
            let mut notified = pin!(self.notify.notified());
            notified.as_mut().enable();
            if self.is_done() {
                return;
            }
            notified.await;
        }
    }

    /// Takes what the job made of batch `index`, without waiting: a batch the
    /// cursor claimed, and a batch of a chunk no pool thread has started,
    /// which it claims now, are the cursor's to read.
    ///
    /// The cursor awaits a running job before it takes a batch the job reads
    /// ([`Self::claim_unless_running`], [`Self::wait`]), so it finds the job
    /// running here only for a batch it claimed before the job started, which
    /// the job does not read. Were it to take, from a running job, a batch the
    /// job reads, it would read the batch itself, and the job's reading of it
    /// would stay unseen until the whole chunk is let go.
    fn take(&self, index: usize) -> Taken {
        let mut state = self.lock();
        if index < state.claimed || matches!(state.phase, ChunkPhase::Running) {
            return Taken::Claimed;
        }
        if matches!(state.phase, ChunkPhase::Queued) {
            drop(state);
            self.claim_unless_running(index);
            return Taken::Claimed;
        }
        match &mut state.phase {
            ChunkPhase::Done(output) if index >= output.first => {
                #[cfg(test)]
                if let Some(counts) = output.counts.take() {
                    counts.absorb();
                }
                match output.batches.get_mut(index - output.first).and_then(Option::take) {
                    Some(decoded) => Taken::Decoded(decoded),
                    None => Taken::LeftToCursor,
                }
            },
            ChunkPhase::Done(..) => Taken::Claimed,
            _ => Taken::LeftToCursor,
        }
    }

    /// Lets go of batch `index`, the fetch having installed, skipped or given
    /// up the batch, in batch order: once every batch the job read is let go
    /// of, what is left of the output is freed and the slot given back; a job
    /// still running does that when it finishes.
    fn let_go(&self, index: usize) {
        let mut state = self.lock();
        state.let_go = state.let_go.max(index + 1);
        let let_go = state.let_go;
        let (given_up, freed) = match &mut state.phase {
            ChunkPhase::Queued => (let_go >= self.inputs.len(), None),
            ChunkPhase::Done(output) if let_go >= output.stop() => (true, None),
            ChunkPhase::Done(output) => {
                let freed = index
                    .checked_sub(output.first)
                    .and_then(|at| output.batches.get_mut(at))
                    .and_then(Option::take);
                (false, freed)
            },
            ChunkPhase::Running | ChunkPhase::GivenUp => (false, None),
        };
        let phase = given_up.then(|| std::mem::replace(&mut state.phase, ChunkPhase::GivenUp));
        drop(state);
        // Freed outside the lock, before the slot comes back.
        drop(freed);
        if given_up {
            drop(phase);
            self.release_slot();
            self.notify.notify_waiters();
        }
    }
}

/// The compressed batch starting at `batch_start` in the fetch's records,
/// batch `index` of the chunk decoded ahead by `pending`, held by the fetch,
/// in batch order with the others it decodes ahead, until its cursor installs
/// that batch or moves past it. Dropping it lets go of the batch
/// ([`ChunkDecode::let_go`]), which gives the chunk's slot of the consumer's
/// [`DecodeBudget`] back once the chunk's memory is freed. Rust-only (DoD
/// #7), like [`ChunkDecode`].
struct DecodeAhead {
    batch_start: usize,
    /// The batch's size on the wire, so the batch after it is found from its
    /// header alone.
    size: usize,
    /// Whether the batch is the last of its chunk, so a test can tell the
    /// chunks apart.
    #[cfg(test)]
    last_of_chunk: bool,
    index: usize,
    pending: Arc<ChunkDecode>,
}

impl DecodeAhead {
    /// Starts decoding `chunk`, consecutive batches of `buffer`, the fetch's
    /// records, as one job in `slot` ([`ChunkDecode::run`]), and adds their
    /// decodings to `decode_ahead`, in batch order. Each batch is what
    /// [`Self::decodable`] read from its header at its start: a data batch
    /// of a codec the pool decompresses (`cpu_pool::decompresses`) whose header passes the size, magic and header checks the
    /// cursor makes before it reads one ([`CompletedFetch::load_next_batch`]),
    /// and which declares records to read. Any other batch is left to the
    /// cursor, which reads it or reports it: this is an optimisation only, so
    /// it never fails.
    ///
    /// The checks that need the fetch's configuration or the cursor's state
    /// are not made: a batch skipped as aborted under READ_COMMITTED is
    /// decoded ahead all the same, and what the job made of it dropped unseen
    /// when the cursor skips the batch; the job computes every batch's
    /// checksum, which the cursor uses only under `check.crcs`. What the
    /// cursor reports is unchanged; the cost is the pool's work on that batch.
    fn start_chunk(
        buffer: &bytes::Bytes,
        chunk: Vec<(usize, DecodableBatch)>,
        buffer_supplier: &Arc<BufferSupplier>,
        slot: DecodeSlot,
        decode_ahead: &mut VecDeque<DecodeAhead>,
    ) {
        let inputs = chunk
            .iter()
            .map(|(batch_start, batch)| Self::input(buffer, *batch_start, batch))
            .collect();
        let pending = Arc::new(ChunkDecode::new(inputs, Arc::clone(buffer_supplier), Some(slot)));
        #[cfg(test)]
        let last = chunk.len().saturating_sub(1);
        for (index, (batch_start, batch)) in chunk.into_iter().enumerate() {
            decode_ahead.push_back(Self {
                batch_start,
                size: batch.size,
                #[cfg(test)]
                last_of_chunk: index == last,
                index,
                pending: Arc::clone(&pending),
            });
        }
        pending.start();
    }

    /// The chunk of batches decoded ahead by one job from `first`, the batch
    /// at `batch_start` in `buffer`: it and the decodable batches after it
    /// ([`Self::decodable`]), up to the first batch boundary at or past
    /// `mark`, or to the end of `buffer` when there is no mark (the last chunk
    /// of a run, [`DecodeRun`]). A batch that is not decodable ends the chunk.
    ///
    /// # Returns
    ///
    /// The chunk's batches, and whether a batch that is not decodable cut the
    /// chunk short.
    fn chunk(
        buffer: &bytes::Bytes,
        batch_start: usize,
        first: DecodableBatch,
        mark: Option<usize>,
    ) -> (Vec<(usize, DecodableBatch)>, bool) {
        let mut next = batch_start + first.size;
        let mut chunk = vec![(batch_start, first)];
        loop {
            if next >= buffer.len() || mark.is_some_and(|mark| next >= mark) {
                return (chunk, false);
            }
            let Some(batch) = Self::decodable(buffer, next) else {
                return (chunk, true);
            };
            let start = next;
            next += batch.size;
            chunk.push((start, batch));
        }
    }

    /// What decoding `batch`, at `batch_start` in `buffer`, reads.
    fn input(buffer: &bytes::Bytes, batch_start: usize, batch: &DecodableBatch) -> DecodeInput {
        DecodeInput {
            batch: buffer.slice(batch_start..batch_start + batch.size),
            compression_type: batch.compression_type,
            magic: batch.magic,
            records_count: batch.records_count,
        }
    }

    /// Whether the cursor would wait for this batch's chunk: claims the batch
    /// when no pool thread runs its chunk ([`ChunkDecode::claim_unless_running`]).
    fn claim_unless_running(&self) -> bool {
        self.pending.claim_unless_running(self.index)
    }

    /// Takes what the chunk's job made of this batch ([`ChunkDecode::take`]).
    fn take(&self) -> Taken {
        self.pending.take(self.index)
    }

    /// The header of the batch at `batch_start` in `buffer` when it is one
    /// [`Self::start_chunk`] decodes; reads nothing past the header.
    fn decodable(buffer: &bytes::Bytes, batch_start: usize) -> Option<DecodableBatch> {
        let unread = buffer.get(batch_start..)?;
        let size = ByteBufferLogInputStream::new(unread, i32::MAX).next_batch_size().ok()??;
        let batch_bytes = unread.get(..size)?;
        if (batch_bytes[RecordBatch::MAGIC_OFFSET] as i8) < RecordBatch::MAGIC_VALUE_V2 {
            return None;
        }
        let batch = DefaultRecordBatchRef::new(batch_bytes).ok()?;
        let compression_type = batch.try_compression_type().ok()?;
        let records_count = batch.records_count();
        // Only a codec the pool decompresses (`cpu_pool::decompresses`): the cursor reads the
        // others as it reaches them, as without a pool.
        if !cpu_pool::decompresses(compression_type) || batch.is_control_batch() || records_count <= 0 {
            return None;
        }
        Some(DecodableBatch { size, compression_type, magic: batch.magic(), records_count })
    }
}

/// What [`DecodeAhead::decodable`] read from a batch's header. Rust-only
/// (DoD #7), like the decoding ahead it serves.
struct DecodableBatch {
    size: usize,
    compression_type: CompressionType,
    magic: i8,
    records_count: i32,
}

/// How many chunks of batches a consumer decodes ahead of its application at
/// once: one slot per thread of the CPU pool
/// (`common::utils::internals::cpu_pool`), shared by the consumer's fetches
/// through its [`FetchBuffer`], which offers the free slots to its fetches in
/// the order the application reads them. A chunk's slot is held from when its
/// job is started until the result of each of its batches is taken by the
/// cursor or, given up, its memory is freed ([`ChunkDecode`]). A fetch,
/// whether it waits in the buffer or is being read, holds one slot per chunk
/// it decodes ahead, up to the budget's [`Self::max_chunks`]; a fetch parked
/// because its partition is paused holds no slot. The budget also carries the
/// smallest chunk decoded ahead ([`DECODE_AHEAD_MIN_CHUNK_BYTES`] for a
/// consumer), so a test sets the whole policy.
///
/// Rust-only (DoD #7): Java decodes no batch ahead. Each chunk holds at most
/// [`DECODE_AHEAD_MAX_BYTES`] of records, its read ranges included, and one
/// record past it, plus the state and read buffer of the codec of the one
/// batch its job stopped in (a batch read ahead whole lets go of its codec),
/// so what a consumer's decodings not yet taken hold, those given up and
/// still running included, is at most the pool's thread count times that,
/// however the slots are spread over the fetches: with 8 threads, 32 MiB plus
/// 8 decoders. On top of it come the
/// batches the application has installed, one per fetch it has read (the
/// stream's decoder and read buffer, or the whole chunk of a batch decoded
/// ahead, at most [`DECODE_AHEAD_MAX_BYTES`]), and the chunks of the records
/// it holds.
///
/// The budget does not count a paused partition's installed batch either: each
/// paused partition whose cursor stands in a batch decoded ahead keeps that
/// batch's whole chunk, at most [`DECODE_AHEAD_MAX_BYTES`] plus one record,
/// until it is resumed and read past the batch
/// ([`CompletedFetch::park_decode_ahead`]), so this grows with the number of
/// partitions paused that way.
pub(crate) struct DecodeBudget {
    free: AtomicUsize,
    /// The smallest chunk of batches decoded ahead, by their size on the
    /// wire ([`DECODE_AHEAD_MIN_CHUNK_BYTES`] for a consumer): a fetch
    /// holding this or less to its end is read by the cursor.
    min_chunk_bytes: usize,
    /// Into how many chunks, at most, a fetch splits a run of decodable
    /// batches ([`DECODE_AHEAD_MAX_CHUNKS`], or the pool's thread count when
    /// smaller, for a consumer).
    max_chunks: usize,
}

impl DecodeBudget {
    /// A consumer's budget: one slot per thread of the CPU pool, none when
    /// the pool could not be started, for chunks of at least
    /// [`DECODE_AHEAD_MIN_CHUNK_BYTES`], up to [`DECODE_AHEAD_MAX_CHUNKS`] or
    /// the pool's thread count per run.
    pub(crate) fn for_consumer() -> Arc<Self> {
        let threads = cpu_pool::thread_count();
        Self::with_policy(threads, DECODE_AHEAD_MIN_CHUNK_BYTES, DECODE_AHEAD_MAX_CHUNKS.min(threads))
    }

    /// A budget of `slots` slots, splitting a fetch's run of decodable
    /// batches into up to `max_chunks` chunks of at least `min_chunk_bytes`
    /// on the wire, a fetch holding `min_chunk_bytes` or less being left to
    /// its cursor.
    fn with_policy(slots: usize, min_chunk_bytes: usize, max_chunks: usize) -> Arc<Self> {
        Arc::new(Self { free: AtomicUsize::new(slots), min_chunk_bytes, max_chunks: max_chunks.max(1) })
    }

    /// A budget of `slots` slots decoding ahead every compressed batch,
    /// whatever its size, as a chunk of its own, so a test's small batches
    /// are decoded ahead one job per batch.
    #[cfg(test)]
    pub(crate) fn with_slots(slots: usize) -> Arc<Self> {
        Self::with_policy(slots, 0, usize::MAX)
    }

    /// A budget of `slots` slots decoding ahead fetches holding more than
    /// `min_chunk_bytes`, each run as a single chunk.
    #[cfg(test)]
    pub(crate) fn with_slots_and_min_chunk_bytes(slots: usize, min_chunk_bytes: usize) -> Arc<Self> {
        Self::with_policy(slots, min_chunk_bytes, 1)
    }

    /// How many slots are free.
    #[cfg(test)]
    pub(crate) fn free_slots_for_test(&self) -> usize {
        self.free.load(Ordering::Acquire)
    }

    /// Whether a slot is free.
    pub(crate) fn has_free_slot(&self) -> bool {
        self.free.load(Ordering::Acquire) > 0
    }

    /// Takes a free slot, given back when the returned [`DecodeSlot`] is
    /// dropped.
    fn try_acquire(self: &Arc<Self>) -> Option<DecodeSlot> {
        let mut free = self.free.load(Ordering::Acquire);
        loop {
            let left = free.checked_sub(1)?;
            match self.free.compare_exchange_weak(free, left, Ordering::AcqRel, Ordering::Acquire) {
                Ok(_) => return Some(DecodeSlot(Arc::clone(self))),
                Err(actual) => free = actual,
            }
        }
    }
}

impl std::fmt::Debug for DecodeBudget {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("DecodeBudget")
            .field("free", &self.free.load(Ordering::Relaxed))
            .field("min_chunk_bytes", &self.min_chunk_bytes)
            .field("max_chunks", &self.max_chunks)
            .finish()
    }
}

/// A slot of a [`DecodeBudget`], given back when dropped.
struct DecodeSlot(Arc<DecodeBudget>);

impl Drop for DecodeSlot {
    fn drop(&mut self) {
        self.0.free.fetch_add(1, Ordering::AcqRel);
    }
}

impl Drop for DecodeAhead {
    fn drop(&mut self) {
        self.pending.let_go(self.index);
    }
}

impl std::fmt::Debug for DecodeAhead {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("DecodeAhead")
            .field("batch_start", &self.batch_start)
            .field("index", &self.index)
            .field("done", &self.pending.is_done())
            .finish()
    }
}

impl CompletedFetch {
    /// Constructs a `CompletedFetch` for the given partition.
    ///
    /// Translates Java's
    /// `CompletedFetch(Logger, SubscriptionState, BufferSupplier,
    ///   TopicPartition, PartitionData, FetchMetricsAggregator, Long)` —
    /// minus the logger (we use the `log` crate). Phase M3 plumbs the
    /// `FetchMetricsAggregator` (dropped by Phase 7a).
    #[doc(alias = "org.apache.kafka.clients.consumer.internals.CompletedFetch#CompletedFetch")]
    pub(crate) fn with_full(
        subscriptions: Arc<Mutex<SubscriptionState>>,
        decompression_buffer_supplier: Arc<BufferSupplier>,
        partition: TopicPartition,
        partition_data: PartitionData,
        metric_aggregator: Arc<FetchMetricsAggregator>,
        fetch_offset: i64,
    ) -> Self {
        let aborted_transactions = build_aborted_transactions(&partition_data);
        let topic_arc: Arc<str> = Arc::from(partition.topic());
        Self {
            partition,
            topic_arc,
            partition_data,
            subscriptions: Some(subscriptions),
            decompression_buffer_supplier,
            cursor: None,
            decode_ahead: VecDeque::new(),
            decode_budget: None,
            decode_run: None,
            undecodable_batch: None,
            decodable_chunk: None,
            decode_parked: false,
            counted_as_wanting_decode_slot: false,
            #[cfg(test)]
            decodes_started: 0,
            #[cfg(test)]
            decoded_ahead_batches: 0,
            #[cfg(test)]
            decodes_claimed: 0,
            #[cfg(test)]
            decodes_left_to_cursor: 0,
            #[cfg(test)]
            claims_unstarted_decodes: false,
            aborted_producer_ids: FxHashSet::default(),
            aborted_transactions,
            cached_record_error: None,
            corrupt_last_record: false,
            records_read: 0,
            bytes_read: 0,
            metric_aggregator: Some(metric_aggregator),
            next_fetch_offset: fetch_offset,
            last_epoch: None,
            is_consumed: false,
            exhausted: false,
            #[cfg(test)]
            on_drain_for_test: None,
            initialized: false,
            // DIAGNOSTIC: stamp construction time only when fetch_diag is on.
            created_at: log::log_enabled!(target: "fetch_diag", log::Level::Info).then(std::time::Instant::now),
        }
    }

    /// Lightweight constructor used by tests / [`FetchBuffer`] when the
    /// subscription state is not yet wired. The fetch gets a buffer pool of
    /// its own.
    #[doc(alias = "org.apache.kafka.clients.consumer.internals.CompletedFetch#CompletedFetch")]
    #[cfg_attr(not(test), expect(dead_code))]
    pub(crate) fn new(partition: TopicPartition, partition_data: PartitionData) -> Self {
        let aborted_transactions = build_aborted_transactions(&partition_data);
        let topic_arc: Arc<str> = Arc::from(partition.topic());
        let decompression_buffer_supplier = Arc::new(BufferSupplier::create());
        Self {
            partition,
            topic_arc,
            partition_data,
            subscriptions: None,
            decompression_buffer_supplier,
            cursor: None,
            decode_ahead: VecDeque::new(),
            decode_budget: None,
            decode_run: None,
            undecodable_batch: None,
            decodable_chunk: None,
            decode_parked: false,
            counted_as_wanting_decode_slot: false,
            #[cfg(test)]
            decodes_started: 0,
            #[cfg(test)]
            decoded_ahead_batches: 0,
            #[cfg(test)]
            decodes_claimed: 0,
            #[cfg(test)]
            decodes_left_to_cursor: 0,
            #[cfg(test)]
            claims_unstarted_decodes: false,
            aborted_producer_ids: FxHashSet::default(),
            aborted_transactions,
            cached_record_error: None,
            corrupt_last_record: false,
            records_read: 0,
            bytes_read: 0,
            metric_aggregator: None,
            next_fetch_offset: 0,
            last_epoch: None,
            is_consumed: false,
            exhausted: false,
            #[cfg(test)]
            on_drain_for_test: None,
            initialized: false,
            created_at: None,
        }
    }

    /// Gives the fetch its consumer's budget of decodings ahead. Starts
    /// nothing: the [`FetchBuffer`] offers its fetches the budget's slots in
    /// the order the application reads them
    /// ([`Self::maybe_start_decode_ahead`]).
    pub(crate) fn set_decode_budget(&mut self, budget: Arc<DecodeBudget>) {
        self.decode_budget = Some(budget);
    }

    /// Starts decoding ahead of the cursor the chunks after those it decodes
    /// already ([`DecodeRun`]), each in a slot of the consumer's
    /// [`DecodeBudget`], while the fetch wants a decode slot
    /// ([`Self::wants_decode_slot`]), the CPU pool runs (a background task
    /// never decodes in its place), and a slot is free. Called when the fetch
    /// is offered slots by the [`FetchBuffer`], when the application starts
    /// reading it, and as the cursor moves past each batch, so a fetch that
    /// found too few slots free starts its other chunks later.
    pub(crate) fn maybe_start_decode_ahead(&mut self) {
        self.start_decode_ahead(false);
    }

    /// [`Self::maybe_start_decode_ahead`] when the cursor installs its next
    /// batch now, in the same call: when nothing is decoded ahead, that batch
    /// is left to the cursor, which would claim a decoding started for it
    /// before any pool thread could run it, and the chunks start at the batch
    /// after it.
    fn start_decode_ahead_past_the_batch_installed_now(&mut self) {
        self.start_decode_ahead(true);
    }

    fn start_decode_ahead(&mut self, installs_next_now: bool) {
        while let Some((batch_start, batch)) = self.decode_target(installs_next_now) {
            if cpu_pool::thread_count() == 0 {
                return;
            }
            let Some(budget) = self.decode_budget.as_ref() else {
                return;
            };
            let Some(slot) = budget.try_acquire() else {
                return;
            };
            let buffer = match &self.cursor {
                Some(cursor) => cursor.memory_records.buffer_bytes(),
                None => match self.partition_data.records.as_ref() {
                    Some(records) => records,
                    None => return,
                },
            };
            let mark = self.decode_run.as_ref().and_then(|run| run.mark_after(batch_start));
            let (chunk, _) = DecodeAhead::chunk(buffer, batch_start, batch, mark);
            DecodeAhead::start_chunk(buffer, chunk, &self.decompression_buffer_supplier, slot, &mut self.decode_ahead);
            #[cfg(test)]
            {
                self.decodes_started += 1;
            }
        }
    }

    /// Whether a free slot of the consumer's [`DecodeBudget`] would start
    /// another chunk's decoding: the fetch has a budget, is not consumed or
    /// parked, and the batch after the last it decodes, or the batch its
    /// cursor installs next when it decodes none, is a compressed data batch
    /// starting a chunk of its run ([`DecodeRun`]). Only the headers of the
    /// chunk's batches are read, and the answer is kept, so asking again is
    /// cheap.
    pub(crate) fn wants_decode_slot(&mut self) -> bool {
        self.decode_target(false).is_some()
    }

    /// The batch [`Self::maybe_start_decode_ahead`] would start a chunk's
    /// decoding from next, if any (see [`Self::wants_decode_slot`]), and what
    /// its header says.
    ///
    /// The first batch not yet installed or decoded ahead starts a run
    /// ([`DecodeRun`]) unless it lies in the run already split: a fetch
    /// holding [`DecodeBudget::min_chunk_bytes`] or less from it to its end
    /// is left to the cursor. A batch that is not decoded ahead ends the run:
    /// nothing after it is decoded ahead until the cursor has installed it,
    /// and a new run then starts from the batch after it. A chunk cut short
    /// by such a batch to the minimum or less is left to the cursor too. With
    /// `installs_next_now`, and nothing decoded ahead, the batch the cursor
    /// installs next is skipped too
    /// ([`Self::start_decode_ahead_past_the_batch_installed_now`]).
    fn decode_target(&mut self, installs_next_now: bool) -> Option<(usize, DecodableBatch)> {
        if self.is_consumed || self.decode_parked {
            return None;
        }
        let budget = self.decode_budget.as_ref()?;
        let (min_chunk_bytes, max_chunks) = (budget.min_chunk_bytes, budget.max_chunks);
        self.drop_decodes_behind_cursor();
        let batch_start = match (self.decode_ahead.back(), &self.cursor) {
            (Some(last), _) => last.batch_start + last.size,
            (None, Some(cursor)) => cursor.next_batch_start?,
            (None, None) => 0,
        };
        let buffer = match &self.cursor {
            Some(cursor) => cursor.memory_records.buffer_bytes(),
            None => self.partition_data.records.as_ref()?,
        };
        let installed_now = installs_next_now
            && self.decode_ahead.is_empty()
            && self.cursor.as_ref().is_none_or(|cursor| cursor.records_remaining <= 0);
        let batch_start = if installed_now {
            let unread = buffer.get(batch_start..)?;
            batch_start + ByteBufferLogInputStream::new(unread, i32::MAX).next_batch_size().ok()??
        } else {
            batch_start
        };
        if self.undecodable_batch == Some(batch_start) {
            return None;
        }
        if self.decode_run.as_ref().is_none_or(|run| batch_start < run.start) {
            // A fetch whose rest is too small for a chunk is read by the cursor.
            let total = buffer.len().saturating_sub(batch_start);
            if total <= min_chunk_bytes {
                self.undecodable_batch = Some(batch_start);
                return None;
            }
            self.decode_run = Some(DecodeRun::new(batch_start, total, min_chunk_bytes, max_chunks));
            self.decodable_chunk = None;
        }
        let Some(batch) = DecodeAhead::decodable(buffer, batch_start) else {
            // The batch ends the run.
            self.undecodable_batch = Some(batch_start);
            self.decode_run = None;
            return None;
        };
        if self.decodable_chunk == Some(batch_start) {
            return Some((batch_start, batch));
        }
        // A chunk cut short to the minimum or less by a batch that is not
        // decoded ahead is read by the cursor too: a job would not repay
        // itself.
        let mark = self.decode_run.as_ref().and_then(|run| run.mark_after(batch_start));
        let (mut chunk, cut_short) = DecodeAhead::chunk(buffer, batch_start, batch, mark);
        if cut_short && chunk.iter().map(|(_, batch)| batch.size).sum::<usize>() <= min_chunk_bytes {
            self.undecodable_batch = Some(batch_start);
            self.decode_run = None;
            return None;
        }
        self.decodable_chunk = Some(batch_start);
        let (_, batch) = chunk.swap_remove(0);
        Some((batch_start, batch))
    }

    /// Gives up the decodings of batches the cursor has moved past without
    /// installing them from their decoding: those it skipped or refused, and
    /// all of them once it has no batch left.
    fn drop_decodes_behind_cursor(&mut self) {
        let Some(cursor) = &self.cursor else {
            return;
        };
        match cursor.next_batch_start {
            Some(next) => {
                while self.decode_ahead.front().is_some_and(|ahead| ahead.batch_start < next) {
                    self.pop_front_decode();
                }
            },
            None => self.clear_decodes(),
        }
    }

    /// Takes the decoding of the first batch decoded ahead out of the fetch.
    fn pop_front_decode(&mut self) -> Option<DecodeAhead> {
        self.decode_ahead.pop_front()
    }

    /// Gives up every decoding ahead.
    fn clear_decodes(&mut self) {
        self.decode_ahead.clear();
    }

    /// Parks the fetch while its partition is paused: gives up the decodings
    /// of its next batches, each slot coming back once its memory is freed,
    /// for the fetches the application reads, and decodes nothing ahead until
    /// the application reads the fetch again (`fetch_records`). The batch the
    /// cursor has installed is kept, so no record is lost or read twice.
    ///
    /// When that batch was decoded ahead, its records are a slice of its
    /// chunk's output, so the parked fetch keeps the whole chunk until the
    /// partition is resumed and the cursor reads past the batch: at most
    /// [`DECODE_AHEAD_MAX_BYTES`] plus one record per paused partition, which
    /// the [`DecodeBudget`] does not count, as its slot has come back.
    pub(crate) fn park_decode_ahead(&mut self) {
        self.clear_decodes();
        self.decode_parked = true;
    }

    /// How many batches the cursor installed from a decoding ahead.
    #[cfg(test)]
    pub(crate) fn decoded_ahead_batches_for_test(&self) -> usize {
        self.decoded_ahead_batches
    }

    /// Whether a decoding ahead is held, waiting until every one held has
    /// finished, so what they hold is settled.
    #[cfg(test)]
    pub(crate) fn settled_decode_ahead_for_test(&self) -> bool {
        for ahead in &self.decode_ahead {
            while !ahead.pending.is_done() {
                std::thread::yield_now();
            }
        }
        !self.decode_ahead.is_empty()
    }

    /// The decoding of the batch the cursor installs next, when a pool thread
    /// runs it and reads that batch: `fetch_records` waits for it
    /// ([`ChunkDecode::wait`]) rather than [`Self::load_next_batch`] reading
    /// the batch a second time. Only the first decoding
    /// held is waited for; those after it finish in their slots meanwhile.
    /// One no pool thread has started is claimed here instead
    /// ([`ChunkDecode::claim_unless_running`]), and the cursor reads the
    /// batch itself.
    fn pending_decode_of_next_batch(&mut self) -> Option<Arc<ChunkDecode>> {
        self.drop_decodes_behind_cursor();
        let cursor = self.cursor.as_ref()?;
        if cursor.records_remaining > 0 {
            return None;
        }
        let ahead = self.decode_ahead.front()?;
        if cursor.next_batch_start != Some(ahead.batch_start) {
            return None;
        }
        #[cfg(test)]
        if !self.claims_unstarted_decodes {
            return (!ahead.pending.is_done()).then(|| Arc::clone(&ahead.pending));
        }
        ahead.claim_unless_running().then(|| Arc::clone(&ahead.pending))
    }

    /// Returns the offset the next fetch round should start at.
    #[doc(alias = "org.apache.kafka.clients.consumer.internals.CompletedFetch#nextFetchOffset")]
    pub(crate) fn next_fetch_offset(&self) -> i64 {
        self.next_fetch_offset
    }

    /// The per-response metric aggregator, if this fetch has one.
    ///
    /// Lets `FetchCollector::initialize`'s finally record a zero contribution for a
    /// fetch it is about to discard — Java's
    /// `completedFetch.recordAggregatedMetrics(0, 0)`
    /// (`FetchCollector#initialize`). A discarded fetch never reaches `drain`, so
    /// without it the aggregator never hears about that partition at all.
    pub(crate) fn metric_aggregator(&self) -> Option<Arc<FetchMetricsAggregator>> {
        self.metric_aggregator.clone()
    }

    /// Returns the most recent partition-leader epoch observed in a batch.
    #[doc(alias = "org.apache.kafka.clients.consumer.internals.CompletedFetch#lastEpoch")]
    pub(crate) fn last_epoch(&self) -> Option<i32> {
        self.last_epoch
    }

    /// Returns whether this fetch has been initialized (i.e. the cursor
    /// has been positioned at the first batch).
    #[doc(alias = "org.apache.kafka.clients.consumer.internals.CompletedFetch#isInitialized")]
    pub(crate) fn is_initialized(&self) -> bool {
        self.initialized
    }

    /// Marks this fetch as initialized. Called by Phase 7b's
    /// `FetchCollector` after position validation.
    #[doc(alias = "org.apache.kafka.clients.consumer.internals.CompletedFetch#setInitialized")]
    pub(crate) fn set_initialized(&mut self) {
        self.initialized = true;
    }

    /// Returns whether the fetch has been fully consumed (or drained).
    #[doc(alias = "org.apache.kafka.clients.consumer.internals.CompletedFetch#isConsumed")]
    pub(crate) fn is_consumed(&self) -> bool {
        self.is_consumed
    }

    /// Returns whether iteration reached the end of the records (KAFKA-15529).
    #[doc(alias = "org.apache.kafka.clients.consumer.internals.CompletedFetch#isExhausted")]
    pub(crate) fn is_exhausted(&self) -> bool {
        self.exhausted
    }

    /// Drops iteration state and marks the fetch consumed. Idempotent.
    #[doc(alias = "org.apache.kafka.clients.consumer.internals.CompletedFetch#drain")]
    pub(crate) fn drain(&mut self) {
        #[cfg(test)]
        if let Some(hook) = self.on_drain_for_test.as_mut() {
            hook();
        }
        if self.is_consumed {
            return;
        }
        self.cursor = None;
        // Gives up the batches decoded ahead that will not be read now.
        self.clear_decodes();
        self.cached_record_error = None;
        self.is_consumed = true;
        // Report this partition's totals to the per-response aggregator
        // exactly once (Java `recordAggregatedMetrics`). The aggregator writes
        // the fetch-level / per-topic sensors once every partition has drained.
        if let Some(aggregator) = &self.metric_aggregator {
            aggregator.record(&self.partition, self.bytes_read, self.records_read);
        }
        if self.bytes_read > 0
            && let Some(subscriptions) = &self.subscriptions
        {
            // Nudge SubscriptionState to keep partitions of the same
            // topic adjacent (improves wire-protocol serialization
            // locality).
            let mut guard = subscriptions.lock().expect("SubscriptionState mutex poisoned");
            guard.move_partition_to_end(&self.partition);
        }
    }

    /// Lazily initializes the batch cursor on first call.
    ///
    /// §27 zero-copy: we *move* the partition's `records` buffer out of
    /// `partition_data` into the cursor's `MemoryRecords` — there is NO copy.
    /// The fetch payload arrives owned by exactly one buffer; that single
    /// buffer becomes the cursor's `MemoryRecords` and is the canonical owner
    /// of the record bytes that every per-record [`DefaultRecordRef`] borrows
    /// from. Initialization is deferred until the first `fetch_records` call so
    /// empty fetches incur no setup cost.
    ///
    /// All readers of `partition_data.records` (notably
    /// `FetchCollector::initialize`, which snapshots the records size before
    /// any record is decoded) run strictly before this point, so taking
    /// ownership here is safe; a subsequent read would observe `None`
    /// (treated as an empty records buffer).
    fn ensure_cursor(&mut self) {
        if self.cursor.is_some() {
            return;
        }
        // §27: single move (no clone, no per-record copy). Bounded by
        // partition size and runs at most once.
        // `partition_data.records` is already a refcounted `bytes::Bytes`
        // sliced from the FetchResponse payload (BytesReader, §27); moving it
        // into `MemoryRecords` is an O(1) refcount move, no copy.
        let records_buffer = self.partition_data.records.take().unwrap_or_default();
        let memory_records = MemoryRecords::new(records_buffer);
        self.cursor = Some(BatchCursor {
            memory_records,
            next_batch_start: Some(0),
            current_batch: None,
            record_source: RecordSource::None,
            record_byte_offset: 0,
            records_remaining: 0,
        });
    }

    /// Pulls up to `max_records` records out of the fetch, decoding each
    /// via the supplied deserializers, and appends them to `out`.
    ///
    /// Mirrors Java's
    /// `<K, V> List<ConsumerRecord<K, V>> fetchRecords(FetchConfig, Deserializers<K, V>, int)`,
    /// except that the caller owns the list the records go to, so that a
    /// caller whose future is dropped still holds what was decoded.
    ///
    /// # Cancellation
    ///
    /// Cancel-safe: the record cursor and `next_fetch_offset` move past a
    /// record only once both its deserializers have resolved and the record
    /// is in `out`. A call dropped while a deserializer is pending leaves the
    /// cursor on that record, so the next call decodes it again; every record
    /// before it is in `out`, and the fetch's position (`next_fetch_offset`)
    /// is the one after the last of them.
    ///
    /// # Errors
    ///
    /// Returns the cached deserialization error from the previous call
    /// (Java's `corruptLastRecord` re-raise path), or a fresh
    /// deserialization error if a record fails to decode and no records
    /// were successfully decoded in this call.
    #[doc(alias = "org.apache.kafka.clients.consumer.internals.CompletedFetch#fetchRecords")]
    pub(crate) async fn fetch_records<K, V>(
        &mut self,
        config: &FetchConfig,
        key_deserializer: &dyn DynDeserializer<K>,
        value_deserializer: &dyn DynDeserializer<V>,
        max_records: i32,
        out: &mut Vec<ConsumerRecord<K, V>>,
    ) -> Result<(), Error>
    where
        K: Send + 'static,
        V: Send + 'static,
    {
        if self.corrupt_last_record {
            // Java: `throw new KafkaException("Received exception when fetching the
            // next record from " + partition + ". If needed, please seek past the
            // record to continue consumption.", cachedRecordException)` — a *bare*
            // `KafkaException` (so `is_kafka_error()` is true and
            // `FetchCollector`'s swallow guard applies) carrying the cached
            // record exception as its cause, not the cached exception itself.
            let message = format!(
                "Received an error when fetching the next record from {}. If needed, please seek past the record to continue consumption.",
                self.partition
            );
            return Err(match self.cached_record_error.clone() {
                Some(cause) => Error::kafka_message_source(message, cause),
                None => Error::kafka_message(message),
            });
        }
        if self.is_consumed || max_records <= 0 {
            return Ok(());
        }

        // Java's `records.isEmpty()` is about this call's records, not those
        // the caller already holds.
        let records_before = out.len();
        // Java wraps the whole record loop in
        //   try { ... }
        //   catch (SerializationException se) { cachedRecordException = se;
        //       if (records.isEmpty()) throw se; }
        //   catch (KafkaException e) { cachedRecordException = e;
        //       if (records.isEmpty()) throw new KafkaException(
        //           "Received exception when fetching the next record from ...", e); }
        //   return records;
        // (`org.apache.kafka.clients.consumer.internals.CompletedFetch#fetchRecords`).
        // Three effects per arm: cache the
        // error, propagate ONLY when nothing was decoded, and — for the broad
        // arm — wrap in the "seek past the record" message with the original as
        // the cause. When records ARE in hand the error is swallowed and the
        // prefix returned, so a corrupt batch does not discard the records
        // already decoded before it.
        let loop_result = self
            .fetch_records_loop(config, key_deserializer, value_deserializer, max_records, out)
            .await;
        let none_decoded = out.len() == records_before;
        match loop_result {
            Ok(()) => Ok(()),
            // `catch (SerializationException se)` comes FIRST in Java, so it
            // wins over the broad arm. `RecordDeserializationException extends
            // SerializationException`, hence both variants.
            Err(err @ (Error::Serialization(_) | Error::RecordDeserialization(_))) => {
                self.cached_record_error = Some(err.clone());
                if none_decoded {
                    // Java rethrows `se` itself — no message wrap.
                    Err(err)
                } else {
                    Ok(())
                }
            },
            // `catch (KafkaException e)`. A non-`KafkaException` (Java's
            // `java.lang` runtime exceptions, which are siblings of
            // `KafkaException`) matches NEITHER clause: it escapes uncached and
            // unwrapped.
            Err(err) if err.is_kafka_error() => {
                self.cached_record_error = Some(err.clone());
                if none_decoded {
                    Err(Error::KafkaError(KafkaError::with_message_source(
                        Errors::UnknownServerError,
                        format!(
                            "Received an error when fetching the next record from {}. If needed, please seek past the record to continue consumption.",
                            self.partition
                        ),
                        err,
                    )))
                } else {
                    Ok(())
                }
            },
            Err(err) => Err(err),
        }
    }

    /// The body of Java's `try` block inside `fetchRecords`
    /// (`CompletedFetch#fetchRecords`).
    ///
    /// Split out so the caller can apply Java's two `catch` arms once, with
    /// access to the records decoded so far — which is what decides between
    /// propagating and swallowing. Every error exit below simply returns `Err`,
    /// exactly as Java's loop body simply throws.
    async fn fetch_records_loop<K, V>(
        &mut self,
        config: &FetchConfig,
        key_deserializer: &dyn DynDeserializer<K>,
        value_deserializer: &dyn DynDeserializer<V>,
        max_records: i32,
        out: &mut Vec<ConsumerRecord<K, V>>,
    ) -> Result<(), Error>
    where
        K: Send + 'static,
        V: Send + 'static,
    {
        self.ensure_cursor();
        // The application reads this fetch now: a fetch that was offered too
        // few slots while it was queued, or was parked while its partition
        // was paused, starts its chunks.
        self.decode_parked = false;
        self.start_decode_ahead_past_the_batch_installed_now();
        // Preallocate the output Vec to avoid the realloc churn of growing from
        // zero on every batch. At this point no batch has been loaded yet
        // (`ensure_cursor` defers parsing the first batch to the loop below, so
        // `records_remaining == 0` here and the batch's record count is not yet
        // known). Blindly reserving `max_records` (= `max.poll.records`, default
        // 500) would over-allocate ~hundreds of `ConsumerRecord` slots for small
        // fetches. We therefore cap the preallocation to a small constant: the
        // common steady-state fetch returns far fewer records than the cap, and
        // a larger fetch simply grows the Vec a couple more times — far cheaper
        // than the per-poll over-allocation. 512 covers the default
        // `max.poll.records` (500) without exceeding it for typical configs.
        let initial_capacity = (max_records as usize).min(512);
        out.reserve(initial_capacity);

        // §27 / CLAUDE.md §13 metrics-cost invariant (Milestone-9 Phase M8):
        // this per-record loop performs NO `Sensor.record(...)`. The only
        // metric work per record is the pure `records_read += 1; bytes_read
        // += size;` i32 accumulation below. The windowed `Sensor` recording
        // (the `FetchMetricsAggregator.record` → `FetchMetricsManager`
        // bytes/records/throttle/latency sensors) fires exactly once per
        // partition in `drain()`, never here. Adding a `Sensor.record` to this
        // loop would (a) take the sensor mutex per record and (b) potentially
        // allocate in the windowed-stat ring buffer per record — both forbidden
        // on the receive hot path. The guard test
        // `test_per_record_loop_is_pure_counter_no_sensor_record` asserts the
        // loop body allocates zero per record with an aggregator attached.
        for _ in 0..max_records {
            // Only advance to the next record if there was no cached
            // exception. Otherwise re-deserialize the last one so the
            // user can retry after fixing whatever state they like.
            if self.cached_record_error.is_none() {
                let has_next = loop {
                    // The batch the cursor installs next may still be decoding
                    // on the CPU pool. Wait for it here, where a dropped call
                    // keeps it (it is held by `self`), not in
                    // `load_next_batch`, which would block the task. Nothing
                    // has moved: the cursor is still at the end of its batch.
                    // `advance_to_next_fetched_record` comes back here
                    // whenever it reaches such a batch, after skipping control
                    // records, records before the fetch offset or an aborted
                    // batch. This waits for the chunk's whole job, whatever
                    // the poll's timeout and with no `wakeup()` raced against
                    // it: at most one chunk's decoding ([`ChunkDecode`]).
                    if let Some(pending) = self.pending_decode_of_next_batch() {
                        pending.wait().await;
                    }
                    self.corrupt_last_record = true;
                    let advanced = match self.advance_to_next_fetched_record(config) {
                        Ok(advanced) => advanced,
                        Err(err) => {
                            // The fetch fails at this record on every call
                            // from here (`corrupt_last_record`), so nothing
                            // after it is read: the decodings ahead of it give
                            // their slots back, and none is started again.
                            self.park_decode_ahead();
                            return Err(err);
                        },
                    };
                    self.corrupt_last_record = false;
                    match advanced {
                        Advance::Record => break true,
                        Advance::End => break false,
                        Advance::AwaitDecode => {},
                    }
                };
                if !has_next {
                    break;
                }
            } else if self.peek_current_record()?.is_none() {
                break;
            }

            // §27: read the record as a borrowing `DefaultRecordRef` — the
            // key/value bytes are slices into the fetch (or decompression)
            // buffer, never copied. They are handed to the deserializers as
            // `Bytes` sharing that buffer (`slice_ref`: a reference count, no
            // copy), so the borrow of `self` ends before the deserializers are
            // awaited.
            let key_bytes: Option<bytes::Bytes>;
            let value_bytes: Option<bytes::Bytes>;
            let leader_epoch;
            let timestamp_type;
            let key_size;
            let value_size;
            let offset;
            let timestamp;
            let record_size_in_bytes;
            let record_bytes_consumed;
            let mut headers_owned;
            {
                // Verified non-empty: `advance_to_next_fetched_record` returned
                // `true` (or a cached exception positioned us here and the
                // `peek` above returned `Some`). The `?` propagates a
                // malformed-record-body error; a `None` here would mean the
                // record went missing between positioning and reading, which
                // is the premature-EOF (declared count > actual) state — surface
                // it as a recoverable error rather than panicking.
                let Some((record, batch_meta)) = self.peek_current_record()? else {
                    return Err(premature_eof_error(&self.partition));
                };
                // §27: the refcounted buffer that owns this record's key/value
                // bytes, which the key and value are sliced from.
                let Some(source_bytes) = self.current_record_source_bytes() else {
                    return Err(premature_eof_error(&self.partition));
                };
                // The only owned copy of record payload on the happy path:
                // the §27-sanctioned `RecordHeaders` (Milestone-8 holds
                // owned headers on the emitted `ConsumerRecord`).
                // By the cause's message, not its class-prefixed `Display`, as in
                // `peek_current_record`.
                let headers_vec = record.headers().map_err(|e| {
                    Error::InvalidRecord(InvalidRecordError::new(format!(
                        "Record for partition {} at offset {} has invalid headers, cause: {}",
                        self.partition,
                        record.offset(),
                        e.message()
                    )))
                })?;
                headers_owned = RecordHeaders::with_header_iter(headers_vec);
                key_bytes = record.key().map(|key| source_bytes.slice_ref(key));
                value_bytes = record.value().map(|value| source_bytes.slice_ref(value));
                leader_epoch = maybe_leader_epoch(batch_meta.partition_leader_epoch);
                timestamp_type = batch_meta.timestamp_type;
                key_size = record.key_size();
                value_size = record.value_size();
                offset = record.offset();
                timestamp = record.timestamp();
                record_size_in_bytes = record.size_in_bytes();
                record_bytes_consumed = record.size_in_bytes() as usize;
            }

            // Java's `org.apache.kafka.clients.consumer.internals.CompletedFetch#parseRecord` hands each
            // deserializer the record's own buffer, `record.key()` /
            // `record.value()`; `deserialize_with_headers_bytes` is that call,
            // its default forwarding the borrowed bytes. Nothing has moved yet:
            // a call dropped here decodes this record again (see
            // `fetch_records`).
            let topic_str: &str = &self.topic_arc;
            let key_result = match &key_bytes {
                None => Ok(None),
                Some(key) => DynDeserializer::deserialize_with_headers_bytes(
                    key_deserializer,
                    topic_str,
                    &mut headers_owned,
                    key,
                )
                .await
                .map(Some),
            };
            // Java's `org.apache.kafka.clients.consumer.internals.CompletedFetch#parseRecord` is
            // two sequential `try` blocks and the first one's catch *throws*, so the value
            // deserializer is never invoked for a record whose key failed. Running
            // it anyway is observable: a user deserializer may count, cache or log,
            // and it would do so for a record Java never hands it. The key error is
            // returned below before this value is read, so `Ok(None)` here is inert.
            let value_result = if key_result.is_err() {
                Ok(None)
            } else {
                match &value_bytes {
                    None => Ok(None),
                    Some(value) => DynDeserializer::deserialize_with_headers_bytes(
                        value_deserializer,
                        topic_str,
                        &mut headers_owned,
                        value,
                    )
                    .await
                    .map(Some),
                }
            };
            // Java's `newRecordDeserializationException` carries the offending
            // record's RAW key and value buffers (`record.key()` /
            // `record.value()`) so a consumer error handler can inspect them,
            // BOTH regardless of which side failed. They are copied out ONLY
            // when a deserializer actually failed, so on the happy path §27's
            // "no per-record payload copy" guarantee holds.
            let (mut error_key_bytes, mut error_value_bytes) = if key_result.is_err() || value_result.is_err() {
                (
                    key_bytes.as_deref().map(<[u8]>::to_vec),
                    value_bytes.as_deref().map(<[u8]>::to_vec),
                )
            } else {
                (None, None)
            };

            let key = match key_result {
                Ok(k) => k,
                Err(e) => {
                    let err = wrap_deserialization_error(
                        DeserializationOrigin::Key,
                        &self.partition,
                        offset,
                        timestamp,
                        timestamp_type,
                        error_key_bytes.take(),
                        error_value_bytes.take(),
                        Some(headers_owned.clone()),
                        e,
                    );
                    // Java's `catch (SerializationException se)` in the caller
                    // caches this and decides propagate-vs-swallow from
                    // `records.isEmpty()`. Java logs the failing deserializer
                    // inside `parseRecord` before throwing.
                    error!("Key deserialization failed for {} at offset {}", self.partition, offset);
                    return Err(err);
                },
            };
            let value = match value_result {
                Ok(v) => v,
                Err(e) => {
                    let err = wrap_deserialization_error(
                        DeserializationOrigin::Value,
                        &self.partition,
                        offset,
                        timestamp,
                        timestamp_type,
                        error_key_bytes.take(),
                        error_value_bytes.take(),
                        Some(headers_owned.clone()),
                        e,
                    );
                    error!("Value deserialization failed for {} at offset {}", self.partition, offset);
                    return Err(err);
                },
            };

            // §27: cheap Arc clone — atomic pointer bump, no UTF-8 copy.
            let topic_arc = Arc::clone(&self.topic_arc);
            let consumer_record = ConsumerRecord::with_options(
                ConsumerRecordOptionsBuilder::new()
                    .set_topic(topic_arc)
                    .set_partition(self.partition.partition())
                    .set_offset(offset)
                    .set_key(key)
                    .set_value(value)
                    .set_timestamp(timestamp)
                    .set_timestamp_type(timestamp_type)
                    .set_serialized_key_size(key_size)
                    .set_serialized_value_size(value_size)
                    .set_headers(headers_owned)
                    .set_leader_epoch(leader_epoch)
                    .build()?,
            );
            self.records_read += 1;
            self.bytes_read += record_size_in_bytes;
            self.next_fetch_offset = offset + 1;
            self.cached_record_error = None;
            out.push(consumer_record);
            // Advance the record cursor — we successfully consumed this
            // record.
            self.advance_record_cursor(record_bytes_consumed);
        }

        Ok(())
    }

    /// Releases the current batch's record bytes once the batch is exhausted:
    /// Java's `CompletedFetch#maybeCloseRecordStream`, which
    /// `CompletedFetch#nextFetchedRecord` calls before it takes the next batch.
    ///
    /// For a compressed batch this drops the batch's [`RecordStream`] — its
    /// decompressor, read buffer and last record — before the next batch's
    /// stream is opened, so a fetch holds one stream at a time, not two. The
    /// read buffer goes back to the fetch's pool, for the next batch to take,
    /// as Java's `records.close()` releases it.
    /// Records a zero-copy deserializer sliced from their buffers keep their
    /// own reference, so each such buffer lives on until its record is dropped.
    /// `drain()`, Java's other caller, drops the whole cursor instead.
    #[doc(alias = "org.apache.kafka.clients.consumer.internals.CompletedFetch#maybeCloseRecordStream")]
    fn maybe_close_record_stream(&mut self) {
        if let Some(cursor) = self.cursor.as_mut() {
            cursor.record_source = RecordSource::None;
        }
    }

    /// Advances the cursor to the next record that should be returned
    /// to the user, skipping out-of-range, aborted-transaction, and
    /// control batches per READ_COMMITTED semantics.
    ///
    /// Returns `Ok(true)` if a record is positioned at the cursor and
    /// ready to be read via [`Self::peek_current_record`]. Returns
    /// `Ok(false)` when iteration is exhausted; in that case the fetch is
    /// marked exhausted (not drained: see [`Self::is_exhausted`]) and
    /// `next_fetch_offset` is advanced to the end of the last batch.
    ///
    /// §27 zero-copy note: the previous version returned an owned
    /// `(DefaultRecord, BatchMetadata)` tuple, which forced a deep clone
    /// of the record's key + value bytes on every iteration. The current
    /// version returns a boolean and leaves the cursor positioned at the
    /// next record's byte offset; callers use [`Self::peek_current_record`]
    /// to read it by reference.
    fn advance_to_next_fetched_record(&mut self, config: &FetchConfig) -> Result<Advance, Error> {
        loop {
            // Reload current batch if exhausted.
            let needs_new_batch = match &self.cursor {
                Some(cursor) => cursor.records_remaining <= 0,
                None => true,
            };
            if needs_new_batch {
                self.maybe_close_record_stream();
                // The next batch is still decoding on the CPU pool: the caller
                // waits for it rather than `load_next_batch` reading it again.
                if self.pending_decode_of_next_batch().is_some() {
                    return Ok(Advance::AwaitDecode);
                }
                let loaded = self.load_next_batch(config)?;
                if loaded == Load::AwaitDecode {
                    return Ok(Advance::AwaitDecode);
                }
                if loaded == Load::End {
                    // No more batches. Advance to the next-after-last-batch
                    // offset (mirrors Java's `nextFetchOffset = currentBatch.nextOffset()`).
                    if let Some(cursor) = &self.cursor
                        && let Some(batch_meta) = &cursor.current_batch
                    {
                        self.next_fetch_offset = batch_meta.next_offset;
                    }
                    // Java (KAFKA-15529,
                    // `org.apache.kafka.clients.consumer.internals.CompletedFetch#nextFetchedRecord`):
                    // mark the fetch exhausted; `FetchCollector` drains it after
                    // the position update.
                    self.exhausted = true;
                    return Ok(Advance::End);
                }
                // load_next_batch may have skipped the batch entirely for
                // aborted transactions; try again from the top.
                continue;
            }

            // Pull next record from current batch — peek-style; we don't
            // advance until the caller decodes it successfully.
            //
            // Scope the borrow so the early-skip mutations below can
            // touch the cursor freely.
            let (record_offset, record_bytes_consumed, is_control_batch) = {
                // Declared count > actual ("too many"): the batch header
                // declares more records than the record section actually
                // contains. `records_remaining > 0` (we did NOT take the
                // `needs_new_batch` branch), yet `peek_current_record` yields
                // `None` because the record bytes are exhausted. Java's
                // `DefaultRecordBatch.RecordIterator` reads past EOF and throws
                // `InvalidRecordException` ("...premature EOF reached"),
                // independent of CRC. Surface a recoverable error rather than
                // panicking via `.expect`.
                self.read_current_record()?;
                let Some((record, batch_meta)) = self.peek_current_record()? else {
                    return Err(premature_eof_error(&self.partition));
                };
                // Per-record CRC validation: v2 records carry no per-record
                // CRC (the CRC covers the whole batch and is checked in
                // `load_next_batch`), so `ensure_valid` is infallible here —
                // matching Java's `DefaultRecord`. The `config.check_crcs`
                // gate is therefore a no-op at the record level.
                (record.offset(), record.size_in_bytes() as usize, batch_meta.is_control_batch)
            };

            // Declared count < actual ("too little"): bytes follow the last
            // record the batch declares. Checked as that record is read, before
            // it is skipped or returned, as Java checks it.
            self.ensure_none_remaining(record_bytes_consumed)?;

            // Skip out-of-range records.
            if record_offset < self.next_fetch_offset {
                self.advance_record_cursor(record_bytes_consumed);
                continue;
            }

            if is_control_batch {
                // Control records are not returned to the user — advance
                // nextFetchOffset and skip.
                self.next_fetch_offset = record_offset + 1;
                self.advance_record_cursor(record_bytes_consumed);
                continue;
            }
            return Ok(Advance::Record);
        }
    }

    /// Advances the within-batch record cursor by `record_bytes_consumed`
    /// bytes and decrements the remaining-records count.
    fn advance_record_cursor(&mut self, record_bytes_consumed: usize) {
        if let Some(cursor) = &mut self.cursor {
            match &mut cursor.record_source {
                RecordSource::Stream(stream) => stream.consume(record_bytes_consumed),
                _ => cursor.record_byte_offset += record_bytes_consumed,
            }
            cursor.records_remaining -= 1;
        }
    }

    /// Reads the current record of a compressed batch out of its stream, for
    /// [`Self::peek_current_record`] to parse. An uncompressed batch's records
    /// are in place already, so for one this does nothing.
    ///
    /// # Errors
    ///
    /// The stream failed before the record was whole, reported the way
    /// `maybeEnsureValid` reports a bad batch ([`invalid_batch_error`]).
    fn read_current_record(&mut self) -> Result<(), Error> {
        let Some(cursor) = self.cursor.as_mut() else {
            return Ok(());
        };
        let (RecordSource::Stream(stream), Some(batch)) = (&mut cursor.record_source, &cursor.current_batch) else {
            return Ok(());
        };
        match stream.next_record() {
            Ok(_) => Ok(()),
            Err(e) => Err(invalid_batch_error(&self.partition, batch.base_offset, e.message())),
        }
    }

    /// Validates, when the current record is the last its batch declares, that
    /// no record bytes follow it. `record_size` is the current record's length.
    ///
    /// This is Java's `ensureNoneRemaining()`, which
    /// `DefaultRecordBatch.RecordIterator.next()` runs as it reads a batch's
    /// last declared record, throwing `InvalidRecordException` ("Incorrect
    /// declared batch size, records still remaining") instead of returning
    /// that record when the declared count is *fewer* than the records
    /// actually present (`DefaultRecordBatch.RecordIterator#next`). So the record is
    /// withheld and the position stays on it: the records before it are
    /// returned and the error comes on the next call, as Java's `fetchRecords`
    /// returns the records it has (`CompletedFetch#fetchRecords`), and seeking
    /// past the record lands on the batch's next offset. Java runs the check
    /// whether the record is then skipped or returned, independently of CRC,
    /// so it must fire even under `check.crcs=false`; and never for a batch
    /// declaring no records, whose iterator reads nothing. Without it the
    /// cursor would silently drop the trailing records.
    ///
    /// For an uncompressed batch this is O(1): it compares where the record
    /// ends against the (already-known) length of the batch's record section —
    /// no re-walk and no copy. A compressed batch's stream is read one byte
    /// further, as Java's `StreamRecordIterator` reads it, which also lets the
    /// codec verify the stream's trailing checksum.
    ///
    /// # Errors
    ///
    /// Records remain, or the compressed stream failed while looking for them
    /// (Java's `KafkaException("Error checking for remaining bytes after
    /// reading batch", e)`, `DefaultRecordBatch.StreamRecordIterator#ensureNoneRemaining`).
    fn ensure_none_remaining(&mut self, record_size: usize) -> Result<(), Error> {
        let Some(cursor) = self.cursor.as_mut() else {
            return Ok(());
        };
        let Some(batch) = cursor.current_batch.as_ref() else {
            return Ok(());
        };
        if cursor.records_remaining != 1 {
            return Ok(());
        }
        let records_remain = match &mut cursor.record_source {
            RecordSource::None => false,
            RecordSource::Borrowed(range) => cursor.record_byte_offset + record_size < range.len(),
            RecordSource::Decoded(records) => cursor.record_byte_offset + record_size < records.len(),
            RecordSource::Stream(stream) => stream
                .has_remaining()
                .map_err(|e| invalid_batch_error(&self.partition, batch.base_offset, e.message()))?,
        };
        if records_remain {
            return Err(records_remaining_error(&self.partition));
        }
        Ok(())
    }

    /// Returns the refcounted buffer that owns the current batch's record
    /// bytes, so per-record key/value slices can be handed to the deserializer
    /// as zero-copy `Bytes` via [`bytes::Bytes::slice_ref`] (§27).
    ///
    /// For an uncompressed batch this is the whole `MemoryRecords` buffer (the
    /// borrowed record slice is a subslice of it); for a compressed batch it is
    /// the buffer the current record was decompressed into. Returns `None` when
    /// no batch's record bytes are held.
    fn current_record_source_bytes(&self) -> Option<&bytes::Bytes> {
        let cursor = self.cursor.as_ref()?;
        match &cursor.record_source {
            RecordSource::None => None,
            RecordSource::Borrowed(_) => Some(cursor.memory_records.buffer_bytes()),
            RecordSource::Decoded(records) => Some(records),
            RecordSource::Stream(stream) => Some(stream.record()),
        }
    }

    /// Parses the current record (the one at `cursor.record_byte_offset`)
    /// into a borrowing [`DefaultRecordRef`] and returns it together with its
    /// enclosing batch metadata, both borrowing from `self`.
    ///
    /// A compressed batch's current record must have been read out of its
    /// stream first, by [`Self::read_current_record`].
    ///
    /// Returns:
    ///   - `Ok(None)` when no record is positioned at the cursor — either the
    ///     declared record count is exhausted (`records_remaining <= 0`) or the
    ///     batch's record bytes are exhausted (`record_byte_offset` past end,
    ///     a compressed stream ended, or the bytes end inside the next
    ///     record's size).
    ///   - `Ok(Some(..))` when a record is parsed.
    ///   - `Err(..)` when the record body is individually malformed (e.g. a bad
    ///     varint). This is a recoverable [`Error`] — the receive path no
    ///     longer walks/validates the batch's records on load (the O(N²) walk was
    ///     removed in the §27/O(1) batch-loading change), so a malformed record
    ///     body is genuine bad input that must surface to the caller, not be
    ///     swallowed. Mirrors Java `DefaultRecordBatch.RecordIterator` reading
    ///     past EOF / failing to decode a record.
    ///
    /// §27 zero-copy note: the returned `DefaultRecordRef` borrows the
    /// record's key/value/header bytes directly from the cursor's record
    /// source — no copy. The per-record parse is varint decoding only; the
    /// payload bytes are never touched.
    fn peek_current_record(&self) -> Result<Option<(DefaultRecordRef<'_>, &BatchMetadata)>, Error> {
        let Some(cursor) = self.cursor.as_ref() else {
            return Ok(None);
        };
        if cursor.records_remaining <= 0 {
            return Ok(None);
        }
        let Some(batch_meta) = cursor.current_batch.as_ref() else {
            return Ok(None);
        };
        let records_bytes = match &cursor.record_source {
            RecordSource::None => return Ok(None),
            RecordSource::Borrowed(range) => &cursor.memory_records.buffer()[range.clone()],
            // The current record is in a buffer of its own, and
            // `record_byte_offset` stays 0.
            RecordSource::Decoded(records) => &records[..],
            RecordSource::Stream(stream) => &stream.record()[..],
        };
        // A batch read ahead whole was read off its stream too.
        let from_stream = matches!(cursor.record_source, RecordSource::Stream(_) | RecordSource::Decoded(_));
        if cursor.record_byte_offset >= records_bytes.len()
            || record_size_is_premature_eof(&records_bytes[cursor.record_byte_offset..], from_stream)
        {
            return Ok(None);
        }
        // A parse failure here is bad input (the record body is malformed),
        // not a logic bug: the receive path no longer re-walks the batch's
        // records on load, so this is the first time the record body is
        // decoded. Surface it as a recoverable error rather than panicking
        // or silently dropping the rest of the batch — matching Java
        // `DefaultRecordBatch.RecordIterator`, which throws
        // `InvalidRecordException` (CRC-independent).
        //
        // The cause is appended by its message, not its `Display`, which
        // prefixes the class name (`InvalidRecordError: `) that Java's
        // `getMessage()` does not carry. Java propagates this exception
        // unwrapped; the wrapper that names the partition and offset is this
        // client's.
        let (record, _consumed) = read_record(batch_meta, &records_bytes[cursor.record_byte_offset..], from_stream)
            .map_err(|e| {
                Error::InvalidRecord(InvalidRecordError::new(format!(
                    "Record batch for partition {} at offset {} is invalid, cause: {}",
                    self.partition,
                    batch_meta.base_offset,
                    e.message()
                )))
            })?;
        Ok(Some((record, batch_meta)))
    }

    /// Whether `batch` is a control batch whose first record is an ABORT marker.
    ///
    /// Translated from `CompletedFetch.containsAbortMarker(RecordBatch)`
    /// (`CompletedFetch#containsAbortMarker`): non-control batches are `false`, an empty
    /// batch is `false`, and otherwise the first record's key is parsed as a
    /// [`ControlRecordType`].
    ///
    /// `source` is passed in rather than read from the cursor because the check runs
    /// *before* the batch is installed, which is also where Java runs it — the batch
    /// may be skipped, and a skipped batch is never installed.
    ///
    /// # Errors
    ///
    /// A malformed control record is bad input, not a logic bug, so it becomes a
    /// recoverable error — the same treatment [`Self::peek_current_record`] gives a
    /// malformed data record. Java throws `InvalidRecordException` from
    /// `ControlRecordType.parse`, and from the `RecordIterator` that
    /// `batch.iterator()` builds when the header's `records_count` is negative.
    /// For a compressed batch, Java's `iterator()` reads every record before the
    /// first is looked at, so any record's fault, or the stream's, fails it.
    #[doc(alias = "org.apache.kafka.clients.consumer.internals.CompletedFetch#containsAbortMarker")]
    fn contains_abort_marker(
        &self,
        batch: &BatchMetadata,
        records_count: i32,
        source: &PendingRecordSource,
    ) -> Result<bool, Error> {
        if !batch.is_control_batch {
            return Ok(false);
        }
        // `batch.iterator()` (`org.apache.kafka.common.record.internal.DefaultRecordBatch#iterator`) constructs a
        // `RecordIterator`, whose constructor rejects a negative count before any
        // record is read — the same check `load_next_batch` applies to
        // a batch it installs (D3).
        if records_count < 0 {
            return Err(Error::InvalidRecord(DefaultRecordBatch::invalid_record_count_error(
                records_count,
                batch.magic,
            )));
        }
        let Some(cursor) = self.cursor.as_ref() else {
            return Ok(false);
        };
        // Java's `batch.iterator()` reads the control batch on its own, apart from
        // the `streamingIterator` that `load_next_batch` installs afterwards
        // (`org.apache.kafka.common.record.internal.DefaultRecordBatch#iterator`,
        // `org.apache.kafka.clients.consumer.internals.CompletedFetch#nextFetchedRecord`); so does
        // this, decompressing a compressed control batch here and again at
        // install. The broker writes control batches uncompressed, so in practice
        // neither happens.
        let (records, compression_type) = match source {
            PendingRecordSource::Borrowed(range) => {
                let records_bytes = &cursor.memory_records.buffer()[range.clone()];
                // Java's `if (!batchIterator.hasNext()) return false` — an empty
                // control batch carries no marker.
                if records_bytes.is_empty() {
                    return Ok(false);
                }
                let (record, _consumed) = self.read_control_record(batch, records_bytes, false)?;
                return self.is_abort_marker(batch, &record);
            },
            PendingRecordSource::Compressed { records, compression_type } => (records, *compression_type),
        };

        // `org.apache.kafka.common.record.internal.DefaultRecordBatch#iterator` reads nothing of an empty batch.
        if records_count == 0 {
            return Ok(false);
        }
        // Java's `org.apache.kafka.common.record.internal.DefaultRecordBatch#iterator`
        // collects the records of a compressed batch into a list. They are read
        // one at a time here, and only what the marker needs — the first record's control
        // type — is kept, so a large control batch takes no more memory than a
        // data batch does (see [`RecordStream`]). Java's `iterator()` reads
        // through a buffer of its own (`BufferSupplier.NO_CACHING`), not one
        // from the fetch's pool.
        let no_caching = Arc::new(BufferSupplier::no_caching());
        let mut stream =
            RecordStream::open(records.clone(), compression_type, batch.magic, no_caching).map_err(|e| {
                invalid_batch_error(
                    &self.partition,
                    batch.base_offset,
                    DefaultRecordBatch::decompression_error(&e).message(),
                )
            })?;
        let mut first_is_abort_marker = None;
        for _ in 0..records_count {
            let records_bytes = stream
                .next_record()
                .map_err(|e| invalid_batch_error(&self.partition, batch.base_offset, e.message()))?;
            if record_size_is_premature_eof(records_bytes, true) {
                return Err(premature_eof_error(&self.partition));
            }
            let (record, consumed) = self.read_control_record(batch, records_bytes, true)?;
            // The first record's key is parsed now but its fault reported only
            // once every record has been read, as Java parses it after
            // `iterator()` has returned.
            if first_is_abort_marker.is_none() {
                first_is_abort_marker = Some(self.is_abort_marker(batch, &record));
            }
            stream.consume(consumed);
        }
        // Java's `ensureNoneRemaining`, after the last declared record.
        if stream
            .has_remaining()
            .map_err(|e| invalid_batch_error(&self.partition, batch.base_offset, e.message()))?
        {
            return Err(records_remaining_error(&self.partition));
        }
        first_is_abort_marker.unwrap_or(Ok(false))
    }

    /// Parses the control record at the front of `records_bytes`, read out of a
    /// compressed stream when `from_stream`, returning it and its length.
    ///
    /// By the cause's message, as in `peek_current_record`: Java's
    /// `batchIterator.next()` throws the `InvalidRecordException` unwrapped.
    fn read_control_record<'a>(
        &self,
        batch: &BatchMetadata,
        records_bytes: &'a [u8],
        from_stream: bool,
    ) -> Result<(DefaultRecordRef<'a>, usize), Error> {
        read_record(batch, records_bytes, from_stream).map_err(|e| {
            Error::InvalidRecord(InvalidRecordError::new(format!(
                "Control batch for partition {} at offset {} is invalid, cause: {}",
                self.partition,
                batch.base_offset,
                e.message()
            )))
        })
    }

    /// Whether a control batch's first record is an ABORT marker: Java's
    /// `ControlRecordType.ABORT == ControlRecordType.parse(firstRecord.key())`
    /// (`CompletedFetch#containsAbortMarker`).
    fn is_abort_marker(&self, batch: &BatchMetadata, record: &DefaultRecordRef<'_>) -> Result<bool, Error> {
        // A control record always has a key; a control batch whose first record has
        // none cannot be a marker, so it is `UNKNOWN` in Java terms — `parse` would
        // throw on a null key, and Java never reaches that because the broker always
        // writes one. Treated as "not an abort marker" rather than as an error, so a
        // future control type this client does not know about cannot stall a fetch.
        let Some(key) = record.key() else {
            return Ok(false);
        };
        let control_type = ControlRecordType::parse(key).map_err(|e| {
            Error::InvalidRecord(InvalidRecordError::new(format!(
                "Control batch for partition {} at offset {} has an invalid control record key, cause: {}",
                self.partition,
                batch.base_offset,
                e.message()
            )))
        })?;
        Ok(control_type == ControlRecordType::Abort)
    }

    /// Loads the next batch into the cursor. Skips aborted-transaction
    /// batches and applies READ_COMMITTED filtering. Returns
    /// [`Load::Installed`] if a batch is now loaded, [`Load::End`] if no more
    /// batches remain, and [`Load::AwaitDecode`] when it skipped a batch and
    /// the one after it is still decoding ahead, for the caller to wait for.
    fn load_next_batch(&mut self, config: &FetchConfig) -> Result<Load, Error> {
        loop {
            // The decoding started ahead for this batch, if any. Taken out of
            // `self` now, so that every exit below that does not install the
            // batch (an error, a skip) drops it and so gives it up unseen.
            // Those of batches the cursor moved past are given up first, so
            // the batch's own is the first held, if it has one.
            self.drop_decodes_behind_cursor();
            let next_batch_start = self.cursor.as_ref().and_then(|cursor| cursor.next_batch_start);
            let decoded_ahead = if self
                .decode_ahead
                .front()
                .is_some_and(|ahead| Some(ahead.batch_start) == next_batch_start)
            {
                self.pop_front_decode()
            } else {
                None
            };
            // What the chunk's job made of the batch, taken now: its checksum
            // stands in for the cursor's below, and its records are installed
            // once every check has passed. Dropped unseen on every other exit.
            let mut taken = decoded_ahead.as_ref().map(DecodeAhead::take);
            // Phase 1: pull batch metadata + record-source descriptor out of
            // the cursor in a tight scope that drops the &mut self.cursor
            // borrow before touching the other self fields.
            //
            // §27 + O(1) batch loading: the next batch's absolute byte offset
            // is tracked incrementally in `cursor.next_batch_start` and parsed
            // in place via a borrowing `DefaultRecordBatchRef` — we do NOT
            // re-walk `memory_records.batches()` from the start (which was
            // O(N²) over a fetch and copied every batch into an owned `Vec`).
            // For uncompressed batches we record the byte *range* of the
            // batch's records section and borrow it lazily per record (no
            // copy). For compressed batches we take the records section as a
            // shared slice of the fetch buffer and, once the checks below have
            // passed, open a stream that decompresses it one record at a time.
            let (batch_meta, source, records_count) = {
                let cursor = match &mut self.cursor {
                    Some(c) => c,
                    None => return Ok(Load::End),
                };
                let Some(batch_start) = cursor.next_batch_start else {
                    return Ok(Load::End);
                };

                let buffer = cursor.memory_records.buffer();
                // Java walks a fetch's batches with
                // `org.apache.kafka.common.record.internal.ByteBufferLogInputStream#nextBatch`:
                // every header goes through `nextBatchSize()` — sign, minimum size, magic — before the batch is
                // handed out as a slice limited to exactly its declared size. The header
                // is never trusted for where the next batch starts until it has passed.
                // The stream borrows the cursor's buffer, so it is rebuilt over the unread
                // tail per batch rather than stored in the cursor; it is a slice, a
                // position and a limit on the stack, and allocates nothing.
                let unread = buffer.get(batch_start..).unwrap_or_default();
                // A corrupt size or magic propagates as the stream's `CORRUPT_MESSAGE`
                // error, unwrapped, as Java's `batches.hasNext()` throws it (in
                // `org.apache.kafka.clients.consumer.internals.CompletedFetch#nextFetchedRecord`)
                // — it is not "no batch".
                let batch_size = match ByteBufferLogInputStream::new(unread, i32::MAX).next_batch_size()? {
                    Some(batch_size) if batch_size <= unread.len() => batch_size,
                    // `batchSize == null || remaining < batchSize` → no batch
                    // (`org.apache.kafka.common.record.internal.ByteBufferLogInputStream#nextBatch`):
                    // a partial trailing batch, as a broker cutting the response at
                    // `max.partition.fetch.bytes` leaves, ends iteration without an error.
                    _ => {
                        cursor.next_batch_start = None;
                        return Ok(Load::End);
                    },
                };
                let batch_bytes = &unread[..batch_size];

                // D7: message formats v0 and v1 are refused by their
                // magic before anything reads the header as a v2 one. In bounds:
                // `next_batch_size` returns a size only once the magic byte is present.
                let magic = batch_bytes[RecordBatch::MAGIC_OFFSET] as i8;
                if magic < RecordBatch::MAGIC_VALUE_V2 {
                    return Err(invalid_batch_error(
                        &self.partition,
                        raw_base_offset(batch_bytes),
                        ByteBufferLogInputStream::unsupported_magic_error(magic).message(),
                    ));
                }

                // D2: the size half of Java's `ensureValid()`
                // (`org.apache.kafka.common.record.internal.DefaultRecordBatch#ensureValid`),
                // reported the way `CompletedFetch#maybeEnsureValid(FetchConfig,RecordBatch)`
                // reports it but run
                // unconditionally, where Java runs it only under `check.crcs`. Without
                // `check.crcs` Java reads the header of a batch shorter than 61 bytes
                // anyway and its absolute reads throw `IndexOutOfBoundsException`; in
                // Rust those reads would be slice panics, which inside the C and Python
                // bindings abort the process. The view is only built over a batch that passes, so no
                // header accessor below can read past it.
                let batch = DefaultRecordBatchRef::new(batch_bytes)
                    .map_err(|e| invalid_batch_error(&self.partition, raw_base_offset(batch_bytes), e.message()))?;

                // The checksum half of Java's `maybeEnsureValid(batch)`, still gated
                // on `check.crcs` as in Java.
                if config.check_crcs && batch.magic() >= RecordVersion::V2.value() {
                    let verdict = match &mut taken {
                        Some(Taken::Decoded(BatchDecoded { checksum: Some(checksum), .. })) => {
                            std::mem::replace(checksum, Ok(()))
                        },
                        _ => batch.ensure_valid(),
                    };
                    if let Err(e) = verdict {
                        return Err(invalid_batch_error(&self.partition, batch.base_offset(), e.message()));
                    }
                }

                let meta = BatchMetadata {
                    base_offset: batch.base_offset(),
                    base_timestamp: batch.base_timestamp(),
                    base_sequence: batch.base_sequence(),
                    last_offset_timestamp: batch.max_timestamp(),
                    last_offset: batch.last_offset(),
                    next_offset: batch.last_offset() + 1,
                    timestamp_type: batch.timestamp_type(),
                    partition_leader_epoch: batch.partition_leader_epoch(),
                    is_control_batch: batch.is_control_batch(),
                    is_transactional: batch.is_transactional(),
                    has_producer_id: batch.producer_id() >= 0,
                    producer_id: batch.producer_id(),
                    magic: batch.magic(),
                };

                // Describe where this batch's records live; they are materialized
                // below, after the READ_COMMITTED skip and the count check.
                // `try_compression_type`, not `compression_type`: this batch came
                // off the wire, and an unknown codec id must fail as Java's
                // `CompressionType.forId` does rather than be read as
                // uncompressed (which would parse compressed bytes as records).
                //
                // `batch_size` includes AbstractRecords::LOG_OVERHEAD, so the
                // records section is
                // [batch_start + RECORD_BATCH_OVERHEAD, batch_start + size).
                let records_start = batch_start + RecordBatch::RECORD_BATCH_OVERHEAD;
                let records_end = batch_start + batch_size;
                let source = match batch.try_compression_type()? {
                    // Borrow the records section directly from the canonical
                    // buffer.
                    CompressionType::None => PendingRecordSource::Borrowed(records_start..records_end),
                    // Decompressed one record at a time once the batch is
                    // installed. The slice shares the fetch buffer (a refcount
                    // bump), so the stream can own its input.
                    compression_type => PendingRecordSource::Compressed {
                        records: cursor.memory_records.buffer_bytes().slice(records_start..records_end),
                        compression_type,
                    },
                };

                let records_count = batch.records_count();
                // Advance the cursor's next-batch pointer by this batch's validated
                // size (O(1)) so both the skip path and the load path move forward.
                cursor.next_batch_start = Some(batch_start + batch_size);
                (meta, source, records_count)
            };

            // Phase 2: now that the cursor borrow is dropped, we can
            // touch the other self fields freely.
            self.last_epoch = maybe_leader_epoch(batch_meta.partition_leader_epoch);

            if config.isolation_level == IsolationLevel::ReadCommitted && batch_meta.has_producer_id {
                self.consume_aborted_transactions_up_to(batch_meta.last_offset);
                // `org.apache.kafka.clients.consumer.internals.CompletedFetch#nextFetchedRecord`,
                // in Java's order: an ABORT marker
                // *clears* the producer id, and only then is a batch considered
                // aborted. The order is load-bearing — a producer that aborts and
                // then commits reuses the same producer id, so without the clear
                // every later transaction from it would be skipped too.
                if self.contains_abort_marker(&batch_meta, records_count, &source)? {
                    self.aborted_producer_ids.remove(&batch_meta.producer_id);
                } else if batch_meta.is_transactional && self.aborted_producer_ids.contains(&batch_meta.producer_id) {
                    // Java's `isBatchAborted`, which gates on `isTransactional()` —
                    // a non-transactional batch with a producer id is never aborted.
                    debug!(
                        "Skipping aborted record batch from partition {} with producerId {} and offsets {} to {}",
                        self.partition, batch_meta.producer_id, batch_meta.base_offset, batch_meta.last_offset
                    );
                    self.next_fetch_offset = batch_meta.next_offset;
                    // Java's `currentBatch` is every batch `batches.next()` returns in
                    // `CompletedFetch#nextFetchedRecord`, skipped ones included, so when
                    // the fetch ends on this batch `nextFetchedRecord` ends at its
                    // `nextOffset()`, not the last installed batch's. Nothing else reads
                    // it before the next batch is installed: the previous batch is
                    // exhausted and its records released.
                    if let Some(cursor) = self.cursor.as_mut() {
                        cursor.current_batch = Some(batch_meta);
                    }
                    // `source` is dropped here still pending — an aborted batch's
                    // records are never decoded, nor inflated — and so is its
                    // decoding ahead, freeing its slot for another batch. Nothing
                    // is started here: the cursor goes on to install the next
                    // batch, which starts the decodings after it.
                    drop(decoded_ahead);
                    if self.pending_decode_of_next_batch().is_some() {
                        return Ok(Load::AwaitDecode);
                    }
                    continue;
                }
            }

            // D3: Java's `RecordIterator` constructor rejects a
            // negative record count
            // (`org.apache.kafka.common.record.internal.DefaultRecordBatch.RecordIterator`) when
            // `currentBatch.streamingIterator(...)` builds it
            // (`org.apache.kafka.clients.consumer.internals.CompletedFetch#nextFetchedRecord`),
            // unwrapped and after the READ_COMMITTED skip — so an aborted batch is
            // dropped without its count being looked at. Installing it instead would
            // treat the batch as empty. It also comes before the records are
            // materialized, so a compressed batch with a bad count is refused for
            // the price of reading its header: Java's `compressedIterator` has
            // built the decompression stream by then but read nothing through it.
            if records_count < 0 {
                return Err(Error::InvalidRecord(DefaultRecordBatch::invalid_record_count_error(
                    records_count,
                    batch_meta.magic,
                )));
            }

            // Materialize the records: borrow them in place, or take the
            // stream a compressed batch's records are read through, as the
            // cursor reaches them (§27): opened and read ahead on the CPU pool
            // when its decoding was started ahead of the cursor, opened here
            // otherwise.
            let source = match source {
                PendingRecordSource::Borrowed(range) => RecordSource::Borrowed(range),
                PendingRecordSource::Compressed { records, compression_type } => {
                    let read = match taken.take() {
                        Some(Taken::Decoded(decoded)) => {
                            #[cfg(test)]
                            {
                                self.decoded_ahead_batches += 1;
                            }
                            Some(decoded.read)
                        },
                        #[cfg(test)]
                        Some(Taken::Claimed) => {
                            self.decodes_claimed += 1;
                            None
                        },
                        #[cfg(test)]
                        Some(Taken::LeftToCursor) => {
                            self.decodes_left_to_cursor += 1;
                            None
                        },
                        _ => None,
                    };
                    let opened = match read {
                        Some(BatchRead::Records(records)) => Ok(RecordSource::Decoded(records)),
                        Some(BatchRead::Stream(stream)) => Ok(RecordSource::Stream(stream)),
                        Some(BatchRead::OpenFailed(e)) => Err(e),
                        Some(BatchRead::Panicked(payload)) => resume_unwind(payload),
                        None => {
                            let buffer_supplier = Arc::clone(&self.decompression_buffer_supplier);
                            RecordStream::open(records, compression_type, batch_meta.magic, buffer_supplier)
                                .map(|stream| RecordSource::Stream(Box::new(stream)))
                        },
                    };
                    opened.map_err(|e| {
                        invalid_batch_error(
                            &self.partition,
                            batch_meta.base_offset,
                            DefaultRecordBatch::decompression_error(&e).message(),
                        )
                    })?
                },
            };
            drop(taken);
            drop(decoded_ahead);
            let Some(cursor) = self.cursor.as_mut() else {
                return Ok(Load::End);
            };

            // Install the batch as the current one. We use the batch
            // header's declared record count (not the offset span, which can
            // exceed the record count after log compaction).
            cursor.record_source = source;
            cursor.record_byte_offset = 0;
            cursor.records_remaining = records_count;
            cursor.current_batch = Some(batch_meta);
            // Start decoding the batches after those decoded ahead already
            // while this one is read, in the slot this one's decoding has just
            // given back.
            self.maybe_start_decode_ahead();
            return Ok(Load::Installed);
        }
    }

    /// Drains aborted-transaction entries up to and including `offset`,
    /// recording their producer IDs in `aborted_producer_ids`.
    #[doc(alias = "org.apache.kafka.clients.consumer.internals.CompletedFetch#consumeAbortedTransactionsUpTo")]
    fn consume_aborted_transactions_up_to(&mut self, offset: i64) {
        while let Some(top) = self.aborted_transactions.peek() {
            if top.0.first_offset <= offset {
                let txn = self.aborted_transactions.pop().expect("just peeked");
                self.aborted_producer_ids.insert(txn.0.producer_id);
            } else {
                break;
            }
        }
    }
}

/// Where [`CompletedFetch::advance_to_next_fetched_record`] left the cursor.
/// Rust-only (DoD #7): Java's `nextFetchedRecord` returns the record or
/// `null`, and has no batch decoded ahead to wait for.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Advance {
    /// On the next record to return.
    Record,
    /// Past the last batch.
    End,
    /// At a batch still decoding ahead, which the caller awaits before it
    /// advances again ([`ChunkDecode::wait`]).
    AwaitDecode,
}

/// What [`CompletedFetch::load_next_batch`] did. Rust-only (DoD #7), as
/// [`Advance`] is.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Load {
    /// A batch is installed.
    Installed,
    /// No batch is left.
    End,
    /// A batch was skipped and the next one is still decoding ahead.
    AwaitDecode,
}

/// Categorizes which side of the deserialization (key vs value) failed.
/// Mirrors Java's
/// `RecordDeserializationException.DeserializationExceptionOrigin`.
#[derive(Clone, Copy, Debug)]
enum DeserializationOrigin {
    Key,
    Value,
}

impl DeserializationOrigin {
    fn as_str(self) -> &'static str {
        match self {
            Self::Key => "KEY",
            Self::Value => "VALUE",
        }
    }
}

impl From<DeserializationOrigin> for DeserializationErrorOrigin {
    fn from(origin: DeserializationOrigin) -> Self {
        match origin {
            DeserializationOrigin::Key => Self::Key,
            DeserializationOrigin::Value => Self::Value,
        }
    }
}

/// Build Java's `RecordDeserializationException` for a failed key/value decode.
///
/// Mirrors `CompletedFetch#newRecordDeserializationException`,
/// which passes the full record context — origin, partition, offset, timestamp,
/// timestamp type, raw key and value buffers, and headers — alongside the
/// message, with the deserializer's exception as the **cause**. Those eight
/// fields are the ones consumer error handlers read to decide whether to skip
/// the record, so a plain `SerializationException` carrying only the message
/// would drop the information the type exists to convey.
///
/// The message itself carries no "Cause: ..." suffix; the cause is a separate
/// field reachable through [`Error::source`].
#[expect(clippy::too_many_arguments)]
fn wrap_deserialization_error(
    origin: DeserializationOrigin,
    partition: &TopicPartition,
    offset: i64,
    timestamp: i64,
    timestamp_type: TimestampType,
    key_buffer: Option<Vec<u8>>,
    value_buffer: Option<Vec<u8>>,
    headers: Option<RecordHeaders>,
    source: Error,
) -> Error {
    let message = format!(
        "Error deserializing {} for partition {} at offset {}. \
         If needed, please seek past the record to continue consumption.",
        origin.as_str(),
        partition,
        offset,
    );
    Error::RecordDeserialization(Box::new(
        RecordDeserializationError::new(
            origin.into(),
            partition.clone(),
            offset,
            timestamp,
            timestamp_type,
            key_buffer,
            value_buffer,
            headers,
            message,
        )
        .with_source(source),
    ))
}

/// Java's `maybeEnsureValid(batch)` wrapper (`CompletedFetch#maybeEnsureValid(FetchConfig,RecordBatch)`):
/// `new KafkaException("Record batch for partition " + partition + " at offset " +
/// batch.baseOffset() + " is invalid, cause: " + e.getMessage())`, a bare
/// `KafkaException` carrying the cause's message and no cause.
///
/// Every per-batch check in [`CompletedFetch::load_next_batch`] reports through
/// it: the magic (D7), the minimum size (D2) and the checksum. So does a
/// compressed batch's stream, when it fails to decompress or fails while the
/// cursor checks that nothing follows the batch's records ([`RecordStream`]).
fn invalid_batch_error(partition: &TopicPartition, base_offset: i64, cause: &str) -> Error {
    Error::kafka_message(format!(
        "Record batch for partition {partition} at offset {base_offset} is invalid, cause: {cause}"
    ))
}

/// The batch declares more records than it holds: Java's
/// `InvalidRecordException("Incorrect declared batch size, premature EOF
/// reached")` (`DefaultRecordBatch#uncompressedIterator`, `DefaultRecordBatch.StreamRecordIterator#readNext`),
/// naming the partition.
fn premature_eof_error(partition: &TopicPartition) -> Error {
    Error::InvalidRecord(InvalidRecordError::new(format!(
        "Incorrect declared batch size for partition {partition}, premature EOF reached \
         (declared record count exceeds the records present in the batch)"
    )))
}

/// Whether the size of the record at the front of `records` does not end
/// where Java's reader needs it to, which Java reports as a premature EOF.
/// `records` may end inside it, so the buffer reader runs out of bytes
/// (`BufferUnderflowException`, `DefaultRecordBatch#uncompressedIterator`). Or, for a
/// record read off a compressed stream (`from_stream`), its fifth byte may not
/// be its last: the stream reader takes the end of the stream for a
/// continuation byte, so it cannot tell a size the stream ends inside from
/// one too long, and fails on a fifth continuation byte either way
/// (`IllegalArgumentException`, `DefaultRecordBatch.StreamRecordIterator#readNext`). An uncompressed record's size too
/// long is left to the parser, as Java's buffer reader lets that
/// `IllegalArgumentException` through. A stream that fails rather than ends
/// inside the size is reported by [`RecordStream::next_record`] first.
fn record_size_is_premature_eof(records: &[u8], from_stream: bool) -> bool {
    let size = &records[..records.len().min(MAX_RECORD_SIZE_LENGTH)];
    (from_stream || size.len() < MAX_RECORD_SIZE_LENGTH) && size.iter().all(|b| b & 0x80 != 0)
}

/// Parses the record at the front of `records`, the rest of `batch`'s record
/// bytes, returning it and its length.
///
/// A record whose body is cut off fails with the text of the Java reader that
/// reads it: the buffer reader's for an uncompressed batch
/// (`DefaultRecord#readFrom(ByteBuffer,int,long,long,int,Long)`), the stream reader's when `from_stream`
/// (`DefaultRecord#readFrom(InputStream,long,long,int,Long,int)`). A stream's records end early only where the
/// stream does, as [`RecordStream::next_record`] reads each record whole first.
/// Java's stream reader also refuses a size above
/// [`AbstractRecords::SOFT_MAX_ARRAY_LENGTH`] before reading the body
/// (`DefaultRecord#readFrom(InputStream,long,long,int,Long,int)`). [`RecordStream::next_record`] leaves such a
/// record's body unread, and it fails here with Java's text.
fn read_record<'a>(
    batch: &BatchMetadata,
    records: &'a [u8],
    from_stream: bool,
) -> Result<(DefaultRecordRef<'a>, usize), InvalidRecordError> {
    let log_append_time = (batch.timestamp_type == TimestampType::LogAppendTime).then_some(batch.last_offset_timestamp);
    DefaultRecord::read_ref_from_buffer(
        records,
        batch.base_offset,
        batch.base_timestamp,
        batch.base_sequence,
        log_append_time,
    )
    .map_err(|e| {
        // Checked only once parsing has failed, so a record read whole costs
        // nothing more.
        match ByteUtils::read_varint(records) {
            Ok((size, size_length)) if from_stream => {
                match DefaultRecord::check_record_body_size(size, AbstractRecords::SOFT_MAX_ARRAY_LENGTH) {
                    Err(too_big) => too_big,
                    Ok(()) if usize::try_from(size).is_ok_and(|size| records.len() - size_length < size) => {
                        InvalidRecordError::new(format!(
                            "Invalid record size: expected {size} bytes in record payload, but the record payload reached EOF."
                        ))
                    },
                    Ok(()) => e,
                }
            },
            _ => e,
        }
    })
}

/// The batch holds more records than it declares: Java's
/// `InvalidRecordException("Incorrect declared batch size, records still
/// remaining in file")` (`DefaultRecordBatch.RecordIterator#next`), naming the
/// partition.
fn records_remaining_error(partition: &TopicPartition) -> Error {
    Error::InvalidRecord(InvalidRecordError::new(format!(
        "Incorrect declared batch size for partition {partition}, records still remaining in batch \
         (declared record count is fewer than the records present)"
    )))
}

/// The `BaseOffset` field — a batch's first eight bytes — read before its
/// [`DefaultRecordBatchRef`] exists, so a batch refused by the magic or the size
/// check is still reported at its offset, as Java's `batch.baseOffset()` reports
/// it. The slice always has them: it passed `next_batch_size`, so it is at least
/// `LOG_OVERHEAD + 14` bytes long, and the `-1` fallback would only mark that
/// invariant broken in the message rather than panic.
fn raw_base_offset(batch_bytes: &[u8]) -> i64 {
    batch_bytes
        .first_chunk::<{ RecordBatch::BASE_OFFSET_LENGTH }>()
        .map_or(-1, |base_offset| i64::from_be_bytes(*base_offset))
}

#[doc(alias = "org.apache.kafka.clients.consumer.internals.CompletedFetch#maybeLeaderEpoch")]
fn maybe_leader_epoch(epoch: i32) -> Option<i32> {
    if epoch == NO_PARTITION_LEADER_EPOCH {
        None
    } else {
        Some(epoch)
    }
}

impl std::fmt::Debug for CompletedFetch {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("CompletedFetch")
            .field("partition", &self.partition)
            .field("next_fetch_offset", &self.next_fetch_offset)
            .field("is_consumed", &self.is_consumed)
            .field("exhausted", &self.exhausted)
            .field("initialized", &self.initialized)
            .field("records_read", &self.records_read)
            .field("bytes_read", &self.bytes_read)
            .finish_non_exhaustive()
    }
}

fn build_aborted_transactions(partition_data: &PartitionData) -> BinaryHeap<AbortedTxnByFirstOffset> {
    let mut heap: BinaryHeap<AbortedTxnByFirstOffset> = BinaryHeap::new();
    if let Some(txns) = partition_data.aborted_transactions.as_ref() {
        for txn in txns {
            heap.push(AbortedTxnByFirstOffset(txn.clone()));
        }
    }
    heap
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::common::compress::Compression;
    use crate::common::record::internal::AbstractRecords;
    use crate::common::record::internal::CompressionType;
    use crate::common::record::internal::{MemoryRecords, MemoryRecordsBuilderOptionsBuilder, SimpleRecord};
    use crate::common::serialization::Deserializer;
    use crate::consumer::internals::AutoOffsetResetStrategy;
    use crate::consumer::internals::FetchBuffer;
    use crate::consumer::internals::FetchMetricsManager;
    use crate::fetch_response_data::PartitionData;
    use std::sync::{Arc, Condvar, Mutex};

    impl CompletedFetch {
        /// Java's `fetchRecords`, returning the list: drives
        /// [`CompletedFetch::fetch_records`] to completion on this thread,
        /// parking it while the call waits for a batch decoded ahead on the
        /// CPU pool; the deserializers of these tests are always ready.
        fn fetch_records_now<K: Send + 'static, V: Send + 'static>(
            &mut self,
            config: &FetchConfig,
            key_deserializer: &dyn DynDeserializer<K>,
            value_deserializer: &dyn DynDeserializer<V>,
            max_records: i32,
        ) -> Result<Vec<ConsumerRecord<K, V>>, Error> {
            let mut out = Vec::new();
            block_on(self.fetch_records(config, key_deserializer, value_deserializer, max_records, &mut out))
                .map(|()| out)
        }
    }

    /// Drives `future` to completion on this thread, parking it while the
    /// future is pending. No runtime is built, so a test measuring the
    /// allocations of the call counts only the waker's.
    fn block_on<F: std::future::Future>(future: F) -> F::Output {
        struct Unparker(std::thread::Thread);
        impl std::task::Wake for Unparker {
            fn wake(self: Arc<Self>) {
                self.0.unpark();
            }
        }
        let waker = std::task::Waker::from(Arc::new(Unparker(std::thread::current())));
        let mut cx = std::task::Context::from_waker(&waker);
        let mut future = std::pin::pin!(future);
        loop {
            if let std::task::Poll::Ready(output) = future.as_mut().poll(&mut cx) {
                return output;
            }
            std::thread::park();
        }
    }

    fn tp(topic: &str, partition: i32) -> TopicPartition {
        TopicPartition::new(topic.to_string(), partition)
    }

    /// Builds a throwaway per-response aggregator tracking only `tp("test", 0)`,
    /// for tests that exercise `drain()` but don't assert metric values.
    fn test_aggregator() -> Arc<FetchMetricsAggregator> {
        let mut partitions = std::collections::HashSet::new();
        partitions.insert(tp("test", 0));
        Arc::new(FetchMetricsAggregator::new(FetchMetricsManager::for_test(), partitions))
    }

    /// String deserializer that decodes UTF-8 bytes.
    struct StringDeserializer;
    impl Deserializer<String> for StringDeserializer {
        async fn deserialize(&self, _topic: &str, data: &[u8]) -> Result<String, Error> {
            String::from_utf8(data.to_vec()).map_err(|e| Error::serialization(e.to_string()))
        }
    }

    /// Deserializer that always fails — used to drive the deserialization
    /// error path.
    struct FailingDeserializer;
    impl Deserializer<String> for FailingDeserializer {
        async fn deserialize(&self, _topic: &str, _data: &[u8]) -> Result<String, Error> {
            Err(Error::serialization("simulated failure"))
        }
    }

    /// Marks which side (KEY or VALUE) of the deserialization is
    /// expected to fail for [`MaybeFailingDeserializer`].
    #[derive(Clone, Copy)]
    enum DeserializationOriginFlag {
        Key,
        Value,
    }

    /// Deserializer that succeeds on most records but fails on a single
    /// configured offset, identified by parsing the
    /// [`new_records_with_keyed_offsets`] fixture's `"key-N"` / `"value-N"`
    /// encoding. Used to exercise the cached-exception re-raise path
    /// (`CompletedFetchTest.testCorruptedMessage`).
    struct MaybeFailingDeserializer {
        side: DeserializationOriginFlag,
        fail_on_offset: i64,
    }
    impl MaybeFailingDeserializer {
        fn new(side: DeserializationOriginFlag, fail_on_offset: i64) -> Self {
            Self { side, fail_on_offset }
        }
        /// Returns the offset embedded in a `"key-N"` / `"value-N"`
        /// fixture string. Returns `None` if the prefix doesn't match.
        fn parse_offset(bytes: &[u8], expected_prefix: &str) -> Option<i64> {
            let s = std::str::from_utf8(bytes).ok()?;
            s.strip_prefix(expected_prefix).and_then(|n| n.parse::<i64>().ok())
        }
    }
    impl Deserializer<String> for MaybeFailingDeserializer {
        async fn deserialize(&self, _topic: &str, data: &[u8]) -> Result<String, Error> {
            let (prefix, origin_label) = match self.side {
                DeserializationOriginFlag::Key => ("key-", "key"),
                DeserializationOriginFlag::Value => ("value-", "value"),
            };
            if let Some(n) = Self::parse_offset(data, prefix)
                && n == self.fail_on_offset
            {
                return Err(Error::serialization(format!("simulated {origin_label} failure at offset {n}")));
            }
            String::from_utf8(data.to_vec()).map_err(|e| Error::serialization(e.to_string()))
        }
    }

    fn make_fetch_config(isolation_level: IsolationLevel, check_crcs: bool) -> FetchConfig {
        FetchConfig::new(1, 50 * 1024 * 1024, 500, 1024 * 1024, 500, check_crcs, "", isolation_level)
    }

    fn make_subscriptions() -> Arc<Mutex<SubscriptionState>> {
        Arc::new(Mutex::new(SubscriptionState::new(AutoOffsetResetStrategy::LATEST)))
    }

    fn new_records(base_offset: i64, count: i32, first_message_id: i64) -> Vec<u8> {
        let simple_records: Vec<SimpleRecord> = (0..count)
            .map(|i| {
                let value = format!("value-{}", first_message_id + i as i64);
                SimpleRecord::with_timestamp_key_value(0, Some("key".as_bytes().to_vec()), Some(value.into_bytes()))
            })
            .collect();
        let records = MemoryRecords::with_records_with_magic_initial_offset_timestamp_type(
            2,
            base_offset,
            Compression::none().build(),
            TimestampType::CreateTime,
            &simple_records,
        );
        records.buffer().to_vec()
    }

    /// Fixture that uses `"key-{offset}"`/`"value-{offset}"` so each
    /// record's bytes embed its (synthetic) offset. Used by the
    /// corrupted-message tests, which need a way to fail a SPECIFIC
    /// record (rather than the Nth call across many records) without
    /// pulling in additional dependencies.
    fn new_records_with_keyed_offsets(base_offset: i64, count: i32, first_message_id: i64) -> Vec<u8> {
        let simple_records: Vec<SimpleRecord> = (0..count)
            .map(|i| {
                let n = first_message_id + i as i64;
                let key = format!("key-{n}");
                let value = format!("value-{n}");
                SimpleRecord::with_timestamp_key_value(0, Some(key.into_bytes()), Some(value.into_bytes()))
            })
            .collect();
        let records = MemoryRecords::with_records_with_magic_initial_offset_timestamp_type(
            2,
            base_offset,
            Compression::none().build(),
            TimestampType::CreateTime,
            &simple_records,
        );
        records.buffer().to_vec()
    }

    /// Like [`new_records`] but with the batch records compressed, to
    /// exercise the `RecordSource::Stream` (record-at-a-time) path.
    #[cfg(feature = "gzip")]
    fn new_compressed_records(base_offset: i64, count: i32, first_message_id: i64) -> Vec<u8> {
        let simple_records: Vec<SimpleRecord> = (0..count)
            .map(|i| {
                let value = format!("value-{}", first_message_id + i as i64);
                SimpleRecord::with_timestamp_key_value(0, Some("key".as_bytes().to_vec()), Some(value.into_bytes()))
            })
            .collect();
        let records = MemoryRecords::with_records_with_magic_initial_offset_timestamp_type(
            2,
            base_offset,
            Compression::gzip().build(),
            TimestampType::CreateTime,
            &simple_records,
        );
        records.buffer().to_vec()
    }

    /// Builds a buffer containing `batch_count` separate, consecutive record
    /// batches (one batch per `MemoryRecords`, concatenated). Each batch holds
    /// `records_per_batch` records; offsets are contiguous across batches
    /// starting at `base_offset`. Used to exercise the multi-batch path that
    /// the previous O(N²) batch walk affected.
    fn new_multi_batch_records(
        base_offset: i64,
        batch_count: i32,
        records_per_batch: i32,
        compression: Compression,
    ) -> Vec<u8> {
        let mut buf = Vec::new();
        let mut offset = base_offset;
        for _ in 0..batch_count {
            let simple_records: Vec<SimpleRecord> = (0..records_per_batch)
                .map(|i| {
                    let n = offset + i as i64;
                    SimpleRecord::with_timestamp_key_value(
                        0,
                        Some(format!("key-{n}").into_bytes()),
                        Some(format!("value-{n}").into_bytes()),
                    )
                })
                .collect();
            let records = MemoryRecords::with_records_with_magic_initial_offset_timestamp_type(
                2,
                offset,
                compression.clone(),
                TimestampType::CreateTime,
                &simple_records,
            );
            buf.extend_from_slice(records.buffer());
            offset += records_per_batch as i64;
        }
        buf
    }

    /// `fetch` with a decode budget of its own, one slot per pool thread, as
    /// the fetch buffer gives every fetch it receives, but decoding ahead
    /// batches of any size, its run of batches as one chunk, so one job reads
    /// them in turn, and that chunk's decoding started when that budget allows
    /// it.
    fn reading_ahead(mut fetch: CompletedFetch) -> CompletedFetch {
        fetch.set_decode_budget(DecodeBudget::with_slots_and_min_chunk_bytes(cpu_pool::thread_count(), 0));
        fetch.maybe_start_decode_ahead();
        fetch
    }

    fn new_completed_fetch(fetch_offset: i64, records_bytes: Vec<u8>) -> CompletedFetch {
        new_completed_fetch_with_pool(fetch_offset, records_bytes, Arc::new(BufferSupplier::create()))
    }

    /// A pool that keeps nothing, Java's `BufferSupplier.NO_CACHING`: a
    /// compressed batch's read buffer is freed with its stream.
    fn no_caching() -> Arc<BufferSupplier> {
        Arc::new(BufferSupplier::no_caching())
    }

    /// A fetch whose compressed batches take their read buffers from `pool`.
    fn new_completed_fetch_with_pool(
        fetch_offset: i64,
        records_bytes: Vec<u8>,
        pool: Arc<BufferSupplier>,
    ) -> CompletedFetch {
        reading_ahead(new_completed_fetch_reading_inline(fetch_offset, records_bytes, pool))
    }

    /// A fetch with no decode budget, as one is when its consumer's budget has
    /// no free slot for it: the cursor reads its compressed batches itself, a
    /// record at a time ([`RecordStream::read_record`]).
    fn new_completed_fetch_reading_inline(
        fetch_offset: i64,
        records_bytes: Vec<u8>,
        pool: Arc<BufferSupplier>,
    ) -> CompletedFetch {
        let mut partition_data = PartitionData::new();
        partition_data.set_records(Some(bytes::Bytes::from(records_bytes)));
        CompletedFetch::with_full(
            make_subscriptions(),
            pool,
            tp("test", 0),
            partition_data,
            test_aggregator(),
            fetch_offset,
        )
    }

    /// Zero-allocation deserializer: decodes to the byte length (`usize`),
    /// touching the borrowed slice but allocating nothing. Used by the M8
    /// metrics-cost guard so the only per-record allocations in
    /// `fetch_records` come from `ConsumerRecord` construction +
    /// `out.push(...)` — NOT from the user's `T` decode — making any metrics
    /// regression on the per-record path unmistakable.
    struct LenDeserializer;
    impl Deserializer<usize> for LenDeserializer {
        async fn deserialize(&self, _topic: &str, data: &[u8]) -> Result<usize, Error> {
            Ok(data.len())
        }
    }

    /// Milestone-9 Phase M8 — explicit guard that the metrics wiring added
    /// ZERO per-record cost on the receive hot path (CLAUDE.md §13 / §27).
    ///
    /// The per-record loop in `fetch_records` performs only the pure i32
    /// accumulation `records_read += 1; bytes_read += size;` — there is NO
    /// `Sensor.record(...)` per record. The windowed `Sensor` recording
    /// (`FetchMetricsAggregator::record` → `FetchMetricsManager` sensors)
    /// fires exactly once per partition in `drain()`.
    ///
    /// This is an ALLOCATION-COUNT guard. It catches an *allocating*
    /// per-record metric regression, which is the realistic one:
    ///   1. With a metrics aggregator attached and a zero-alloc deserializer,
    ///      `fetch_records` allocates a small, FIXED count per record
    ///      (`ConsumerRecord` + `Vec` growth only). If an *allocating* metric
    ///      operation leaked into the per-record loop — e.g. moving
    ///      `FetchMetricsAggregator::record` (which allocates a `String` +
    ///      `Vec`) into it, or a windowed-stat sample ROTATION (a new `Sample`
    ///      pushed when a window rolls over) — the per-record allocation count
    ///      would rise above the tight budget and this test trips.
    ///   2. `drain()` — where the per-partition sensor record actually fires —
    ///      is called exactly once, OUTSIDE the per-record window.
    ///
    /// What this test does NOT prove: it would NOT catch a bare steady-state
    /// `Sensor::record(value)` dropped into the per-record loop. A windowed
    /// `SampledStat` preallocates its sample `Vec`
    /// (`Vec::with_capacity(DEFAULT_NUM_SAMPLES + 1)`), so a steady-state
    /// `record_internal` is pure mutex + arithmetic — zero allocation — and an
    /// alloc-count budget cannot see it. The stronger invariant ("NO
    /// `Sensor::record` per record at all") is established by code inspection
    /// of the verified-pure `fetch_records` loop body plus the loop-head
    /// comment, NOT by this allocation test.
    #[test]
    fn test_per_record_loop_is_pure_counter_no_sensor_record() {
        const RECORD_COUNT: i32 = 200;
        // ConsumerRecord construction + Vec growth only. An *allocating*
        // per-record metric operation — moving `FetchMetricsAggregator::record`
        // into the loop, or a windowed-stat sample ROTATION (new `Sample`
        // pushed on window rollover) — would add at least one alloc/record,
        // pushing this well past 3/record. (A non-allocating steady-state
        // `Sensor::record` would NOT be caught here — see the doc comment.)
        // The zero-alloc `LenDeserializer` removes the user-decode allocations
        // so the budget isolates structural per-record cost.
        const ALLOC_BUDGET_PER_RECORD: usize = 3;
        const OVERHEAD_BUDGET: usize = 64;

        let bytes = new_records(0, RECORD_COUNT, 0);
        let mut cf = new_completed_fetch(0, bytes);
        let fetch_config = make_fetch_config(IsolationLevel::ReadUncommitted, true);
        let key_de = LenDeserializer;
        let value_de = LenDeserializer;

        // Warm the cursor / batch setup OUTSIDE the tracking window so the
        // one-time MemoryRecords/cursor allocations don't count.
        cf.ensure_cursor();

        let alloc_count;
        let n_records;
        {
            let _guard = crate::AllocTrackingGuard::new();
            crate::AllocTrackingGuard::reset();
            // The measured call drives ONLY the per-record loop — no drain().
            let recs = cf
                .fetch_records_now::<usize, usize>(&fetch_config, &key_de, &value_de, RECORD_COUNT)
                .unwrap();
            alloc_count = crate::AllocTrackingGuard::count();
            n_records = recs.len();
        }

        assert_eq!(RECORD_COUNT as usize, n_records, "fetch_records did not return all records");

        let max_allowed = OVERHEAD_BUDGET + ALLOC_BUDGET_PER_RECORD * (RECORD_COUNT as usize);
        assert!(
            alloc_count <= max_allowed,
            "Metrics regression on the per-record path: {alloc_count} allocs for {RECORD_COUNT} \
             records (budget {max_allowed}). The per-record loop must stay pure i32 counter \
             accumulation — an *allocating* metric operation (e.g. `aggregator.record(...)` or a \
             windowed-stat sample rotation) entered the loop (CLAUDE.md §13 / §27)."
        );

        // The per-partition sensor recording happens HERE — once — not in the
        // loop above. `records_read` reflects the pure counter accumulated by
        // the per-record loop.
        assert_eq!(RECORD_COUNT, cf.records_read);
        cf.drain(); // fires `aggregator.record(...)` exactly once for this partition.
        assert!(cf.is_consumed);

        eprintln!(
            "M8 per-record metrics guard: {alloc_count} allocs for {RECORD_COUNT} records \
             (avg {avg:.2}/record, max allowed {max_allowed}); sensor record fires once in drain()",
            avg = alloc_count as f64 / RECORD_COUNT as f64,
        );
    }

    /// Translated from `CompletedFetchTest.testSimple`.
    #[test]
    #[doc(alias = "org.apache.kafka.clients.consumer.internals.CompletedFetchTest#testSimple")]
    fn test_simple() {
        let fetch_offset = 5;
        let starting_offset = 10;
        let num_records = 11; // offsets 10..20 inclusive
        let bytes = new_records(starting_offset, num_records, fetch_offset);
        let mut cf = new_completed_fetch(fetch_offset, bytes);
        let fetch_config = make_fetch_config(IsolationLevel::ReadUncommitted, true);
        let key_de: StringDeserializer = StringDeserializer;
        let value_de: StringDeserializer = StringDeserializer;

        let records = cf
            .fetch_records_now::<String, String>(&fetch_config, &key_de, &value_de, 10)
            .unwrap();
        assert_eq!(10, records.len());
        assert_eq!(10, records[0].offset());

        let records = cf
            .fetch_records_now::<String, String>(&fetch_config, &key_de, &value_de, 10)
            .unwrap();
        assert_eq!(1, records.len());
        assert_eq!(20, records[0].offset());

        let records = cf
            .fetch_records_now::<String, String>(&fetch_config, &key_de, &value_de, 10)
            .unwrap();
        assert_eq!(0, records.len());
    }

    /// Exercises the compressed-batch decode path (`RecordSource::Stream`):
    /// records are decompressed one at a time, each into a buffer of its own,
    /// then its key/value is borrowed from it — same observable result as the
    /// uncompressed path.
    #[cfg(feature = "gzip")]
    #[test]
    fn test_simple_compressed() {
        for read_ahead in [true, false] {
            let fetch_offset = 5;
            let starting_offset = 10;
            let num_records = 11; // offsets 10..20 inclusive
            let bytes = new_compressed_records(starting_offset, num_records, fetch_offset);
            let mut cf = fetch_on_path(read_ahead, fetch_offset, bytes);
            let fetch_config = make_fetch_config(IsolationLevel::ReadUncommitted, true);
            let key_de = StringDeserializer;
            let value_de = StringDeserializer;

            let records = cf
                .fetch_records_now::<String, String>(&fetch_config, &key_de, &value_de, 10)
                .unwrap();
            assert_eq!(10, records.len());
            assert_eq!(10, records[0].offset());
            assert_eq!(Some(&"key".to_string()), records[0].key());
            assert_eq!(Some(&"value-5".to_string()), records[0].value());

            let records = cf
                .fetch_records_now::<String, String>(&fetch_config, &key_de, &value_de, 10)
                .unwrap();
            assert_eq!(1, records.len());
            assert_eq!(20, records[0].offset());

            let records = cf
                .fetch_records_now::<String, String>(&fetch_config, &key_de, &value_de, 10)
                .unwrap();
            assert_eq!(0, records.len());
        }
    }

    /// Exercises a multi-batch `CompletedFetch` (≥3 separate batches in one
    /// fetch payload) end-to-end through `fetch_records`. This is the path the
    /// previous O(N²) batch walk affected: with the incremental
    /// `next_batch_start` tracking and the borrowing `DefaultRecordBatchRef`
    /// header parse, batch loading is O(1)-amortized and copy-free, but the
    /// observable result — every record returned exactly once, in offset
    /// order, with correct key/value — must be unchanged.
    #[test]
    fn test_multi_batch_ordering_and_offsets() {
        for compression in [Compression::none().build(), Compression::gzip().build()]
            .into_iter()
            .filter(|compression| Compression::is_enabled(compression.compression_type()))
        {
            let base_offset = 50;
            let batch_count = 4;
            let records_per_batch = 3;
            let total = batch_count * records_per_batch; // 12 records, offsets 50..=61
            let bytes = new_multi_batch_records(base_offset, batch_count, records_per_batch, compression.clone());
            let mut cf = new_completed_fetch(base_offset, bytes);
            let fetch_config = make_fetch_config(IsolationLevel::ReadUncommitted, true);
            let key_de = StringDeserializer;
            let value_de = StringDeserializer;

            // Pull a few at a time to cross batch boundaries mid-call.
            let mut collected: Vec<ConsumerRecord<String, String>> = Vec::new();
            loop {
                let batch = cf
                    .fetch_records_now::<String, String>(&fetch_config, &key_de, &value_de, 5)
                    .unwrap();
                if batch.is_empty() {
                    break;
                }
                collected.extend(batch);
            }

            assert_eq!(total as usize, collected.len(), "compression {compression:?}");
            for (i, record) in collected.iter().enumerate() {
                let expected_offset = base_offset + i as i64;
                assert_eq!(expected_offset, record.offset(), "offset mismatch at index {i}");
                assert_eq!(Some(&format!("key-{expected_offset}")), record.key());
                assert_eq!(Some(&format!("value-{expected_offset}")), record.value());
            }
            // next_fetch_offset advanced past the last record of the last batch.
            assert_eq!(base_offset + total as i64, cf.next_fetch_offset());
            // Exhausted, not drained: `FetchCollector` drains after the position
            // update (KAFKA-15529).
            assert!(cf.is_exhausted());
            assert!(!cf.is_consumed());
        }
    }

    /// Builds a single uncompressed v2 batch at `base_offset` holding `count`
    /// `value-{offset}` records, then overwrites its declared record count with
    /// `declared_count`. The CRC is NOT recomputed, so this fixture must be
    /// driven with `check.crcs=false` — exactly the configuration under which
    /// Java's `DefaultRecordBatch.RecordIterator` count validation (which is
    /// CRC-independent) still has to fire.
    fn batch_with_overridden_record_count(base_offset: i64, count: i32, declared_count: i32) -> Vec<u8> {
        let mut builder = MemoryRecords::builder_with_initial_capacity_magic(
            512,
            RecordBatch::MAGIC_VALUE_V2,
            Compression::none().build(),
            TimestampType::CreateTime,
            base_offset,
        );
        for i in 0..count {
            let offset = base_offset + i as i64;
            let value = format!("value-{offset}");
            builder.append_with_offset_bytes(offset, 0, None, Some(value.as_bytes()));
        }
        let records = builder.build();
        let mut buf = records.buffer().to_vec();
        buf[RecordBatch::RECORDS_COUNT_OFFSET..RecordBatch::RECORDS_COUNT_OFFSET + 4]
            .copy_from_slice(&declared_count.to_be_bytes());
        buf
    }

    /// Builds a single v2 batch with the given control / transactional flags
    /// and producer id, holding `count` `value-{offset}` records. The CRC is
    /// recomputed after the producer state is written by the builder, so the
    /// batch is valid under `check.crcs=true`.
    fn batch_full(
        base_offset: i64,
        count: i32,
        producer_id: i64,
        is_transactional: bool,
        is_control_batch: bool,
    ) -> Vec<u8> {
        let mut builder = MemoryRecords::builder_with_options(
            MemoryRecordsBuilderOptionsBuilder::new()
                .set_initial_capacity(512)
                .set_magic(RecordBatch::MAGIC_VALUE_V2)
                .set_compression(Compression::none().build())
                .set_timestamp_type(TimestampType::CreateTime)
                .set_base_offset(base_offset)
                .set_log_append_time(-1)
                .set_producer_id(
                    // log_append_time
                    producer_id,
                )
                .set_producer_epoch(0)
                .set_base_sequence(
                    // producer_epoch
                    0,
                )
                .set_is_transactional(
                    // base_sequence
                    is_transactional,
                )
                .set_is_control_batch(is_control_batch)
                .set_partition_leader_epoch(-1)
                .set_write_limit(
                    // partition_leader_epoch
                    512,
                )
                .build()
                .expect("MemoryRecordsBuilderOptionsBuilder::build: every mandatory parameter is set above"),
        );
        for i in 0..count {
            let offset = base_offset + i as i64;
            let value = format!("value-{offset}");
            builder.append_with_offset_bytes(offset, 0, None, Some(value.as_bytes()));
        }
        builder.build().buffer().to_vec()
    }

    /// Builds a [`PartitionData`] declaring an aborted transaction for
    /// `producer_id` starting at `first_offset`, carrying `records_bytes`.
    fn partition_data_with_aborted_txn(records_bytes: Vec<u8>, producer_id: i64, first_offset: i64) -> PartitionData {
        let mut txn = AbortedTransaction::new();
        txn.set_producer_id(producer_id);
        txn.set_first_offset(first_offset);
        let mut partition_data = PartitionData::new();
        partition_data.set_records(Some(bytes::Bytes::from(records_bytes)));
        partition_data.set_aborted_transactions(Some(vec![txn]));
        partition_data
    }

    /// Issue-1 regression: a batch whose header declares MORE records than are
    /// actually present ("too many") must surface a recoverable [`Error`]
    /// through the receive-path cursor — NOT panic via `.expect`. The old
    /// `iter_records()` path validated this; the new incremental cursor must
    /// too. Mirrors Java `DefaultRecordBatch.RecordIterator` reading past EOF
    /// (`InvalidRecordException`, "...premature EOF reached"), which is
    /// CRC-independent, so we drive it under `check.crcs=false`.
    #[test]
    fn test_invalid_record_count_too_many_through_fetch_records() {
        // 3 real records, header declares 5.
        let bytes = batch_with_overridden_record_count(0, 3, 5);
        let mut cf = new_completed_fetch(0, bytes);
        let fetch_config = make_fetch_config(IsolationLevel::ReadUncommitted, false);
        let key_de = StringDeserializer;
        let value_de = StringDeserializer;

        // The 3 real records decode first, THEN the premature-EOF fault is
        // raised while advancing. Java's `catch (KafkaException e)` swallows it
        // because `records` is non-empty
        // (`org.apache.kafka.clients.consumer.internals.CompletedFetch#fetchRecords`) and
        // returns the prefix; the error is cached and `corruptLastRecord` stays
        // set, so the NEXT call raises. Propagating on this call instead would
        // discard 3 already-decoded records whose positions have advanced.
        let first = cf
            .fetch_records_now::<String, String>(&fetch_config, &key_de, &value_de, 10)
            .expect("records already decoded must be returned, not discarded");
        assert_eq!(3, first.len(), "the 3 real records are returned before the fault surfaces");

        // Second call: the cached fault surfaces, wrapped in Java's
        // "seek past the record" message with the original as the cause.
        let err = cf
            .fetch_records_now::<String, String>(&fetch_config, &key_de, &value_de, 10)
            .expect_err("the cached premature-EOF fault must surface on the next call");
        // Java: `throw new KafkaException("Received exception when fetching the
        // next record from " + partition + ". If needed, please seek past the
        // record to continue consumption.", e)` (`CompletedFetch#fetchRecords`).
        // §2 bars that word from Rust message text, so ours says "an error";
        // the strings are otherwise identical.
        assert_eq!(
            "Received an error when fetching the next record from test-0. \
             If needed, please seek past the record to continue consumption.",
            err.message(),
            "Java wraps the cached fault in this message, reworded per §2 (see the comment above)"
        );
        let cause = std::error::Error::source(&err).expect("the original fault must be the cause");
        assert!(
            cause.to_string().contains("premature EOF"),
            "cause must be the premature-EOF fault, got: {cause}"
        );
        // `is_kafka_error()` must hold so `FetchCollector`'s swallow guard applies.
        assert!(err.is_kafka_error(), "must be a Kafka error: {err:?}");
        // Recoverable, not fatal: propagates out of poll() rather than aborting.
        assert!(
            !crate::common::requests::RequestUtils::is_fatal_error(&err),
            "invalid-record-count error must be recoverable"
        );
    }

    /// Issue-1 regression: a batch whose header declares FEWER records than are
    /// actually present ("too little") must surface a recoverable
    /// [`Error`] — NOT silently drop the trailing valid records. Mirrors
    /// Java `ensureNoneRemaining()` ("...records still remaining"), which is
    /// CRC-independent, so we drive it under `check.crcs=false`. Java runs it
    /// as it reads the last declared record and throws instead of returning
    /// that record (`DefaultRecordBatch.RecordIterator#next`), so only the records
    /// before it are returned and the position stays on it.
    #[test]
    fn test_invalid_record_count_too_little_through_fetch_records() {
        // 3 real records, header declares 2 — the 3rd would be silently lost
        // under the buggy cursor, and the 2nd is the one Java withholds.
        let bytes = batch_with_overridden_record_count(0, 3, 2);
        let mut cf = new_completed_fetch(0, bytes);
        let fetch_config = make_fetch_config(IsolationLevel::ReadUncommitted, false);
        let key_de = StringDeserializer;
        let value_de = StringDeserializer;

        // Pull the first (valid) records, then the next call must error rather
        // than reporting exhaustion (which would be a silent drop).
        let mut saw_error = false;
        let mut total = 0;
        for _ in 0..5 {
            match cf.fetch_records_now::<String, String>(&fetch_config, &key_de, &value_de, 1) {
                Ok(batch) => {
                    if batch.is_empty() {
                        break;
                    }
                    total += batch.len();
                },
                Err(e) => {
                    // Nothing decoded on THIS call, so Java's
                    // `catch (KafkaException e)` propagates — wrapped in the
                    // "seek past the record" message with the real fault as the
                    // cause (`org.apache.kafka.clients.consumer.internals.CompletedFetch#fetchRecords`).
                    // Java's literal text is
                    // "Received exception when fetching the next record from ...";
                    // §2 bars that word, so ours says "an error".
                    assert_eq!(
                        "Received an error when fetching the next record from test-0. \
                         If needed, please seek past the record to continue consumption.",
                        e.message(),
                        "Java wraps a records-empty failure in this message, reworded per §2 (see the comment above)"
                    );
                    let cause = std::error::Error::source(&e).expect("the real fault must be the cause");
                    assert!(
                        cause.to_string().contains("records still remaining") && cause.to_string().contains("test-0"),
                        "cause must be the ensureNoneRemaining fault, got: {cause}"
                    );
                    assert!(
                        !crate::common::requests::RequestUtils::is_fatal_error(&e),
                        "invalid-record-count error must be recoverable"
                    );
                    saw_error = true;
                    break;
                },
            }
        }
        assert!(saw_error, "declared count < actual must error, not silently drop records");
        assert_eq!(1, total, "the last declared record is withheld, as Java withholds it");
        assert_eq!(1, cf.next_fetch_offset(), "the position stays on the withheld record");
    }

    /// Builds a v2 batch whose attributes carry the control-batch flag, holding
    /// `count` records (the producer builder forbids appending genuine control
    /// records, so we build an ordinary data batch and flip the control-flag
    /// bit in the attributes, recomputing the CRC so the batch stays valid under
    /// `check.crcs=true`). The cursor's `is_control_batch` branch keys off this
    /// flag, which is what the test exercises.
    fn control_batch(base_offset: i64, count: i32, producer_id: i64) -> Vec<u8> {
        const CONTROL_FLAG_MASK: u8 = 0x20;
        let mut buf = batch_full(base_offset, count, producer_id, true, false);
        // Attributes is an i16 at ATTRIBUTES_OFFSET; the control flag lives in
        // the low byte (big-endian, so the last of the two bytes).
        let attr_lo = RecordBatch::ATTRIBUTES_OFFSET + 1;
        buf[attr_lo] |= CONTROL_FLAG_MASK;
        // Recompute the CRC over [ATTRIBUTES_OFFSET..] (single-batch buffer).
        let crc = crc32c::crc32c(&buf[RecordBatch::ATTRIBUTES_OFFSET..]);
        buf[RecordBatch::CRC_OFFSET..RecordBatch::CRC_OFFSET + 4].copy_from_slice(&crc.to_be_bytes());
        buf
    }

    /// Issue-2: a control batch interleaved between two data batches in a
    /// single multi-batch fetch payload must be skipped (its records are not
    /// returned to the user) while the surrounding data records are returned in
    /// offset order. Exercises the `is_control_batch` branch of
    /// `advance_to_next_fetched_record` through the incremental cursor.
    #[test]
    fn test_control_batch_skipped_mid_payload() {
        let mut buf = Vec::new();
        // Data batch: offsets 0..=1.
        buf.extend_from_slice(&batch_full(0, 2, RecordBatch::NO_PRODUCER_ID, false, false));
        // Control batch in the middle: offset 2 (1 control record). Needs a
        // producer id (control batches are transactional control markers).
        buf.extend_from_slice(&control_batch(2, 1, 1000));
        // Data batch: offsets 3..=4.
        buf.extend_from_slice(&batch_full(3, 2, RecordBatch::NO_PRODUCER_ID, false, false));

        let mut cf = new_completed_fetch(0, buf);
        // READ_UNCOMMITTED: control batches are still skipped at the record
        // level (Java does not return control records to the user).
        let fetch_config = make_fetch_config(IsolationLevel::ReadUncommitted, true);
        let key_de = StringDeserializer;
        let value_de = StringDeserializer;

        let mut collected: Vec<ConsumerRecord<String, String>> = Vec::new();
        loop {
            let batch = cf
                .fetch_records_now::<String, String>(&fetch_config, &key_de, &value_de, 10)
                .unwrap();
            if batch.is_empty() {
                break;
            }
            collected.extend(batch);
        }

        // Offsets 0,1,3,4 returned; control offset 2 skipped.
        let offsets: Vec<i64> = collected.iter().map(|r| r.offset()).collect();
        assert_eq!(
            vec![0, 1, 3, 4],
            offsets,
            "control batch must be skipped, surrounding data in order"
        );
        assert_eq!(Some(&"value-0".to_string()), collected[0].value());
        assert_eq!(Some(&"value-4".to_string()), collected[3].value());
    }

    /// Issue-2: an aborted-transaction batch interleaved between two committed
    /// data batches in a single fetch payload must be skipped under
    /// READ_COMMITTED (matching Java's `isBatchAborted`), while surrounding
    /// committed records are returned in order. Exercises the
    /// aborted-transaction `next_batch_start`-advance path of
    /// `load_next_batch` through the incremental cursor.
    #[test]
    fn test_aborted_transaction_batch_skipped_mid_payload() {
        let aborted_pid = 42;
        let mut buf = Vec::new();
        // Committed (non-transactional) data batch: offsets 0..=1.
        buf.extend_from_slice(&batch_full(0, 2, RecordBatch::NO_PRODUCER_ID, false, false));
        // Aborted transactional data batch from `aborted_pid`: offsets 2..=3.
        buf.extend_from_slice(&batch_full(2, 2, aborted_pid, true, false));
        // Committed (non-transactional) data batch: offsets 4..=5.
        buf.extend_from_slice(&batch_full(4, 2, RecordBatch::NO_PRODUCER_ID, false, false));

        let partition_data = partition_data_with_aborted_txn(buf, aborted_pid, 2);
        let mut cf = reading_ahead(CompletedFetch::with_full(
            make_subscriptions(),
            Arc::new(BufferSupplier::create()),
            tp("test", 0),
            partition_data,
            test_aggregator(),
            0,
        ));
        let fetch_config = make_fetch_config(IsolationLevel::ReadCommitted, true);
        let key_de = StringDeserializer;
        let value_de = StringDeserializer;

        let mut collected: Vec<ConsumerRecord<String, String>> = Vec::new();
        loop {
            let batch = cf
                .fetch_records_now::<String, String>(&fetch_config, &key_de, &value_de, 10)
                .unwrap();
            if batch.is_empty() {
                break;
            }
            collected.extend(batch);
        }

        // Offsets 0,1,4,5 returned; aborted offsets 2,3 skipped.
        let offsets: Vec<i64> = collected.iter().map(|r| r.offset()).collect();
        assert_eq!(
            vec![0, 1, 4, 5],
            offsets,
            "aborted batch must be skipped, committed data in order"
        );
        assert_eq!(Some(&"value-0".to_string()), collected[0].value());
        assert_eq!(Some(&"value-5".to_string()), collected[3].value());
    }

    /// A fetch ending on an aborted batch ends at that batch's next offset, as
    /// Java's `nextFetchedRecord` sets `nextFetchOffset = currentBatch.nextOffset()`
    /// from the last batch it read, skipped or not (`CompletedFetch#nextFetchedRecord`).
    /// Layout `[pid 1 data 0-1][COMMIT 2][pid 2 aborted 3-4]`; Java 4.4 reports
    /// `size@nextFetchOffset` per `fetchRecords` call as `[2@5, 0@5]` with
    /// `maxRecords = 10` and `[1@1, 1@2, 0@5]` with `maxRecords = 1`. Ending at 3
    /// instead would make the next fetch read the aborted batch again.
    #[test]
    fn test_aborted_transaction_batch_at_fetch_tail_advances_next_fetch_offset() {
        const COMMITTED_PID: i64 = 1;
        const ABORTED_PID: i64 = 2;
        for (max_records, expected) in [(10, vec!["2@5", "0@5"]), (1, vec!["1@1", "1@2", "0@5"])] {
            let mut buf = batch_full(0, 2, COMMITTED_PID, true, false);
            buf.extend_from_slice(&marker_batch(2, 1, COMMITTED_PID, ControlRecordType::Commit));
            buf.extend_from_slice(&batch_full(3, 2, ABORTED_PID, true, false));
            let mut cf = reading_ahead(CompletedFetch::with_full(
                make_subscriptions(),
                Arc::new(BufferSupplier::create()),
                tp("test", 0),
                partition_data_with_aborted_txn(buf, ABORTED_PID, 3),
                test_aggregator(),
                0,
            ));
            let config = make_fetch_config(IsolationLevel::ReadCommitted, true);

            let mut per_call = Vec::new();
            loop {
                let records = cf
                    .fetch_records_now::<String, String>(&config, &StringDeserializer, &StringDeserializer, max_records)
                    .expect("the batches are valid");
                per_call.push(format!("{}@{}", records.len(), cf.next_fetch_offset()));
                if records.is_empty() {
                    break;
                }
            }
            assert_eq!(expected, per_call, "max_records = {max_records}");
        }
    }

    /// Translated from `CompletedFetchTest.testNegativeFetchCount`.
    #[test]
    #[doc(alias = "org.apache.kafka.clients.consumer.internals.CompletedFetchTest#testNegativeFetchCount")]
    fn test_negative_fetch_count() {
        let bytes = new_records(0, 10, 0);
        let mut cf = new_completed_fetch(0, bytes);
        let fetch_config = make_fetch_config(IsolationLevel::ReadUncommitted, true);
        let key_de = StringDeserializer;
        let value_de = StringDeserializer;
        let records = cf
            .fetch_records_now::<String, String>(&fetch_config, &key_de, &value_de, -10)
            .unwrap();
        assert_eq!(0, records.len());
    }

    /// Translated from `CompletedFetchTest.testNoRecordsInFetch`.
    #[test]
    #[doc(alias = "org.apache.kafka.clients.consumer.internals.CompletedFetchTest#testNoRecordsInFetch")]
    fn test_no_records_in_fetch() {
        let mut partition_data = PartitionData::new();
        partition_data.set_partition_index(0);
        partition_data.set_high_watermark(10);
        partition_data.set_last_stable_offset(20);
        partition_data.set_log_start_offset(0);
        // records is None (Java sets it to null) — but the auto-generated
        // setter also accepts None.
        partition_data.set_records(None);
        let mut cf = reading_ahead(CompletedFetch::with_full(
            make_subscriptions(),
            Arc::new(BufferSupplier::create()),
            tp("test", 0),
            partition_data,
            test_aggregator(),
            1,
        ));
        let fetch_config = make_fetch_config(IsolationLevel::ReadUncommitted, true);
        let key_de = StringDeserializer;
        let value_de = StringDeserializer;
        let records = cf
            .fetch_records_now::<String, String>(&fetch_config, &key_de, &value_de, 10)
            .unwrap();
        assert_eq!(0, records.len());
    }

    /// Failing deserializer on the key returns an error on the first call
    /// (no records decoded yet), then caches the error so subsequent calls
    /// raise without advancing.
    #[test]
    fn test_key_deserialization_failure_caches_error() {
        let bytes = new_records(0, 3, 0);
        let mut cf = new_completed_fetch(0, bytes);
        let fetch_config = make_fetch_config(IsolationLevel::ReadUncommitted, false);
        let key_de = FailingDeserializer;
        let value_de = StringDeserializer;
        let err = cf
            .fetch_records_now::<String, String>(&fetch_config, &key_de, &value_de, 10)
            .unwrap_err();
        assert!(err.message().contains("KEY"), "{}", err.message());
        // Subsequent call should re-raise.
        let err2 = cf
            .fetch_records_now::<String, String>(&fetch_config, &key_de, &value_de, 10)
            .unwrap_err();
        // The cached path returns the cached error, which embeds the
        // same "Error deserializing KEY" prefix.
        assert!(err2.message().contains("KEY"), "{}", err2.message());
    }

    /// Translated from `CompletedFetchTest.testCorruptedMessage`.
    ///
    /// # What this asserts vs Java
    ///
    /// Java asserts the structured fields on `RecordDeserializationException`:
    /// `origin` (KEY/VALUE), `offset`, `topicPartition`, `timestamp`,
    /// `timestampType`, the raw `keyBuffer`/`valueBuffer` bytes, and `headers`.
    /// The Rust port builds the same
    /// [`Error::RecordDeserialization`](crate::common::Error::RecordDeserialization)
    /// (see `wrap_deserialization_error`), so all of them are asserted here:
    ///
    ///   - **origin** — `Key`/`Value`, both as the typed field and in the message
    ///   - **offset**, **partition**, **timestamp**, **timestamp type**
    ///   - **raw key/value buffers** — the offending record's original bytes
    ///   - **headers**
    ///   - **cause** — the deserializer's own error, via `source()`
    ///   - **cached re-raise** — subsequent calls re-raise
    ///
    /// The Java test's `KEY` case fails on the SECOND record after the
    /// first one decodes successfully. The Rust port models this with a
    /// `MaybeFailingDeserializer` that fails on a specific offset.
    #[test]
    fn test_corrupted_message_key_fails_after_valid_record() {
        // Three records: offsets 0, 1, 2. Key deserializer fails on
        // offset 1; the first record at offset 0 should decode
        // successfully and be returned, then the second call should
        // re-raise the cached exception with KEY origin (the cached
        // record is re-deserialized; same offset bytes ⇒ same failure).
        let bytes = new_records_with_keyed_offsets(0, 3, 0);
        let mut cf = new_completed_fetch(0, bytes);
        let fetch_config = make_fetch_config(IsolationLevel::ReadCommitted, false);
        let key_de = MaybeFailingDeserializer::new(DeserializationOriginFlag::Key, 1);
        let value_de = StringDeserializer;

        // First call: offset 0 decodes; offset 1 fails and is cached.
        // Since `out` is non-empty, the call returns the prefix [0] and
        // does NOT propagate the error.
        let first = cf
            .fetch_records_now::<String, String>(&fetch_config, &key_de, &value_de, 10)
            .unwrap();
        assert_eq!(1, first.len(), "expected one valid record before the failure");
        assert_eq!(0, first[0].offset());

        // Second call: cached exception re-raises with KEY origin and
        // the failed offset (1) in the message.
        let err = cf
            .fetch_records_now::<String, String>(&fetch_config, &key_de, &value_de, 10)
            .unwrap_err();
        let msg = err.message();
        assert!(msg.contains("KEY"), "expected KEY origin: {msg}");
        assert!(msg.contains(" 1"), "expected failed offset 1 in message: {msg}");
        assert!(msg.contains("test-0"), "expected partition string: {msg}");

        // Java's structured `RecordDeserializationException` fields — the whole
        // reason the class exists, since consumer error handlers read them to
        // decide whether to skip the record.
        let Error::RecordDeserialization(rde) = &err else {
            panic!("expected Error::RecordDeserialization, got: {err:?}");
        };
        assert_eq!(DeserializationErrorOrigin::Key, rde.origin());
        assert_eq!(&TopicPartition::new("test", 0), rde.topic_partition());
        assert_eq!(1, rde.offset());
        // Timestamp type is a batch-level property, so it matches the record
        // that decoded successfully from the same batch.
        assert_eq!(first[0].timestamp_type(), rde.timestamp_type());
        assert!(rde.timestamp() >= 0, "the record timestamp must be carried");
        // Raw buffers of the offending record are carried, not just the message.
        assert!(rde.key_buffer().is_some(), "the raw key buffer must be carried");
        assert!(rde.value_buffer().is_some(), "the raw value buffer must be carried");
        assert!(rde.headers().is_some(), "the record headers must be carried");
        // `RecordDeserializationException extends SerializationException extends
        // KafkaException`, so the hierarchy predicate still agrees.
        assert!(err.is_kafka_error(), "must remain a Kafka error: {err:?}");
        // The deserializer's own error is the cause.
        assert!(
            std::error::Error::source(&err).is_some(),
            "the deserializer's error must be the cause: {err:?}"
        );
    }

    /// Mirrors `CompletedFetchTest.testCorruptedMessage`'s VALUE case
    /// (different `CompletedFetch` instance, value deserializer fails on
    /// offset 3).
    #[test]
    fn test_corrupted_message_value_fails_after_valid_record() {
        // Same fixture, different fetch-offset (2) so the cursor sees
        // offsets 2..=4 and the value deserializer fails on offset 3.
        let bytes = new_records_with_keyed_offsets(0, 5, 0);
        let mut cf = new_completed_fetch(2, bytes);
        let fetch_config = make_fetch_config(IsolationLevel::ReadCommitted, false);
        let key_de = StringDeserializer;
        let value_de = MaybeFailingDeserializer::new(DeserializationOriginFlag::Value, 3);

        let first = cf
            .fetch_records_now::<String, String>(&fetch_config, &key_de, &value_de, 10)
            .unwrap();
        assert_eq!(1, first.len(), "expected one valid record before the failure");
        assert_eq!(2, first[0].offset());

        let err = cf
            .fetch_records_now::<String, String>(&fetch_config, &key_de, &value_de, 10)
            .unwrap_err();
        let msg = err.message();
        assert!(msg.contains("VALUE"), "expected VALUE origin: {msg}");
        assert!(msg.contains(" 3"), "expected failed offset 3 in message: {msg}");
        assert!(msg.contains("test-0"), "expected partition string: {msg}");

        // Cached-exception re-raise: a third call re-raises the same error
        // (Java re-raises until the user seeks past the offset).
        let err3 = cf
            .fetch_records_now::<String, String>(&fetch_config, &key_de, &value_de, 10)
            .unwrap_err();
        assert!(
            err3.message().contains("VALUE"),
            "cached re-raise must keep VALUE origin: {}",
            err3.message()
        );
    }

    /// Translated from `CompletedFetchTest.testAbortedTransactionRecordsRemoved`.
    ///
    /// Direct port of the simple aborted-transaction contract (the existing
    /// `test_aborted_transaction_batch_skipped_mid_payload` only covers it
    /// indirectly via a multi-batch fixture):
    ///   - READ_COMMITTED: an aborted transactional batch yields 0 records.
    ///   - READ_UNCOMMITTED: the SAME batch yields all `num_records`.
    ///
    /// # Deviation from Java's control-marker layout (documented)
    ///
    /// Java's `newTranscactionalRecords` appends an `EndTransactionMarker`
    /// control batch after the data batch. The Rust `CompletedFetch` does not
    /// translate `ControlRecordType` / `containsAbortMarker` (see module
    /// docstring) and rejects a control batch from a previously-aborted
    /// producer with `UnsupportedVersion`. We therefore use a plain
    /// transactional data batch (no control marker); the abort is driven by the
    /// response's `aborted_transactions` list, which is the same mechanism
    /// `isBatchAborted` consults. The record-count contract is identical.
    #[test]
    fn test_aborted_transaction_records_removed_direct() {
        const PRODUCER_ID: i64 = 1000;
        let num_records = 10;

        // READ_COMMITTED: aborted batch ⇒ 0 records.
        {
            let buf = batch_full(0, num_records, PRODUCER_ID, true, false);
            let partition_data = partition_data_with_aborted_txn(buf, PRODUCER_ID, 0);
            let mut cf = reading_ahead(CompletedFetch::with_full(
                make_subscriptions(),
                Arc::new(BufferSupplier::create()),
                tp("test", 0),
                partition_data,
                test_aggregator(),
                0,
            ));
            let fetch_config = make_fetch_config(IsolationLevel::ReadCommitted, true);
            let key_de = StringDeserializer;
            let value_de = StringDeserializer;
            let records = cf
                .fetch_records_now::<String, String>(&fetch_config, &key_de, &value_de, 10)
                .unwrap();
            assert_eq!(0, records.len(), "READ_COMMITTED must remove aborted records");
        }

        // READ_UNCOMMITTED: same aborted batch ⇒ all num_records returned.
        {
            let buf = batch_full(0, num_records, PRODUCER_ID, true, false);
            let partition_data = partition_data_with_aborted_txn(buf, PRODUCER_ID, 0);
            let mut cf = reading_ahead(CompletedFetch::with_full(
                make_subscriptions(),
                Arc::new(BufferSupplier::create()),
                tp("test", 0),
                partition_data,
                test_aggregator(),
                0,
            ));
            let fetch_config = make_fetch_config(IsolationLevel::ReadUncommitted, true);
            let key_de = StringDeserializer;
            let value_de = StringDeserializer;
            let records = cf
                .fetch_records_now::<String, String>(&fetch_config, &key_de, &value_de, 10)
                .unwrap();
            assert_eq!(
                num_records as usize,
                records.len(),
                "READ_UNCOMMITTED must return all aborted records"
            );
        }
    }

    /// Translated from `CompletedFetchTest.testCommittedTransactionRecordsIncluded`.
    ///
    /// A COMMITTED transactional batch (no entry in the response's
    /// `aborted_transactions` list) returns all its records under
    /// READ_COMMITTED. Direct port of the simple contract (previously only
    /// covered indirectly by the control-batch mid-payload fixture).
    ///
    /// As with the aborted case, Java appends an `EndTransactionMarker` COMMIT
    /// control batch; the Rust port omits the control marker (no
    /// `ControlRecordType` translation) and relies on the absence of an
    /// aborted-txn entry to mark the batch committed — the same observable
    /// record-count contract.
    #[test]
    fn test_committed_transaction_records_included_direct() {
        const PRODUCER_ID: i64 = 1000;
        let num_records = 10;
        // Transactional batch, NOT in any aborted-txn list ⇒ committed.
        let buf = batch_full(0, num_records, PRODUCER_ID, true, false);
        let mut partition_data = PartitionData::new();
        partition_data.set_records(Some(bytes::Bytes::from(buf)));
        let mut cf = reading_ahead(CompletedFetch::with_full(
            make_subscriptions(),
            Arc::new(BufferSupplier::create()),
            tp("test", 0),
            partition_data,
            test_aggregator(),
            0,
        ));
        let fetch_config = make_fetch_config(IsolationLevel::ReadCommitted, true);
        let key_de = StringDeserializer;
        let value_de = StringDeserializer;
        let records = cf
            .fetch_records_now::<String, String>(&fetch_config, &key_de, &value_de, 10)
            .unwrap();
        assert_eq!(
            num_records as usize,
            records.len(),
            "READ_COMMITTED must include committed transaction records"
        );
    }

    /// `drain` is idempotent and clears the consumed state.
    #[test]
    fn test_drain_idempotent() {
        let bytes = new_records(0, 3, 0);
        let mut cf = new_completed_fetch(0, bytes);
        assert!(!cf.is_consumed());
        cf.drain();
        assert!(cf.is_consumed());
        cf.drain(); // no panic
    }

    /// next_fetch_offset advances after each record is decoded, and
    /// jumps to the end-of-batch offset when exhausted (Java's
    /// `nextFetchOffset = currentBatch.nextOffset()` for offset gap
    /// recovery).
    #[test]
    fn test_next_fetch_offset_advances() {
        let bytes = new_records(100, 5, 0);
        let mut cf = new_completed_fetch(100, bytes);
        let fetch_config = make_fetch_config(IsolationLevel::ReadUncommitted, true);
        let key_de = StringDeserializer;
        let value_de = StringDeserializer;
        let records = cf
            .fetch_records_now::<String, String>(&fetch_config, &key_de, &value_de, 3)
            .unwrap();
        assert_eq!(3, records.len());
        assert_eq!(103, cf.next_fetch_offset());
        // Exhaust the rest.
        let records = cf
            .fetch_records_now::<String, String>(&fetch_config, &key_de, &value_de, 100)
            .unwrap();
        assert_eq!(2, records.len());
        // After full drain, next offset should equal last record offset + 1 (104+1=105).
        assert_eq!(105, cf.next_fetch_offset());
        // Exhausted, not drained: `FetchCollector` drains after the position
        // update (KAFKA-15529).
        assert!(cf.is_exhausted());
        assert!(!cf.is_consumed());
    }

    /// Counting deserializer: records how many times it was invoked so a test
    /// can assert an invocation that Java never makes.
    struct CountingDeserializer {
        calls: Arc<std::sync::atomic::AtomicUsize>,
        fail: bool,
    }
    impl Deserializer<String> for CountingDeserializer {
        async fn deserialize(&self, _topic: &str, data: &[u8]) -> Result<String, Error> {
            self.calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            if self.fail {
                return Err(Error::serialization("simulated failure"));
            }
            String::from_utf8(data.to_vec()).map_err(|e| Error::serialization(e.to_string()))
        }
    }

    /// The VALUE deserializer must not run for a record whose KEY failed.
    ///
    /// Java's `parseRecord` is two sequential `try` blocks and the first one's
    /// `catch` *throws* (`CompletedFetch#parseRecord`), so control never
    /// reaches the value block. Running it anyway is observable: a user
    /// deserializer may count, cache, log, or charge for work on a record Java
    /// never hands it — so the skip is asserted, not just documented.
    #[test]
    fn test_value_deserializer_not_invoked_when_key_fails() {
        let key_calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let value_calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let key_de = CountingDeserializer { calls: Arc::clone(&key_calls), fail: true };
        let value_de = CountingDeserializer { calls: Arc::clone(&value_calls), fail: false };

        let bytes = new_records(0, 3, 0);
        let mut cf = new_completed_fetch(0, bytes);
        let fetch_config = make_fetch_config(IsolationLevel::ReadUncommitted, false);
        let err = cf
            .fetch_records_now::<String, String>(&fetch_config, &key_de, &value_de, 10)
            .unwrap_err();
        assert!(err.message().contains("KEY"), "{}", err.message());

        assert_eq!(
            1,
            key_calls.load(std::sync::atomic::Ordering::SeqCst),
            "the key deserializer runs once, for the first record"
        );
        assert_eq!(
            0,
            value_calls.load(std::sync::atomic::Ordering::SeqCst),
            "the value deserializer must not see a record whose key failed"
        );
    }

    /// The complement: when the KEY succeeds, the VALUE deserializer does run,
    /// so the skip above cannot be an unconditional short-circuit.
    #[test]
    fn test_value_deserializer_invoked_when_key_succeeds() {
        let value_calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let key_de = StringDeserializer;
        let value_de = CountingDeserializer { calls: Arc::clone(&value_calls), fail: false };

        let bytes = new_records(0, 3, 0);
        let mut cf = new_completed_fetch(0, bytes);
        let fetch_config = make_fetch_config(IsolationLevel::ReadUncommitted, false);
        let records = cf
            .fetch_records_now::<String, String>(&fetch_config, &key_de, &value_de, 10)
            .unwrap();
        assert_eq!(3, records.len());
        assert_eq!(3, value_calls.load(std::sync::atomic::Ordering::SeqCst));
    }

    /// A deserializer that answers only through the `Bytes` overload, so a
    /// record read through any other overload fails.
    struct BytesOverloadOnly;

    impl Deserializer<String> for BytesOverloadOnly {
        async fn deserialize(&self, _topic: &str, _data: &[u8]) -> Result<String, Error> {
            Err(Error::serialization("the slice overload was called"))
        }

        async fn deserialize_with_headers_bytes(
            &self,
            _topic: &str,
            _headers: &mut RecordHeaders,
            data: &bytes::Bytes,
        ) -> Result<String, Error> {
            Ok(format!("bytes:{}", String::from_utf8_lossy(data)))
        }
    }

    /// `CompletedFetch` reads every key and value through
    /// `deserialize_with_headers_bytes` (Java's `deserialize(topic, headers,
    /// ByteBuffer)`), so a deserializer overriding it gets the fetched `Bytes`.
    #[test]
    fn test_records_are_read_through_the_bytes_overload() {
        let bytes = new_records(0, 3, 0);
        let mut cf = new_completed_fetch(0, bytes);
        let fetch_config = make_fetch_config(IsolationLevel::ReadUncommitted, false);
        let records = cf
            .fetch_records_now::<String, String>(&fetch_config, &BytesOverloadOnly, &BytesOverloadOnly, 10)
            .unwrap();
        assert_eq!(3, records.len());
        for record in &records {
            assert!(record.key().is_some_and(|k| k.starts_with("bytes:")), "key {:?}", record.key());
            assert!(
                record.value().is_some_and(|v| v.starts_with("bytes:")),
                "value {:?}",
                record.value()
            );
        }
    }

    /// A deserializer that adds a header naming the side it read.
    struct HeaderAdding(&'static str);

    impl Deserializer<String> for HeaderAdding {
        async fn deserialize(&self, _topic: &str, data: &[u8]) -> Result<String, Error> {
            Ok(String::from_utf8_lossy(data).into_owned())
        }

        async fn deserialize_with_headers_bytes(
            &self,
            topic: &str,
            headers: &mut RecordHeaders,
            data: &bytes::Bytes,
        ) -> Result<String, Error> {
            crate::common::header::Headers::add_with_key_value(headers, self.0, Some(b"added"))
                .map_err(Error::LocalIllegalState)?;
            Deserializer::deserialize(self, topic, data).await
        }
    }

    /// The headers a deserializer adds are on the record it returns, as Java's
    /// `CompletedFetch#parseRecord` passes the record's own `Headers` to both
    /// deserializers and then builds the `ConsumerRecord` with them.
    #[test]
    fn test_headers_added_by_the_deserializers_are_on_the_record() {
        let bytes = new_records(0, 2, 0);
        let mut cf = new_completed_fetch(0, bytes);
        let fetch_config = make_fetch_config(IsolationLevel::ReadUncommitted, false);
        let records = cf
            .fetch_records_now::<String, String>(&fetch_config, &HeaderAdding("by-key"), &HeaderAdding("by-value"), 10)
            .unwrap();
        assert_eq!(2, records.len());
        for record in &records {
            let keys: Vec<&str> = crate::common::header::Headers::to_array(record.headers())
                .iter()
                .map(crate::common::header::Header::key)
                .collect();
            assert_eq!(keys, ["by-key", "by-value"], "offset {}", record.offset());
        }
    }

    // ── Decode hardening: every batch header is validated ───────────────────
    //
    // Java walks a fetch with `ByteBufferLogInputStream.nextBatch()`, which runs
    // `nextBatchSize()` on every batch and hands each out limited to its declared
    // size. The cursor used to check only the first batch (in
    // `FetchCollector::initialize`) and trust every later header, so these tests
    // corrupt the SECOND batch of a payload whose first batch is intact.

    const SEEK_PAST_MESSAGE: &str = "Received an error when fetching the next record from test-0. \
                                     If needed, please seek past the record to continue consumption.";

    /// Two uncompressed batches of two records each — offsets 0-1, then 2-3 —
    /// and the position of the second.
    fn two_batches() -> (Vec<u8>, usize) {
        let buf = new_multi_batch_records(0, 2, 2, Compression::none().build());
        let length = RecordBatch::LENGTH_OFFSET;
        let first_batch_size =
            AbstractRecords::LOG_OVERHEAD + i32::from_be_bytes(buf[length..length + 4].try_into().unwrap()) as usize;
        (buf, first_batch_size)
    }

    fn put_i32(buf: &mut [u8], at: usize, value: i32) {
        buf[at..at + 4].copy_from_slice(&value.to_be_bytes());
    }

    /// Recomputes a batch's CRC over `ATTRIBUTES_OFFSET..` its end, so a
    /// corruption the CRC covers can be driven under `check.crcs=true`.
    fn recompute_crc(batch: &mut [u8]) {
        let crc = crc32c::crc32c(&batch[RecordBatch::ATTRIBUTES_OFFSET..]);
        batch[RecordBatch::CRC_OFFSET..RecordBatch::CRC_OFFSET + 4].copy_from_slice(&crc.to_be_bytes());
    }

    /// Drives `fetch_records` over a payload whose first batch is intact and
    /// returns the error its second batch raises.
    ///
    /// The first call returns batch 1's records: Java's `catch (KafkaException e)`
    /// caches a fault and returns the records already in hand
    /// (`CompletedFetch#fetchRecords`). The second call raises the cached fault
    /// wrapped in the "seek past the record" message.
    fn fault_after_first_batch(buf: Vec<u8>, check_crcs: bool) -> Error {
        let mut cf = new_completed_fetch(0, buf);
        let config = make_fetch_config(IsolationLevel::ReadUncommitted, check_crcs);
        let first = cf
            .fetch_records_now::<String, String>(&config, &StringDeserializer, &StringDeserializer, 10)
            .expect("the intact first batch's records are returned");
        assert_eq!(vec![0, 1], first.iter().map(ConsumerRecord::offset).collect::<Vec<_>>());
        let err = cf
            .fetch_records_now::<String, String>(&config, &StringDeserializer, &StringDeserializer, 10)
            .expect_err("the second batch's fault must surface");
        assert_eq!(SEEK_PAST_MESSAGE, err.message());
        assert!(err.is_kafka_error(), "{err:?}");
        assert!(
            !crate::common::requests::RequestUtils::is_fatal_error(&err),
            "a corrupt batch is recoverable: {err:?}"
        );
        err
    }

    /// The fault `fetch_records` wrapped.
    fn cause(err: &Error) -> &Error {
        err.source().expect("the fault is the wrapper's cause")
    }

    /// A negative length was read as `i32 as usize` and wrapped; the stream
    /// compares it signed (`ByteBufferLogInputStream#nextBatchSize`).
    #[test]
    fn test_negative_length_in_a_later_batch_is_corrupt() {
        let (mut buf, second) = two_batches();
        put_i32(&mut buf, second + RecordBatch::LENGTH_OFFSET, -5);
        let err = fault_after_first_batch(buf, false);
        let cause = cause(&err);
        // Java's `CorruptRecordException`, unwrapped by `maybeEnsureValid`: it
        // escapes `batches.hasNext()` before a batch exists.
        assert!(matches!(cause, Error::CorruptRecord(_)), "{cause:?}");
        assert_eq!(Errors::CorruptMessage, cause.error());
        assert_eq!("Record size -5 is less than the minimum record overhead (14)", cause.message());
    }

    /// `ByteBufferLogInputStreamTest.iteratorRaisesOnTooSmallRecords`, through the cursor.
    #[test]
    fn test_too_small_length_in_a_later_batch_is_corrupt() {
        let (mut buf, second) = two_batches();
        put_i32(&mut buf, second + RecordBatch::LENGTH_OFFSET, 9);
        let err = fault_after_first_batch(buf, false);
        let cause = cause(&err);
        assert_eq!(Errors::CorruptMessage, cause.error());
        assert_eq!("Record size 9 is less than the minimum record overhead (14)", cause.message());
    }

    /// `ByteBufferLogInputStreamTest.iteratorRaisesOnInvalidMagic`, through the cursor.
    #[test]
    fn test_invalid_magic_in_a_later_batch_is_corrupt() {
        let (mut buf, second) = two_batches();
        buf[second + RecordBatch::MAGIC_OFFSET] = 37;
        let err = fault_after_first_batch(buf, false);
        let cause = cause(&err);
        assert_eq!(Errors::CorruptMessage, cause.error());
        assert_eq!("Invalid magic found in record: 37", cause.message());
    }

    /// D2: a length that passes `next_batch_size` but makes a batch shorter than
    /// the 61-byte v2 header fails with Java's `ensureValid()` text under both
    /// `check.crcs` settings. Before the fix `check.crcs=false` read the header
    /// past the batch — into the next batch or off the end of the buffer.
    #[test]
    fn test_batch_below_the_header_size_is_invalid_regardless_of_check_crcs() {
        for check_crcs in [false, true] {
            let (mut buf, second) = two_batches();
            // 30 + AbstractRecords::LOG_OVERHEAD = 42 bytes.
            put_i32(&mut buf, second + RecordBatch::LENGTH_OFFSET, 30);
            let err = fault_after_first_batch(buf, check_crcs);
            let cause = cause(&err);
            assert_eq!(
                "Record batch for partition test-0 at offset 2 is invalid, cause: Record batch is corrupt \
                 (the size 42 is smaller than the minimum allowed overhead 61)",
                cause.message(),
                "check.crcs={check_crcs}"
            );
            // Java's `maybeEnsureValid` throws a bare `KafkaException`.
            assert!(matches!(cause, Error::KafkaError(_)), "{cause:?}");
        }
    }

    /// D2 for the only batch: nothing is decoded first, so the first call fails.
    #[test]
    fn test_first_batch_below_the_header_size_is_invalid() {
        let mut batch = vec![0u8; 42];
        batch[..8].copy_from_slice(&7_i64.to_be_bytes());
        put_i32(&mut batch, RecordBatch::LENGTH_OFFSET, 30);
        batch[RecordBatch::MAGIC_OFFSET] = RecordBatch::MAGIC_VALUE_V2 as u8;
        let mut cf = new_completed_fetch(7, batch);
        let config = make_fetch_config(IsolationLevel::ReadUncommitted, false);
        let err = cf
            .fetch_records_now::<String, String>(&config, &StringDeserializer, &StringDeserializer, 10)
            .expect_err("a 42-byte batch has no v2 header");
        assert_eq!(SEEK_PAST_MESSAGE, err.message());
        assert_eq!(
            "Record batch for partition test-0 at offset 7 is invalid, cause: Record batch is corrupt \
             (the size 42 is smaller than the minimum allowed overhead 61)",
            cause(&err).message()
        );
    }

    /// D7: a v0 or v1 batch is refused by its magic, under both `check.crcs`
    /// settings, instead of being read as a v2 header.
    #[test]
    fn test_legacy_magic_in_a_later_batch_is_refused() {
        for magic in [RecordBatch::MAGIC_VALUE_V0, RecordBatch::MAGIC_VALUE_V1] {
            for check_crcs in [false, true] {
                let (mut buf, second) = two_batches();
                buf[second + RecordBatch::MAGIC_OFFSET] = magic as u8;
                let err = fault_after_first_batch(buf, check_crcs);
                assert_eq!(
                    format!(
                        "Record batch for partition test-0 at offset 2 is invalid, cause: Record batch magic v{magic} \
                         is not supported: this client reads only magic v2 record batches (message formats v0 and v1 \
                         were removed in Kafka 4.0 by KIP-724)"
                    ),
                    cause(&err).message(),
                    "magic={magic} check.crcs={check_crcs}"
                );
            }
        }
    }

    /// D7 wins over D2: a legacy batch small enough to fail the v2 size check
    /// is reported by its magic, not as a corrupt v2 batch.
    #[test]
    fn test_short_legacy_batch_is_refused_by_its_magic() {
        let (buf, second) = two_batches();
        let mut buf = buf[..second].to_vec();
        // A 34-byte v1 message: AbstractRecords::LOG_OVERHEAD plus a 22-byte record.
        let mut legacy = vec![0u8; 34];
        legacy[..8].copy_from_slice(&2_i64.to_be_bytes());
        put_i32(&mut legacy, RecordBatch::LENGTH_OFFSET, 22);
        legacy[RecordBatch::MAGIC_OFFSET] = RecordBatch::MAGIC_VALUE_V1 as u8;
        buf.extend_from_slice(&legacy);
        let err = fault_after_first_batch(buf, false);
        assert_eq!(
            "Record batch for partition test-0 at offset 2 is invalid, cause: Record batch magic v1 is not \
             supported: this client reads only magic v2 record batches (message formats v0 and v1 were removed in \
             Kafka 4.0 by KIP-724)",
            cause(&err).message()
        );
    }

    /// D3: a negative record count is rejected before the batch is installed,
    /// with Java's `DefaultRecordBatch.RecordIterator` constructor's text,
    /// unwrapped. It used to be installed as an empty batch.
    #[test]
    fn test_negative_record_count_in_a_later_batch_is_invalid() {
        for check_crcs in [false, true] {
            let (mut buf, second) = two_batches();
            put_i32(&mut buf, second + RecordBatch::RECORDS_COUNT_OFFSET, -1);
            if check_crcs {
                recompute_crc(&mut buf[second..]);
            }
            let err = fault_after_first_batch(buf, check_crcs);
            let cause = cause(&err);
            assert!(matches!(cause, Error::InvalidRecord(_)), "{cause:?}");
            assert_eq!("Found invalid record count -1 in magic v2 batch", cause.message());
        }
    }

    /// D3 in Java's order: an aborted batch is skipped under READ_COMMITTED
    /// before its iterator — and so its count check — is ever built
    /// (`CompletedFetch#nextFetchedRecord`), so a negative count there is not an error.
    #[test]
    fn test_negative_record_count_in_an_aborted_batch_is_skipped() {
        let aborted_pid = 42;
        let mut buf = batch_full(0, 2, RecordBatch::NO_PRODUCER_ID, false, false);
        let aborted_start = buf.len();
        buf.extend_from_slice(&batch_full(2, 2, aborted_pid, true, false));
        put_i32(&mut buf, aborted_start + RecordBatch::RECORDS_COUNT_OFFSET, -1);
        recompute_crc(&mut buf[aborted_start..]);
        buf.extend_from_slice(&batch_full(4, 2, RecordBatch::NO_PRODUCER_ID, false, false));

        let mut cf = reading_ahead(CompletedFetch::with_full(
            make_subscriptions(),
            Arc::new(BufferSupplier::create()),
            tp("test", 0),
            partition_data_with_aborted_txn(buf, aborted_pid, 2),
            test_aggregator(),
            0,
        ));
        let config = make_fetch_config(IsolationLevel::ReadCommitted, true);
        let records = cf
            .fetch_records_now::<String, String>(&config, &StringDeserializer, &StringDeserializer, 10)
            .expect("the aborted batch is skipped, not parsed");
        assert_eq!(vec![0, 1, 4, 5], records.iter().map(ConsumerRecord::offset).collect::<Vec<_>>());
    }

    /// D3 on the control-batch path: Java's `containsAbortMarker` builds the
    /// batch's iterator, whose `DefaultRecordBatch.RecordIterator`
    /// constructor rejects a negative count, so the
    /// count fails there under READ_COMMITTED.
    ///
    /// The control batch's producer id is in the aborted set, so that check is
    /// the only one that can raise the error. Were it missing,
    /// `contains_abort_marker` would answer `false` (the fixture's record has no
    /// key) and the next branch would skip the batch as aborted — where Java has
    /// already thrown — ending the fetch with no error. With no aborted
    /// transaction the batch would instead reach the install-point D3 check,
    /// whose identical message would hide a missing control-batch check.
    #[test]
    fn test_negative_record_count_in_a_control_batch_is_invalid() {
        const PRODUCER_ID: i64 = 1000;
        let mut buf = batch_full(0, 2, RecordBatch::NO_PRODUCER_ID, false, false);
        let control_start = buf.len();
        buf.extend_from_slice(&control_batch(2, 1, PRODUCER_ID));
        put_i32(&mut buf, control_start + RecordBatch::RECORDS_COUNT_OFFSET, -1);
        recompute_crc(&mut buf[control_start..]);

        let mut cf = reading_ahead(CompletedFetch::with_full(
            make_subscriptions(),
            Arc::new(BufferSupplier::create()),
            tp("test", 0),
            partition_data_with_aborted_txn(buf, PRODUCER_ID, 2),
            test_aggregator(),
            0,
        ));
        let config = make_fetch_config(IsolationLevel::ReadCommitted, true);
        let first = cf
            .fetch_records_now::<String, String>(&config, &StringDeserializer, &StringDeserializer, 10)
            .expect("the first batch's records are returned");
        assert_eq!(vec![0, 1], first.iter().map(ConsumerRecord::offset).collect::<Vec<_>>());
        let err = cf
            .fetch_records_now::<String, String>(&config, &StringDeserializer, &StringDeserializer, 10)
            .expect_err("the control batch's count is invalid");
        assert_eq!(SEEK_PAST_MESSAGE, err.message());
        let cause = cause(&err);
        assert!(matches!(cause, Error::InvalidRecord(_)), "{cause:?}");
        assert_eq!("Found invalid record count -1 in magic v2 batch", cause.message());
    }

    /// Marks a batch's header gzip-compressed and overwrites its records with
    /// bytes no gzip stream starts with, so inflating it must fail. The codec
    /// id sits in the low byte of the two-byte attributes field.
    fn garble_as_compressed(batch: &mut [u8]) {
        batch[RecordBatch::ATTRIBUTES_OFFSET + 1] |= CompressionType::Gzip.id();
        batch[RecordBatch::RECORD_BATCH_OVERHEAD..].fill(0xFF);
    }

    /// The count check comes before the records are inflated: a compressed
    /// batch whose count is negative *and* whose stream is garbage fails on the
    /// count, as in Java, where `RecordIterator`'s constructor runs before
    /// `StreamRecordIterator` reads anything through the decompression stream
    /// (`DefaultRecordBatch#compressedIterator`, the `DefaultRecordBatch.RecordIterator` constructor).
    /// The control case first
    /// shows the garbage alone is refused by the inflation, so the order is
    /// what the second case proves.
    #[test]
    fn test_negative_record_count_in_a_compressed_batch_is_refused_before_inflating() {
        for check_crcs in [false, true] {
            let (mut buf, second) = two_batches();
            garble_as_compressed(&mut buf[second..]);
            if check_crcs {
                recompute_crc(&mut buf[second..]);
            }
            let err = fault_after_first_batch(buf.clone(), check_crcs);
            assert!(
                cause(&err).message().contains("Failed to decompress record stream"),
                "{:?}",
                cause(&err)
            );

            put_i32(&mut buf, second + RecordBatch::RECORDS_COUNT_OFFSET, -1);
            if check_crcs {
                recompute_crc(&mut buf[second..]);
            }
            let err = fault_after_first_batch(buf, check_crcs);
            let cause = cause(&err);
            assert!(matches!(cause, Error::InvalidRecord(_)), "{cause:?}");
            assert_eq!("Found invalid record count -1 in magic v2 batch", cause.message());
        }
    }

    /// The READ_COMMITTED skip comes before the records are inflated too: an
    /// aborted compressed batch is dropped without its stream being read, as
    /// Java never builds an iterator for a batch it skips
    /// (`CompletedFetch#nextFetchedRecord`).
    #[test]
    fn test_aborted_compressed_batch_is_skipped_without_inflating() {
        let aborted_pid = 42;
        let mut buf = batch_full(0, 2, RecordBatch::NO_PRODUCER_ID, false, false);
        let aborted_start = buf.len();
        buf.extend_from_slice(&batch_full(2, 2, aborted_pid, true, false));
        garble_as_compressed(&mut buf[aborted_start..]);
        recompute_crc(&mut buf[aborted_start..]);
        buf.extend_from_slice(&batch_full(4, 2, RecordBatch::NO_PRODUCER_ID, false, false));

        let mut cf = reading_ahead(CompletedFetch::with_full(
            make_subscriptions(),
            Arc::new(BufferSupplier::create()),
            tp("test", 0),
            partition_data_with_aborted_txn(buf, aborted_pid, 2),
            test_aggregator(),
            0,
        ));
        let config = make_fetch_config(IsolationLevel::ReadCommitted, true);
        let records = cf
            .fetch_records_now::<String, String>(&config, &StringDeserializer, &StringDeserializer, 10)
            .expect("the aborted batch is skipped, not inflated");
        assert_eq!(vec![0, 1, 4, 5], records.iter().map(ConsumerRecord::offset).collect::<Vec<_>>());
        // Its decoding was started ahead of the cursor, as the first batch was
        // installed, and failed; skipping the batch gave it up unseen.
        assert_eq!(1, cf.decodes_started);
        assert_eq!(0, cf.decoded_ahead_batches);
    }

    /// How many buffers of `size` `pool` holds: they are taken out until one
    /// has to be allocated, and then given back.
    fn pooled_buffers(pool: &BufferSupplier, size: usize) -> usize {
        let mut held = Vec::new();
        loop {
            let guard = crate::AllocTrackingGuard::new();
            let buffer = pool.get(size);
            let allocated = crate::AllocTrackingGuard::count() > 0;
            drop(guard);
            if allocated {
                break;
            }
            held.push(buffer);
        }
        let count = held.len();
        for buffer in held {
            pool.release(buffer);
        }
        count
    }

    /// Waits until the decodings the fetch started ahead of its cursor, if
    /// any, have finished, so what they hold is settled.
    fn settle_decode_ahead(cf: &CompletedFetch) {
        for ahead in &cf.decode_ahead {
            block_on(ahead.pending.wait());
        }
    }

    /// A batch decoded ahead and read whole lets go of its stream, its
    /// decompressor and read buffer, as soon as it is read
    /// ([`RecordStream::read_ahead`]), so neither the batch the cursor has
    /// installed nor the one decoded ahead of it holds a read buffer, and the
    /// fetch's batches reuse one. A stream gives its read buffer back to the
    /// fetch's pool when it is let go of, so the pool shows what is held. The
    /// second batch fails either its checksum, before the cursor takes its
    /// decoding, or its first read; either way it holds no buffer once it has
    /// failed, and drain gives nothing more back.
    #[cfg(feature = "gzip")]
    #[test]
    fn test_compressed_batches_read_ahead_whole_hold_no_read_buffer() {
        let compression = Compression::gzip().build();
        let size = compression.decompression_output_size().expect("gzip has a buffer size");
        // (check.crcs, whether the second batch is re-signed after it is garbled,
        // the start of the failure's message).
        let cases = [
            (false, false, "Failed to decompress record stream: invalid gzip header"),
            (true, true, "Failed to decompress record stream: invalid gzip header"),
            (true, false, "Record is corrupt (stored crc = "),
        ];
        for (check_crcs, resign, failure) in cases {
            // The cursor installs the second batch's stream unless its
            // checksum is checked and fails.
            let installs = resign || !check_crcs;
            let mut buf = new_multi_batch_records(0, 2, 2, compression.clone());
            let length = RecordBatch::LENGTH_OFFSET;
            let second = AbstractRecords::LOG_OVERHEAD
                + i32::from_be_bytes(buf[length..length + 4].try_into().unwrap()) as usize;
            garble_as_compressed(&mut buf[second..]);
            if resign {
                recompute_crc(&mut buf[second..]);
            }
            let pool = Arc::new(BufferSupplier::create());
            let mut cf = new_completed_fetch_with_pool(0, buf, Arc::clone(&pool));
            let config = make_fetch_config(IsolationLevel::ReadUncommitted, check_crcs);

            // Exactly the first batch's two records, so the cursor stops at the
            // end of that batch without reading the second.
            let first = cf
                .fetch_records_now::<String, String>(&config, &StringDeserializer, &StringDeserializer, 2)
                .expect("the first batch's records are returned");
            assert_eq!(vec![0, 1], first.iter().map(ConsumerRecord::offset).collect::<Vec<_>>());
            settle_decode_ahead(&cf);
            assert_eq!(
                1,
                pooled_buffers(&pool, size),
                "neither the first batch's stream nor the second's decoding holds a buffer (check.crcs={check_crcs})"
            );

            let err = cf
                .fetch_records_now::<String, String>(&config, &StringDeserializer, &StringDeserializer, 10)
                .expect_err("the second batch fails");
            assert_eq!(SEEK_PAST_MESSAGE, err.message());
            let prefix = "Record batch for partition test-0 at offset 2 is invalid, cause: ";
            assert!(
                cause(&err).message().starts_with(&format!("{prefix}{failure}")),
                "{:?}",
                cause(&err)
            );
            assert_eq!(
                if installs { 2 } else { 1 },
                cf.decoded_ahead_batches,
                "the batches installed from their decoding"
            );
            assert_eq!(
                1,
                pooled_buffers(&pool, size),
                "no buffer is held once the second batch failed (check.crcs={check_crcs}, resign={resign})"
            );
            cf.drain();
            assert_eq!(
                1,
                pooled_buffers(&pool, size),
                "drain has nothing more to give back (check.crcs={check_crcs})"
            );
        }
    }

    /// The four codecs a compressed batch can use, those the build enables.
    fn codecs() -> Vec<Compression> {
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

    /// The enabled codecs the CPU pool decompresses: a consumer decodes their
    /// batches ahead (`cpu_pool::decompresses`).
    fn pooled_codecs() -> Vec<Compression> {
        codecs()
            .into_iter()
            .filter(|compression| cpu_pool::decompresses(compression.compression_type()))
            .collect()
    }

    /// The enabled codecs the CPU pool does not decompress: the cursor reads
    /// their batches, as without a pool.
    fn inline_codecs() -> Vec<Compression> {
        codecs()
            .into_iter()
            .filter(|compression| !cpu_pool::decompresses(compression.compression_type()))
            .collect()
    }

    /// Rebuilds the uncompressed `batch` around `records`, a records section of
    /// the test's choosing given in pieces, compressed with `compression`. Each
    /// piece is written to the codec with its own write, so a piece per record
    /// compresses the way a producer appending records one at a time does. The
    /// header is kept, apart from the codec in its attributes, its length and
    /// its CRC.
    fn compressed_batch_with_records(batch: &[u8], records: &[&[u8]], compression: &Compression) -> Vec<u8> {
        use std::io::Write;
        let mut out = batch[..RecordBatch::RECORD_BATCH_OVERHEAD].to_vec();
        let mut writer = compression
            .wrap_for_output(&mut out, RecordBatch::MAGIC_VALUE_V2)
            .expect("the codec opens");
        for piece in records {
            writer.write_all(piece).expect("the records compress");
        }
        writer.finish().expect("the stream closes");
        out[RecordBatch::ATTRIBUTES_OFFSET + 1] |= compression.compression_type().id();
        let length = (out.len() - AbstractRecords::LOG_OVERHEAD) as i32;
        put_i32(&mut out, RecordBatch::LENGTH_OFFSET, length);
        recompute_crc(&mut out);
        out
    }

    /// A compressed batch holding `count` records but declaring
    /// `declared_count`, with `cut` bytes dropped from the end of its records
    /// before they are compressed. Each record has a null key and the value
    /// `value-{offset}`, so its body is 13 bytes.
    fn compressed_batch(count: i32, declared_count: i32, cut: usize, compression: &Compression) -> Vec<u8> {
        let batch = batch_with_overridden_record_count(0, count, declared_count);
        let records = &batch[RecordBatch::RECORD_BATCH_OVERHEAD..batch.len() - cut];
        compressed_batch_with_records(&batch, &[records], compression)
    }

    /// The uncompressed `batch` compressed with `compression` a record at a
    /// time, as a producer compresses it.
    fn compressed_by_record(batch: &[u8], compression: &Compression) -> Vec<u8> {
        let mut records = &batch[RecordBatch::RECORD_BATCH_OVERHEAD..];
        let mut pieces = Vec::new();
        while !records.is_empty() {
            let (size, size_length) = ByteUtils::read_varint(records).expect("a record starts with its size");
            let (record, rest) = records.split_at(size_length + size as usize);
            pieces.push(record);
            records = rest;
        }
        compressed_batch_with_records(batch, &pieces, compression)
    }

    /// Fetches a single-batch payload twice under both `check.crcs` settings:
    /// the first call returns the records before the fault, as Java's
    /// `catch (KafkaException e)` does (`CompletedFetch#fetchRecords`), and the
    /// second raises the fault wrapped in the "seek past the record" message.
    /// Returns the offsets the first call returned and the fault.
    ///
    /// A compressed batch is read through the decoding the fetch started
    /// ahead of the cursor ([`ChunkDecode`]), so the fault is met by that
    /// read-ahead and reported where the cursor reaches it.
    fn records_then_fault(buf: &[u8], check_crcs: bool) -> (Vec<i64>, Error) {
        let codec = CompressionType::for_id(buf[RecordBatch::ATTRIBUTES_OFFSET + 1] & 0x07).unwrap();
        let decoded_ahead = cpu_pool::decompresses(codec);
        let mut cf = new_completed_fetch(0, buf.to_vec());
        let config = make_fetch_config(IsolationLevel::ReadUncommitted, check_crcs);
        let first = cf
            .fetch_records_now::<String, String>(&config, &StringDeserializer, &StringDeserializer, 10)
            .expect("the records before the fault are returned");
        assert_eq!(
            usize::from(decoded_ahead),
            cf.decoded_ahead_batches,
            "decoded ahead for {codec}"
        );
        let err = cf
            .fetch_records_now::<String, String>(&config, &StringDeserializer, &StringDeserializer, 10)
            .expect_err("the fault surfaces on the next call");
        assert_eq!(SEEK_PAST_MESSAGE, err.message());
        assert!(err.is_kafka_error(), "{err:?}");
        let fault = cause(&err).clone();
        (first.iter().map(ConsumerRecord::offset).collect(), fault)
    }

    /// A compressed batch whose records end before its declared count fails
    /// with the premature-EOF text the uncompressed path uses, after its
    /// records are returned.
    #[test]
    fn test_compressed_batch_ending_before_its_declared_count_is_premature_eof() {
        for compression in codecs() {
            for check_crcs in [false, true] {
                let buf = compressed_batch(2, 3, 0, &compression);
                let (offsets, fault) = records_then_fault(&buf, check_crcs);
                assert_eq!(vec![0, 1], offsets, "{compression:?}");
                assert!(matches!(fault, Error::InvalidRecord(_)), "{fault:?}");
                assert_eq!(
                    "Incorrect declared batch size for partition test-0, premature EOF reached \
                     (declared record count exceeds the records present in the batch)",
                    fault.message(),
                    "{compression:?} check.crcs={check_crcs}"
                );
            }
        }
    }

    /// A compressed batch whose records end inside a record fails at that
    /// record, with the text of Java's stream reader for a record the stream
    /// ends inside of (`DefaultRecord#readFrom(InputStream,long,long,int,Long,int)`).
    #[test]
    fn test_compressed_batch_ending_inside_a_record_is_invalid() {
        for compression in codecs() {
            for check_crcs in [false, true] {
                let buf = compressed_batch(2, 2, 3, &compression);
                let (offsets, fault) = records_then_fault(&buf, check_crcs);
                assert_eq!(vec![0], offsets, "{compression:?}");
                assert!(matches!(fault, Error::InvalidRecord(_)), "{fault:?}");
                assert_eq!(
                    "Record batch for partition test-0 at offset 0 is invalid, cause: Invalid record size: \
                     expected 13 bytes in record payload, but the record payload reached EOF.",
                    fault.message(),
                    "{compression:?} check.crcs={check_crcs}"
                );
            }
        }
    }

    /// A batch whose records end inside a record's size fails with the
    /// premature-EOF text, compressed or not, after the records before it are
    /// returned: Java's buffer and stream readers both report it this way
    /// (`DefaultRecordBatch#uncompressedIterator`, `DefaultRecordBatch.StreamRecordIterator#readNext`).
    #[test]
    fn test_batch_ending_inside_a_record_size_is_premature_eof() {
        // One whole record, then the first byte of a second record's size.
        let batch = batch_with_overridden_record_count(0, 1, 2);
        let records = [&batch[RecordBatch::RECORD_BATCH_OVERHEAD..], &[0x80][..]];
        let mut uncompressed = [&batch[..], &[0x80][..]].concat();
        let length = (uncompressed.len() - AbstractRecords::LOG_OVERHEAD) as i32;
        put_i32(&mut uncompressed, RecordBatch::LENGTH_OFFSET, length);
        recompute_crc(&mut uncompressed);
        let mut cases = vec![("none".to_string(), uncompressed)];
        for compression in codecs() {
            cases.push((
                format!("{compression:?}"),
                compressed_batch_with_records(&batch, &records, &compression),
            ));
        }
        for (compression, buf) in &cases {
            for check_crcs in [false, true] {
                let (offsets, fault) = records_then_fault(buf, check_crcs);
                assert_eq!(vec![0], offsets, "{compression}");
                assert!(matches!(fault, Error::InvalidRecord(_)), "{fault:?}");
                assert_eq!(
                    "Incorrect declared batch size for partition test-0, premature EOF reached \
                     (declared record count exceeds the records present in the batch)",
                    fault.message(),
                    "{compression} check.crcs={check_crcs}"
                );
            }
        }
    }

    /// A compressed batch's record declaring a body bigger than
    /// `SOFT_MAX_ARRAY_LENGTH` is refused before its body is read, with the
    /// text of Java's stream reader (`DefaultRecord#readFrom(InputStream,long,long,int,Long,int)`), after the
    /// records before it are returned. A body of exactly that size is read, so
    /// it fails where the stream ends.
    #[test]
    fn test_compressed_record_above_the_maximum_size_is_invalid() {
        let max = AbstractRecords::SOFT_MAX_ARRAY_LENGTH;
        let too_big =
            |size: i32| format!("Invalid record size: {size} exceeds the configured maximum record size of {max}.");
        let cases = [
            (max + 1, too_big(max + 1)),
            (i32::MAX, too_big(i32::MAX)),
            (
                max,
                format!(
                    "Invalid record size: expected {max} bytes in record payload, but the record payload reached EOF."
                ),
            ),
        ];
        let batch = batch_with_overridden_record_count(0, 1, 2);
        for (size, cause) in &cases {
            // One whole record, then a second record's size and a few bytes of
            // its body.
            let mut second = Vec::new();
            ByteUtils::write_varint(*size, &mut second).expect("the size is written");
            second.extend_from_slice(b"body");
            let records = [&batch[RecordBatch::RECORD_BATCH_OVERHEAD..], &second[..]];
            for compression in codecs() {
                let buf = compressed_batch_with_records(&batch, &records, &compression);
                for check_crcs in [false, true] {
                    let (offsets, fault) = records_then_fault(&buf, check_crcs);
                    assert_eq!(vec![0], offsets, "{compression:?}");
                    assert!(matches!(fault, Error::InvalidRecord(_)), "{fault:?}");
                    assert_eq!(
                        format!("Record batch for partition test-0 at offset 0 is invalid, cause: {cause}"),
                        fault.message(),
                        "{compression:?} size={size} check.crcs={check_crcs}"
                    );
                }
            }
        }
    }

    /// A compressed batch's record whose size is negative, too long or zero
    /// fails with the text of Java's stream reader, after the records before
    /// it are returned. A negative size is refused before the body is read
    /// (`DefaultRecord#readFrom(InputStream,long,long,int,Long,int)`), the five-byte `i32::MIN` too. A size
    /// whose fifth byte is not its last is a premature EOF: the stream reader
    /// takes the end of the stream for a continuation byte, so it cannot tell
    /// the two apart (`DefaultRecordBatch.StreamRecordIterator#readNext`). A body of no bytes
    /// has no attributes byte to read (`DefaultRecord#readFrom(ByteBuffer,int,long,long,int,Long)`).
    #[test]
    fn test_compressed_record_with_a_negative_too_long_or_zero_size_is_invalid() {
        let invalid = |cause: &str| format!("Record batch for partition test-0 at offset 0 is invalid, cause: {cause}");
        let varint = |size: i32| {
            let mut field = Vec::new();
            ByteUtils::write_varint(size, &mut field).expect("the size is written");
            field
        };
        // (the second record's size field, its fault)
        let cases = [
            (varint(-1), invalid("Invalid record size: -1 is negative.")),
            (varint(i32::MIN), invalid("Invalid record size: -2147483648 is negative.")),
            (
                vec![0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0x01],
                "Incorrect declared batch size for partition test-0, premature EOF reached \
                 (declared record count exceeds the records present in the batch)"
                    .to_string(),
            ),
            (varint(0), invalid("Found invalid record structure")),
        ];
        let batch = batch_with_overridden_record_count(0, 1, 2);
        for (size, cause) in &cases {
            // One whole record, then a second record's size and a few bytes
            // after it.
            let second = [&size[..], b"body"].concat();
            let records = [&batch[RecordBatch::RECORD_BATCH_OVERHEAD..], &second[..]];
            for compression in codecs() {
                let buf = compressed_batch_with_records(&batch, &records, &compression);
                for check_crcs in [false, true] {
                    let (offsets, fault) = records_then_fault(&buf, check_crcs);
                    assert_eq!(vec![0], offsets, "{compression:?} size {size:02X?}");
                    assert!(matches!(fault, Error::InvalidRecord(_)), "{fault:?}");
                    assert_eq!(
                        *cause,
                        fault.message(),
                        "{compression:?} size {size:02X?} check.crcs={check_crcs}"
                    );
                }
            }
        }
    }

    /// A compressed batch holding more records than it declares fails with the
    /// records-remaining text the uncompressed path uses, as its last declared
    /// record is read: that record is withheld and the ones before it are
    /// returned, as Java's `RecordIterator.next()` throws instead of returning
    /// it (`DefaultRecordBatch.RecordIterator#next`).
    #[test]
    fn test_compressed_batch_holding_more_records_than_declared_is_invalid() {
        for compression in codecs() {
            for check_crcs in [false, true] {
                let buf = compressed_batch(3, 2, 0, &compression);
                let (offsets, fault) = records_then_fault(&buf, check_crcs);
                assert_eq!(vec![0], offsets, "{compression:?}");
                assert!(matches!(fault, Error::InvalidRecord(_)), "{fault:?}");
                assert_eq!(
                    "Incorrect declared batch size for partition test-0, records still remaining in batch \
                     (declared record count is fewer than the records present)",
                    fault.message(),
                    "{compression:?} check.crcs={check_crcs}"
                );
            }
        }
    }

    /// A compressed batch whose stream cannot be decompressed fails with the
    /// codec's own text, before any record is returned.
    #[cfg(feature = "gzip")]
    #[test]
    fn test_compressed_batch_that_fails_to_decompress_is_invalid() {
        for read_ahead in [true, false] {
            for check_crcs in [false, true] {
                let mut buf = batch_full(0, 2, RecordBatch::NO_PRODUCER_ID, false, false);
                garble_as_compressed(&mut buf);
                recompute_crc(&mut buf);
                let mut cf = fetch_on_path(read_ahead, 0, buf);
                let config = make_fetch_config(IsolationLevel::ReadUncommitted, check_crcs);
                let err = cf
                    .fetch_records_now::<String, String>(&config, &StringDeserializer, &StringDeserializer, 10)
                    .expect_err("the stream is not gzip");
                assert_eq!(SEEK_PAST_MESSAGE, err.message());
                let cause = cause(&err);
                assert!(matches!(cause, Error::KafkaError(_)), "{cause:?}");
                assert_eq!(
                    "Record batch for partition test-0 at offset 0 is invalid, cause: Failed to decompress record \
                 stream: invalid gzip header",
                    cause.message(),
                    "check.crcs={check_crcs}"
                );
            }
        }
    }

    /// A compressed stream cut off partway returns the records decompressed
    /// before the cut, and the codec's failure comes on the next call: Java
    /// returns the records in hand (`CompletedFetch#fetchRecords`) and reports
    /// the failure as `KafkaException("Failed to decompress record stream", e)`
    /// (`DefaultRecordBatch.StreamRecordIterator#readNext`). The record counts and the text after
    /// `stream: ` come from the codec libraries — gzip decodes up to the cut,
    /// the others only whole blocks — so a new version of one may change them.
    #[test]
    fn test_compressed_batch_cut_off_partway_returns_its_records_then_fails() {
        const VALUE_SIZE: usize = 1000;
        let batch = batch_of_values(300, VALUE_SIZE);
        // (codec, records before the cut, the codec's failure).
        let cases = [
            (Compression::gzip().build(), 141, "unexpected end of file"),
            (Compression::snappy().build(), 129, "failed to fill whole buffer"),
            (Compression::lz4().build(), 129, "failed to fill whole buffer"),
            (Compression::zstd().build(), 129, "incomplete frame"),
        ];
        for (compression, count, failure) in cases
            .into_iter()
            .filter(|(compression, ..)| Compression::is_enabled(compression.compression_type()))
        {
            // The first half of the compressed records, re-framed and re-signed
            // so the cut is the only fault.
            let whole = compressed_by_record(&batch, &compression);
            let records_length = whole.len() - RecordBatch::RECORD_BATCH_OVERHEAD;
            let mut buf = whole[..RecordBatch::RECORD_BATCH_OVERHEAD + records_length / 2].to_vec();
            let length = (buf.len() - AbstractRecords::LOG_OVERHEAD) as i32;
            put_i32(&mut buf, RecordBatch::LENGTH_OFFSET, length);
            recompute_crc(&mut buf);
            for check_crcs in [false, true] {
                let mut cf = new_completed_fetch(0, buf.clone());
                let config = make_fetch_config(IsolationLevel::ReadUncommitted, check_crcs);
                let first = cf
                    .fetch_records_now::<usize, usize>(&config, &LenDeserializer, &LenDeserializer, 1000)
                    .expect("the records before the cut are returned");
                assert_eq!(
                    (0..count).map(|n| (n, VALUE_SIZE)).collect::<Vec<_>>(),
                    first
                        .iter()
                        .map(|r| (r.offset(), *r.value().expect("a value")))
                        .collect::<Vec<_>>(),
                    "{compression:?} check.crcs={check_crcs}"
                );
                let err = cf
                    .fetch_records_now::<usize, usize>(&config, &LenDeserializer, &LenDeserializer, 1000)
                    .expect_err("the cut surfaces on the next call");
                assert_eq!(SEEK_PAST_MESSAGE, err.message());
                let cause = cause(&err);
                assert!(matches!(cause, Error::KafkaError(_)), "{cause:?}");
                assert_eq!(
                    format!(
                        "Record batch for partition test-0 at offset 0 is invalid, cause: Failed to decompress \
                         record stream: {failure}"
                    ),
                    cause.message(),
                    "{compression:?} check.crcs={check_crcs}"
                );
            }
        }
    }

    /// An uncompressed batch of `count` records from offset 0, with null keys
    /// and `value_size`-byte text values (`value-{offset} ` repeated).
    fn batch_of_values(count: i32, value_size: usize) -> Vec<u8> {
        let values: Vec<Vec<u8>> = (0..i64::from(count)).map(|offset| text_value(offset, value_size)).collect();
        batch_of(&values)
    }

    /// A `size`-byte text value: `value-{offset} ` repeated. Text compresses
    /// well, this ten times and more.
    fn text_value(offset: i64, size: usize) -> Vec<u8> {
        format!("value-{offset} ").bytes().cycle().take(size).collect()
    }

    /// An uncompressed batch of `values` from offset 0, with null keys.
    fn batch_of(values: &[Vec<u8>]) -> Vec<u8> {
        let mut builder = MemoryRecords::builder_with_initial_capacity_magic(
            values.iter().map(|value| value.len() + 16).sum(),
            RecordBatch::MAGIC_VALUE_V2,
            Compression::none().build(),
            TimestampType::CreateTime,
            0,
        );
        for (offset, value) in (0..).zip(values) {
            builder.append_with_offset_bytes(offset, 0, None, Some(value));
        }
        builder.build().buffer().to_vec()
    }

    /// Fetches until a call returns nothing, `max_records` at a time, and
    /// returns the offset and value length of every record, in order.
    /// A fetch of `records` read through the path `read_ahead` names, its
    /// path asserted when it is dropped: its compressed batches decoded ahead
    /// on the pool ([`new_completed_fetch`], whose cursor waits for each
    /// decoding), or read by the cursor alone, as a fetch with no budget reads
    /// them, and as the cursor reads a decoding it claims.
    fn fetch_on_path(read_ahead: bool, fetch_offset: i64, records: Vec<u8>) -> OnPath {
        let cf = if read_ahead {
            new_completed_fetch(fetch_offset, records)
        } else {
            new_completed_fetch_reading_inline(fetch_offset, records, Arc::new(BufferSupplier::create()))
        };
        OnPath { cf, read_ahead }
    }

    /// A fetch of [`fetch_on_path`], which asserts, when dropped, that its
    /// compressed batches took the path it was made for: at least one
    /// installed as the pool decoded it, when one was decoded ahead, and none
    /// claimed, or none decoded ahead at all.
    struct OnPath {
        cf: CompletedFetch,
        read_ahead: bool,
    }

    impl std::ops::Deref for OnPath {
        type Target = CompletedFetch;

        fn deref(&self) -> &CompletedFetch {
            &self.cf
        }
    }

    impl std::ops::DerefMut for OnPath {
        fn deref_mut(&mut self) -> &mut CompletedFetch {
            &mut self.cf
        }
    }

    impl Drop for OnPath {
        fn drop(&mut self) {
            if std::thread::panicking() {
                return;
            }
            let cf = &self.cf;
            if self.read_ahead {
                // An uncompressed fetch decodes nothing ahead on either path.
                assert!(
                    cf.decodes_started == 0 || cf.decoded_ahead_batches > 0,
                    "a batch was decoded ahead by the pool"
                );
                assert_eq!(0, cf.decodes_claimed, "no decoding was claimed by the cursor");
            } else {
                assert_eq!(
                    (0, 0, 0),
                    (cf.decodes_started, cf.decoded_ahead_batches, cf.decodes_claimed),
                    "every batch was read by the cursor"
                );
            }
        }
    }

    /// [`fetch_all_lengths`], each decoding ahead finished before the cursor
    /// reaches it, so the cursor claims none (`ChunkDecode::claim_unless_running`).
    fn fetch_all_lengths_settled(cf: &mut CompletedFetch, max_records: i32) -> Vec<(i64, usize)> {
        let config = make_fetch_config(IsolationLevel::ReadUncommitted, true);
        let mut out = Vec::new();
        loop {
            settle_decode_ahead(cf);
            let records = cf
                .fetch_records_now::<usize, usize>(&config, &LenDeserializer, &LenDeserializer, max_records)
                .expect("the records are valid");
            if records.is_empty() {
                return out;
            }
            out.extend(records.iter().map(|r| (r.offset(), *r.value().expect("a value"))));
        }
    }

    fn fetch_all_lengths(cf: &mut CompletedFetch, max_records: i32) -> Vec<(i64, usize)> {
        let config = make_fetch_config(IsolationLevel::ReadUncommitted, true);
        let mut out = Vec::new();
        loop {
            let records = cf
                .fetch_records_now::<usize, usize>(&config, &LenDeserializer, &LenDeserializer, max_records)
                .expect("the records are valid");
            if records.is_empty() {
                return out;
            }
            out.extend(records.iter().map(|r| (r.offset(), *r.value().expect("a value"))));
        }
    }

    /// A compressed batch is read across polls: a poll asking for fewer records
    /// than the batch holds leaves the stream where it stopped, and the next
    /// poll carries on from there and into the next batch.
    #[test]
    fn test_compressed_batches_are_read_across_polls() {
        for read_ahead in [true, false] {
            for compression in codecs() {
                let buf = new_multi_batch_records(0, 3, 5, compression.clone());
                let mut cf = fetch_on_path(read_ahead, 0, buf);
                let config = make_fetch_config(IsolationLevel::ReadUncommitted, true);
                let mut read = Vec::new();
                loop {
                    let records = cf
                        .fetch_records_now::<String, String>(&config, &StringDeserializer, &StringDeserializer, 4)
                        .expect("the batches are valid");
                    if records.is_empty() {
                        break;
                    }
                    assert!(records.len() <= 4, "{compression:?}");
                    read.extend(records);
                }
                assert_eq!(
                    (0..15).collect::<Vec<i64>>(),
                    read.iter().map(ConsumerRecord::offset).collect::<Vec<_>>()
                );
                for record in &read {
                    let n = record.offset();
                    assert_eq!(Some(&format!("key-{n}")), record.key(), "{compression:?}");
                    assert_eq!(Some(&format!("value-{n}")), record.value(), "{compression:?}");
                }

                // Values of a kilobyte, so records also span the read buffer's refills.
                let buf = compressed_by_record(&batch_of_values(300, 1000), &compression);
                let mut cf = fetch_on_path(read_ahead, 0, buf);
                let read = fetch_all_lengths(&mut cf, 7);
                assert_eq!((0..300).map(|n| (n, 1000)).collect::<Vec<_>>(), read, "{compression:?}");
            }
        }
    }

    /// A record read partly from the stream's read buffer and partly past it
    /// keeps its bytes. Records of a kilobyte straddle a refill of snappy's and
    /// lz4's 2 KiB buffer about every other record and of gzip's and zstd's
    /// 16 KiB buffer about every sixteenth
    /// ([`Compression::decompression_output_size`]), as a record's size divides
    /// neither. The values are read with `BytesDeserializer`, as the C and
    /// Python bindings read them, which hands each one out as a slice of its
    /// buffer (§27), and are compared byte for byte once every poll is done, so
    /// a buffer changed after its record was handed out would show too.
    #[test]
    fn test_compressed_records_crossing_read_buffer_refills_keep_their_bytes() {
        for read_ahead in [true, false] {
            const RECORD_COUNT: i32 = 300;
            const VALUE_SIZE: usize = 1000;
            let batch = batch_of_values(RECORD_COUNT, VALUE_SIZE);
            let (size, size_length) = ByteUtils::read_varint(&batch[RecordBatch::RECORD_BATCH_OVERHEAD..])
                .expect("a record starts with its size");
            let record_size = size_length + size as usize;
            for compression in codecs() {
                let buffer_size = compression.decompression_output_size().expect("a codec has a buffer size");
                assert!(
                    record_size < buffer_size,
                    "{compression:?}: a record is read through the buffer"
                );
                assert_ne!(
                    0,
                    buffer_size % record_size,
                    "{compression:?}: the records would end at every refill"
                );
            }

            let deserializer = crate::common::serialization::BytesDeserializer::new();
            let config = make_fetch_config(IsolationLevel::ReadUncommitted, true);
            for compression in codecs() {
                let mut cf = fetch_on_path(read_ahead, 0, compressed_by_record(&batch, &compression));
                let mut read = Vec::new();
                loop {
                    let records = cf
                        .fetch_records_now::<bytes::Bytes, bytes::Bytes>(&config, &deserializer, &deserializer, 7)
                        .expect("the records are valid");
                    if records.is_empty() {
                        break;
                    }
                    read.extend(records);
                }
                assert_eq!(RECORD_COUNT as usize, read.len(), "{compression:?}");
                for (offset, record) in (0..).zip(&read) {
                    let expected: Vec<u8> = format!("value-{offset} ").bytes().cycle().take(VALUE_SIZE).collect();
                    assert_eq!(offset, record.offset(), "{compression:?}");
                    assert_eq!(None, record.key(), "{compression:?}");
                    assert_eq!(
                        Some(&expected[..]),
                        record.value().map(|v| &v[..]),
                        "{compression:?} offset {offset}"
                    );
                }
            }
        }
    }

    /// A fetch from the middle of a compressed batch skips the records below
    /// the fetch offset, reading each off the stream and dropping it, as Java
    /// skips them (`CompletedFetch#nextFetchedRecord`). Brokers return whole
    /// batches, so this is the usual case.
    #[test]
    fn test_compressed_batch_fetched_from_its_middle_skips_the_records_before() {
        for read_ahead in [true, false] {
            for compression in codecs() {
                let mut cf = fetch_on_path(read_ahead, 6, new_multi_batch_records(0, 1, 10, compression.clone()));
                let config = make_fetch_config(IsolationLevel::ReadUncommitted, true);
                let records = cf
                    .fetch_records_now::<String, String>(&config, &StringDeserializer, &StringDeserializer, 10)
                    .expect("the batch is valid");
                assert_eq!(
                    vec![6, 7, 8, 9],
                    records.iter().map(ConsumerRecord::offset).collect::<Vec<_>>(),
                    "{compression:?}"
                );
                for record in &records {
                    let n = record.offset();
                    assert_eq!(Some(&format!("key-{n}")), record.key(), "{compression:?}");
                    assert_eq!(Some(&format!("value-{n}")), record.value(), "{compression:?}");
                }
                assert_eq!(10, cf.next_fetch_offset(), "{compression:?}");
            }
        }
    }

    /// A value deserializer that fails on the `value-{offset}` record at
    /// `offset` while `failing` is set, and decodes every other record.
    struct FailWhileSet {
        offset: i64,
        failing: std::sync::atomic::AtomicBool,
    }
    impl Deserializer<String> for FailWhileSet {
        async fn deserialize(&self, topic: &str, data: &[u8]) -> Result<String, Error> {
            if self.failing.load(std::sync::atomic::Ordering::SeqCst)
                && MaybeFailingDeserializer::parse_offset(data, "value-") == Some(self.offset)
            {
                return Err(Error::serialization("simulated failure"));
            }
            Deserializer::deserialize(&StringDeserializer, topic, data).await
        }
    }

    /// A record of a compressed batch whose deserializer fails stays where it
    /// is across polls: the next poll reads it again from the stream's buffer,
    /// and once the deserializer succeeds the poll carries on from there. Java
    /// re-deserializes the last record "so the user can retry after fixing
    /// whatever state they like" (`CompletedFetch#fetchRecords`).
    #[test]
    fn test_failed_record_of_a_compressed_batch_is_read_again_on_the_next_poll() {
        for read_ahead in [true, false] {
            fn offsets(records: &[ConsumerRecord<String, String>]) -> Vec<i64> {
                records.iter().map(ConsumerRecord::offset).collect()
            }
            for compression in codecs() {
                let mut cf = fetch_on_path(read_ahead, 0, new_multi_batch_records(0, 1, 5, compression.clone()));
                let config = make_fetch_config(IsolationLevel::ReadUncommitted, true);
                let value_de = FailWhileSet { offset: 2, failing: std::sync::atomic::AtomicBool::new(true) };

                let first = cf
                    .fetch_records_now::<String, String>(&config, &StringDeserializer, &value_de, 10)
                    .expect("the records before the failing one are returned");
                assert_eq!(vec![0, 1], offsets(&first), "{compression:?}");
                let err = cf
                    .fetch_records_now::<String, String>(&config, &StringDeserializer, &value_de, 10)
                    .expect_err("the failing record fails again");
                assert_eq!(
                    "Error deserializing VALUE for partition test-0 at offset 2. \
                 If needed, please seek past the record to continue consumption.",
                    err.message(),
                    "{compression:?}"
                );
                let Error::RecordDeserialization(rde) = &err else {
                    panic!("expected Error::RecordDeserialization, got: {err:?}");
                };
                assert_eq!(2, rde.offset(), "{compression:?}");
                assert_eq!(Some(&b"value-2"[..]), rde.value_buffer(), "{compression:?}");

                value_de.failing.store(false, std::sync::atomic::Ordering::SeqCst);
                let rest = cf
                    .fetch_records_now::<String, String>(&config, &StringDeserializer, &value_de, 10)
                    .expect("the record is read again and decodes");
                assert_eq!(vec![2, 3, 4], offsets(&rest), "{compression:?}");
                assert_eq!(Some(&"value-2".to_string()), rest[0].value(), "{compression:?}");
            }
        }
    }

    /// A record bigger than [`MAX_RECORD_PREALLOCATION`] is read whole: its
    /// buffer grows to the record as its bytes are decompressed.
    #[test]
    fn test_compressed_record_bigger_than_the_preallocation_is_read_whole() {
        for read_ahead in [true, false] {
            const BIG: usize = 3 * MAX_RECORD_PREALLOCATION + 17;
            for compression in codecs() {
                let mut builder = MemoryRecords::builder_with_initial_capacity_magic(
                    BIG + 512,
                    RecordBatch::MAGIC_VALUE_V2,
                    Compression::none().build(),
                    TimestampType::CreateTime,
                    0,
                );
                for (offset, size) in [(0, 10), (1, BIG), (2, 10)] {
                    let value: Vec<u8> = b"value ".iter().copied().cycle().take(size).collect();
                    builder.append_with_offset_bytes(offset, 0, None, Some(&value));
                }
                let buf = compressed_by_record(builder.build().buffer(), &compression);
                let mut cf = fetch_on_path(read_ahead, 0, buf);
                assert_eq!(
                    vec![(0, 10), (1, BIG), (2, 10)],
                    fetch_all_lengths(&mut cf, 10),
                    "{compression:?}"
                );
            }
        }
    }

    /// A record bigger than [`MAX_RECORD_PREALLOCATION`] that the cursor reads
    /// itself, its fetch having no decode slot, ends up in a buffer of exactly
    /// its size: the buffer doubles as the record's bytes arrive and the last
    /// step stops at the record's size ([`RecordStream::read_record`]), so the
    /// record keeps its own size allocated, not up to twice it. The
    /// value is a byte past a power of two, where doubling overshoots most: a
    /// `Vec` grown by `read_to_end` kept 2 MiB for it. The record is read with
    /// `BytesDeserializer`, which keeps its buffer alive with the buffer's whole
    /// capacity, and what it keeps is measured once the fetch has dropped the
    /// stream, so the codec's own buffers, which it frees, are not in the
    /// figure (lz4 reads through block buffers of the frame's block size, 4 MiB
    /// for a frame written in one piece). Nor is the stream's read buffer: the
    /// fetch's pool keeps nothing, so the buffer is freed with the stream
    /// rather than kept for the fetch's next batch.
    #[test]
    fn test_compressed_record_bigger_than_the_preallocation_keeps_a_buffer_of_its_size() {
        const VALUE_SIZE: usize = 1024 * 1024 + 1;
        // The record's bytes around its value: its size field, attributes,
        // deltas, key length and header count.
        const RECORD_OVERHEAD: usize = 64;
        // The records vector and the record itself.
        const BOOKKEEPING: usize = 4096;
        let batch = batch_of_values(1, VALUE_SIZE);
        let deserializer = crate::common::serialization::BytesDeserializer::new();
        let config = make_fetch_config(IsolationLevel::ReadUncommitted, true);
        for compression in codecs() {
            let mut cf =
                new_completed_fetch_reading_inline(0, compressed_by_record(&batch, &compression), no_caching());
            cf.ensure_cursor();
            let (records, kept) = {
                let _guard = crate::AllocTrackingGuard::new();
                let records = cf
                    .fetch_records_now::<bytes::Bytes, bytes::Bytes>(&config, &deserializer, &deserializer, 10)
                    .expect("the batch is valid");
                (records, crate::AllocTrackingGuard::net_bytes())
            };
            assert_eq!(0, cf.decoded_ahead_batches, "{compression:?}: the cursor read the batch itself");
            assert_eq!(1, records.len(), "{compression:?}");
            assert_eq!(Some(VALUE_SIZE), records[0].value().map(bytes::Bytes::len), "{compression:?}");
            assert!(
                (VALUE_SIZE..=VALUE_SIZE + RECORD_OVERHEAD + BOOKKEEPING).contains(&usize::try_from(kept).unwrap()),
                "{compression:?}: the record keeps {kept} bytes allocated for its {VALUE_SIZE}"
            );
            eprintln!("{compression:?}: {kept} bytes kept for a record of {VALUE_SIZE}");
        }
    }

    /// A compressed record's size is trusted no further than the bytes behind
    /// it, under every codec. A record declaring the most Java allows,
    /// `SOFT_MAX_ARRAY_LENGTH`, with four bytes of body fails where the stream
    /// ends, having been given no more room than [`MAX_RECORD_PREALLOCATION`];
    /// Java allocates the declared size at once (`DefaultRecord#readFrom(InputStream,long,long,int,Long,int)`). One
    /// declaring a byte more is refused with a mebibyte of body behind it and
    /// nothing allocated for the body, as Java refuses it before allocating
    /// (`DefaultRecord#readFrom(InputStream,long,long,int,Long,int)`). The largest allocation of each fetch is
    /// measured against that of the same batch whose second record declares
    /// 100 bytes and has four, so the codec's own buffers, which can be bigger
    /// than `MAX_RECORD_PREALLOCATION` (lz4 decodes into a buffer the size of
    /// the frame's blocks, up to 4 MiB), are not counted against the record.
    #[test]
    fn test_compressed_record_size_is_trusted_no_further_than_its_bytes() {
        for read_ahead in [true, false] {
            let max = AbstractRecords::SOFT_MAX_ARRAY_LENGTH;
            let batch = batch_with_overridden_record_count(0, 1, 2);
            let config = make_fetch_config(IsolationLevel::ReadUncommitted, true);
            // A record's size field followed by `body`.
            let record = |size: i32, body: &[u8]| {
                let mut record = Vec::new();
                ByteUtils::write_varint(size, &mut record).expect("the size is written");
                record.extend_from_slice(body);
                record
            };
            // The batch's whole first record, then `second`, fetched: the fault
            // and the largest allocation of the fetch.
            let fetch = |second: &[u8], compression: &Compression| {
                let records = [&batch[RecordBatch::RECORD_BATCH_OVERHEAD..], second];
                let mut cf = fetch_on_path(read_ahead, 0, compressed_batch_with_records(&batch, &records, compression));
                let _guard = crate::AllocTrackingGuard::new();
                let first = cf
                    .fetch_records_now::<String, String>(&config, &StringDeserializer, &StringDeserializer, 10)
                    .expect("the first record is returned");
                assert_eq!(1, first.len(), "{compression:?}");
                let err = cf
                    .fetch_records_now::<String, String>(&config, &StringDeserializer, &StringDeserializer, 10)
                    .expect_err("the second record fails");
                (cause(&err).message().to_string(), crate::AllocTrackingGuard::max_allocation())
            };
            let invalid =
                |cause: String| format!("Record batch for partition test-0 at offset 0 is invalid, cause: {cause}");
            let ends_early = |size: i32| {
                invalid(format!(
                    "Invalid record size: expected {size} bytes in record payload, but the record payload reached EOF."
                ))
            };
            let cases = [
                (record(max, b"body"), ends_early(max)),
                (
                    record(max + 1, &text_value(1, 1024 * 1024)),
                    invalid(format!(
                        "Invalid record size: {} exceeds the configured maximum record size of {max}.",
                        max + 1
                    )),
                ),
            ];
            for compression in codecs() {
                let (fault, codec_largest) = fetch(&record(100, b"body"), &compression);
                assert_eq!(ends_early(100), fault, "{compression:?}");
                for (second, cause) in &cases {
                    let (fault, largest) = fetch(second, &compression);
                    assert_eq!(*cause, fault, "{compression:?}");
                    assert!(
                        largest <= codec_largest.max(MAX_RECORD_PREALLOCATION),
                        "{compression:?}: the largest allocation was {largest} bytes, against {codec_largest} for a record \
                     declaring 100 bytes ({fault})"
                    );
                    eprintln!(
                        "{compression:?}: largest allocation {largest} bytes, {codec_largest} for 100 bytes ({fault})"
                    );
                }
            }
        }
    }

    /// A compressed record's buffer is let go of as soon as the record is
    /// consumed, under every codec, rather than when the next record is read,
    /// so two records are not held at once.
    #[test]
    fn test_consumed_record_is_let_go_of_before_the_next_is_read() {
        const VALUE_SIZE: usize = 256 * 1024;
        let batch = batch_of_values(2, VALUE_SIZE);
        for compression in codecs() {
            let records = bytes::Bytes::from(compressed_by_record(&batch, &compression))
                .slice(RecordBatch::RECORD_BATCH_OVERHEAD..);
            let mut stream = RecordStream::open(
                records,
                compression.compression_type(),
                RecordBatch::MAGIC_VALUE_V2,
                no_caching(),
            )
            .expect("the stream opens");
            let size = stream.next_record().expect("the first record is read").len();
            assert!(size > VALUE_SIZE, "{compression:?}: the record is {size} bytes");
            let _guard = crate::AllocTrackingGuard::new();
            stream.consume(size);
            let freed = -crate::AllocTrackingGuard::net_bytes();
            assert!(
                freed >= isize::try_from(size).unwrap(),
                "{compression:?}: consuming a record of {size} bytes freed {freed}"
            );
        }
    }

    /// [`RecordStream::next_record`] reads only the size of a record declaring
    /// more than Java's maximum, `SOFT_MAX_ARRAY_LENGTH`, and leaves its body
    /// in the stream, under every codec: Java refuses the size before reading
    /// on (`DefaultRecord#readFrom(InputStream,long,long,int,Long,int)`).
    #[test]
    fn test_record_above_the_maximum_size_is_read_without_its_body() {
        use std::io::Write;
        let mut size = Vec::new();
        ByteUtils::write_varint(AbstractRecords::SOFT_MAX_ARRAY_LENGTH + 1, &mut size).expect("the size is written");
        let body = text_value(1, 1024 * 1024);
        for compression in codecs() {
            let mut compressed = Vec::new();
            let mut writer = compression
                .wrap_for_output(&mut compressed, RecordBatch::MAGIC_VALUE_V2)
                .expect("the codec opens");
            writer.write_all(&size).expect("the size compresses");
            writer.write_all(&body).expect("the body compresses");
            writer.finish().expect("the stream closes");
            let mut stream = RecordStream::open(
                compressed.into(),
                compression.compression_type(),
                RecordBatch::MAGIC_VALUE_V2,
                no_caching(),
            )
            .expect("the stream opens");
            let record = stream.next_record().expect("the size is read");
            assert!(
                record == &size[..],
                "{compression:?}: {} bytes were read, the size is {}",
                record.len(),
                size.len()
            );
            stream.consume(size.len());
            let mut rest = Vec::new();
            stream
                .reader
                .as_mut()
                .expect("the stream is open")
                .read_to_end(&mut rest)
                .expect("the stream decompresses");
            assert!(
                rest == body,
                "{compression:?}: {} bytes were left in the stream, the body is {}",
                rest.len(),
                body.len()
            );
        }
    }

    /// Compressed records bigger than the stream's read buffer are read whole
    /// and keep their bytes, under every codec, read ahead into one chunk
    /// ([`RecordStream::read_ahead`]) that they keep, less than twice their
    /// size as it grows by doubling. Their size fields and bodies come to 20 000 bytes, more than
    /// every codec's read buffer ([`Compression::decompression_output_size`])
    /// and less than [`MAX_RECORD_PREALLOCATION`], so the record is read partly
    /// out of the read buffer and partly past it; and to a byte less than,
    /// exactly and a byte more than `MAX_RECORD_PREALLOCATION`: the two largest
    /// records given their room at once, and the smallest whose buffer grows,
    /// by its last byte ([`RecordStream::read_record`]). Each sits between two
    /// small records, and all three are read with `BytesDeserializer` and
    /// compared byte for byte once the fetch is done, so a record read from the
    /// wrong place, or a buffer changed after its record was handed out, would
    /// show. What the records keep is measured once the fetch has dropped the
    /// stream, its pool keeping nothing, as in
    /// [`test_compressed_record_bigger_than_the_preallocation_keeps_a_buffer_of_its_size`].
    /// The records are read ahead into one chunk ([`RecordStream::read_ahead`]),
    /// which keeps them; the cursor's own path, a buffer of exactly a record's
    /// size each, is what that test measures.
    #[test]
    fn test_compressed_records_bigger_than_the_read_buffer_keep_their_bytes() {
        /// What the fetch keeps besides the big record: the small records,
        /// the records vector and the reference counts the values share.
        const BOOKKEEPING: usize = 4096;
        let deserializer = crate::common::serialization::BytesDeserializer::new();
        let config = make_fetch_config(IsolationLevel::ReadUncommitted, true);
        for total in [
            20_000,
            MAX_RECORD_PREALLOCATION - 1,
            MAX_RECORD_PREALLOCATION,
            MAX_RECORD_PREALLOCATION + 1,
        ] {
            // The value that makes the record at offset 1 `total` bytes long,
            // its size field included.
            let target = i32::try_from(total).unwrap();
            let value_size = (0..target)
                .find(|&size| DefaultRecord::do_size_in_bytes_with_key_size_value_size(1, 0, -1, size, &[]) == target)
                .expect("a value makes the record that long");
            let values = [text_value(0, 10), text_value(1, value_size as usize), text_value(2, 10)];
            let batch = batch_of(&values);
            let records = &batch[RecordBatch::RECORD_BATCH_OVERHEAD..];
            let (size, size_length) = ByteUtils::read_varint(records).expect("a record starts with its size");
            let (size, second_size_length) =
                ByteUtils::read_varint(&records[size_length + size as usize..]).expect("a record starts with its size");
            assert_eq!(total, second_size_length + size as usize, "the record is {total} bytes long");
            for compression in pooled_codecs() {
                assert!(
                    compression.decompression_output_size().expect("a codec has a buffer size") < total,
                    "{compression:?}: the record is bigger than the read buffer"
                );
                let mut cf = new_completed_fetch_with_pool(0, compressed_by_record(&batch, &compression), no_caching());
                cf.ensure_cursor();
                // Allocated with the fetch, before the measure: freed inside it,
                // it would count against the records.
                let handle = cf.decode_ahead.front().map(|ahead| Arc::clone(&ahead.pending));
                let (read, kept) = {
                    let _guard = crate::AllocTrackingGuard::new();
                    let read = cf
                        .fetch_records_now::<bytes::Bytes, bytes::Bytes>(&config, &deserializer, &deserializer, 10)
                        .expect("the batch is valid");
                    (read, crate::AllocTrackingGuard::net_bytes())
                };
                drop(handle);
                assert_eq!(1, cf.decoded_ahead_batches, "{compression:?} {total}: the batch was read ahead");
                assert_eq!(0, cf.decodes_claimed, "{compression:?} {total}: by the pool");
                assert_eq!(values.len(), read.len(), "{compression:?} {total}");
                for ((offset, value), record) in (0..).zip(&values).zip(&read) {
                    assert_eq!(offset, record.offset(), "{compression:?} {total}");
                    assert!(
                        record.value().is_some_and(|read| read[..] == value[..]),
                        "{compression:?} {total}: the value at offset {offset} differs"
                    );
                }
                let kept = usize::try_from(kept).unwrap();
                // The records are read ahead into one chunk, grown by doubling.
                let most = 2 * records.len() + BOOKKEEPING;
                assert!(
                    (total..=most).contains(&kept),
                    "{compression:?}: the records keep {kept} bytes allocated for a record of {total} \
                     (between {total} and {most})"
                );
                eprintln!("{compression:?}: {kept} bytes kept for a record of {total}");
            }
        }
    }

    /// A compressed batch is never decompressed whole: reading one that
    /// decompresses to more than [`DECODE_AHEAD_MAX_BYTES`] allocates no single
    /// block bigger than that, the chunk its first records are read ahead into
    /// ([`RecordStream::read_ahead`]), the rest being read a record at a time,
    /// under every codec. Its records are compressed one write each, as a
    /// producer appends them, so lz4 frames them in the 64 KiB blocks Java's
    /// producer writes. (zstd's decoder state is allocated by its C library,
    /// which the tracker does not see; its window is bounded by the frame.)
    #[test]
    fn test_compressed_batch_is_never_decompressed_whole() {
        for read_ahead in [true, false] {
            const RECORD_COUNT: i32 = 4500;
            const VALUE_SIZE: usize = 1000;
            const MAX_ALLOCATION: usize = DECODE_AHEAD_MAX_BYTES;
            let batch = batch_of_values(RECORD_COUNT, VALUE_SIZE);
            assert!(
                batch.len() > DECODE_AHEAD_MAX_BYTES,
                "the batch decompresses to more than the read-ahead takes"
            );
            for compression in codecs() {
                let mut cf = fetch_on_path(read_ahead, 0, compressed_by_record(&batch, &compression));
                let (read, largest) = {
                    let _guard = crate::AllocTrackingGuard::new();
                    let read = fetch_all_lengths(&mut cf, 100);
                    (read, crate::AllocTrackingGuard::max_allocation())
                };
                assert_eq!(
                    (0..i64::from(RECORD_COUNT)).map(|n| (n, VALUE_SIZE)).collect::<Vec<_>>(),
                    read,
                    "{compression:?}"
                );
                assert!(
                    largest <= MAX_ALLOCATION,
                    "{compression:?}: the largest allocation was {largest} bytes"
                );
                eprintln!("{compression:?} largest allocation: {largest} bytes (max allowed {MAX_ALLOCATION})");
            }
        }
    }

    /// A compressed batch's records, read ahead of the cursor into one chunk
    /// ([`RecordStream::read_ahead`]), keep that chunk once handed out and
    /// nothing more, whether their data compresses ten times over or not at
    /// all: the chunk holds the records alone, grown by doubling, so at least
    /// their size and less than twice it, plus the reference count `Bytes`
    /// allocates when the chunk is first sliced. Any one record held keeps the
    /// whole chunk, as an uncompressed record keeps the fetch buffer: dropping
    /// all but the first frees none of it. (Records read by the cursor past
    /// the chunk keep their own size alone:
    /// [`test_compressed_batch_is_read_ahead_up_to_the_cap_then_by_the_cursor`].)
    /// What the records keep is measured against the same batch uncompressed,
    /// whose records slice the fetch buffer, so the records vector and the
    /// records themselves cancel out, and once the fetch has dropped the
    /// stream, so the codec's own buffers, which it frees, are not in the
    /// figure, nor the stream's read buffer, which the fetch's pool, keeping
    /// nothing, frees with it. The handle of the decoding is kept alive across
    /// the measure, and so is its group's slot: they were allocated with the
    /// fetch, before the measure, and freeing them inside would count against
    /// the records.
    #[test]
    fn test_compressed_batch_records_keep_their_chunk() {
        /// The reference count `Bytes` allocates when a buffer is first sliced,
        /// with room to spare.
        const SLICE_OVERHEAD: usize = 64;
        /// Bytes no codec compresses: a linear congruential generator's top bytes.
        fn noise(size: usize) -> Vec<u8> {
            let mut state: u32 = 12345;
            (0..size)
                .map(|_| {
                    state = state.wrapping_mul(1_664_525).wrapping_add(1_013_904_223);
                    (state >> 24) as u8
                })
                .collect()
        }
        let shapes: [(&str, Vec<Vec<u8>>); 4] = [
            ("one record of 100 B of text", vec![text_value(0, 100)]),
            ("one record of 1000 B of text", vec![text_value(0, 1000)]),
            (
                "ten records of 100 B of text",
                (0..10).map(|offset| text_value(offset, 100)).collect(),
            ),
            ("one record of 1000 B of noise", vec![noise(1000)]),
        ];
        let deserializer = crate::common::serialization::BytesDeserializer::new();
        let config = make_fetch_config(IsolationLevel::ReadUncommitted, true);
        for (shape, values) in &shapes {
            let batch = batch_of(values);
            let records_size = batch.len() - RecordBatch::RECORD_BATCH_OVERHEAD;
            // One more than the batch holds, so the fetch reads past its last
            // record and drops the stream.
            let max_records = values.len() as i32 + 1;
            // What the records keep, all of them and then the first alone.
            let fetch_keeping = |buf: Vec<u8>| {
                let mut cf = new_completed_fetch_with_pool(0, buf, no_caching());
                settle_decode_ahead(&cf);
                cf.ensure_cursor();
                let handle = cf.decode_ahead.front().map(|ahead| Arc::clone(&ahead.pending));
                let guard = crate::AllocTrackingGuard::new();
                let mut records = cf
                    .fetch_records_now::<bytes::Bytes, bytes::Bytes>(&config, &deserializer, &deserializer, max_records)
                    .expect("the batch is valid");
                let kept = crate::AllocTrackingGuard::net_bytes();
                records.truncate(1);
                let kept_by_first = crate::AllocTrackingGuard::net_bytes();
                drop(guard);
                drop(handle);
                assert!(
                    matches!(&cf.cursor, Some(cursor) if matches!(cursor.record_source, RecordSource::None)),
                    "{shape}: the stream is dropped once the batch is read"
                );
                (cf.decoded_ahead_batches, records, kept, kept_by_first)
            };
            let (_, plain_records, plain_kept, plain_kept_by_first) = fetch_keeping(batch.clone());
            assert_eq!(1, plain_records.len(), "{shape}");
            for compression in pooled_codecs() {
                let buf = compressed_by_record(&batch, &compression);
                let compressed_size = buf.len() - RecordBatch::RECORD_BATCH_OVERHEAD;
                let (decoded_ahead, records, kept, kept_by_first) = fetch_keeping(buf);
                assert_eq!(1, decoded_ahead, "{shape}, {compression:?}: the batch was read ahead");
                assert_eq!(
                    Some(&values[0][..]),
                    records[0].value().map(|v| &v[..]),
                    "{shape}, {compression:?}"
                );
                let chunk = kept - plain_kept;
                let least = isize::try_from(records_size).unwrap();
                let most = 2 * least + isize::try_from(SLICE_OVERHEAD).unwrap();
                assert!(
                    (least..=most).contains(&chunk),
                    "{shape}, {compression:?}: the records keep {chunk} bytes for {records_size} bytes of records \
                     ({compressed_size} compressed; between {least} and {most})"
                );
                let chunk_by_first = kept_by_first - plain_kept_by_first;
                assert!(
                    chunk_by_first >= least,
                    "{shape}, {compression:?}: the first record alone keeps {chunk_by_first} bytes, not its chunk"
                );
                eprintln!(
                    "{shape}, {compression:?}: {chunk} bytes kept for {records_size} bytes of records, \
                     {chunk_by_first} by the first alone, {compressed_size} compressed"
                );
            }
        }
    }

    /// A gzip stream whose trailing checksum is wrong fails as its last record
    /// is read: the codec checks the checksum when the cursor reads past that
    /// record, as Java's `ensureNoneRemaining` reads past it
    /// (`DefaultRecordBatch.StreamRecordIterator#ensureNoneRemaining`), and the record is withheld, as
    /// Java's `DefaultRecordBatch.RecordIterator#next` throws instead of returning it.
    #[cfg(feature = "gzip")]
    #[test]
    fn test_compressed_batch_with_a_wrong_gzip_checksum_fails_on_its_last_record() {
        for check_crcs in [false, true] {
            let mut buf = compressed_batch(2, 2, 0, &Compression::gzip().build());
            // A gzip stream ends with its CRC-32 and then its length, four
            // little-endian bytes each.
            let checksum = buf.len() - 8;
            buf[checksum] ^= 0x01;
            recompute_crc(&mut buf);
            let (offsets, fault) = records_then_fault(&buf, check_crcs);
            assert_eq!(vec![0], offsets);
            assert!(matches!(fault, Error::KafkaError(_)), "{fault:?}");
            assert_eq!(
                "Record batch for partition test-0 at offset 0 is invalid, cause: Error checking for remaining \
                 bytes after reading batch: corrupt gzip stream does not have a matching checksum",
                fault.message(),
                "check.crcs={check_crcs}"
            );
        }
    }

    /// When bytes follow a batch's last declared record, that record is
    /// withheld and the position stays on it, as Java's `RecordIterator.next()`
    /// throws instead of returning it (`DefaultRecordBatch.RecordIterator#next`). So
    /// seeking past the record, as the error says to, moves on to the batch's
    /// next offset, not past the first record of the next batch. The bytes may
    /// be a record more than the batch declares, or the end of a gzip stream:
    /// a checksum that does not match, or a trailer cut off. The text after
    /// `batch: ` comes from the gzip library, so a new version of it may change
    /// it.
    #[cfg(feature = "gzip")]
    #[test]
    fn test_last_declared_record_followed_by_bytes_is_withheld() {
        for read_ahead in [true, false] {
            let gzip = Compression::gzip().build();
            let remaining = "Incorrect declared batch size for partition test-0, records still remaining in batch \
                         (declared record count is fewer than the records present)";
            let checking = |cause: &str| {
                format!(
                    "Record batch for partition test-0 at offset 0 is invalid, cause: Error checking for remaining \
                 bytes after reading batch: {cause}"
                )
            };
            // Two records, offsets 0 and 1, each batch; the uncompressed and the
            // compressed ones hold a third the header does not declare.
            let mut uncompressed = batch_with_overridden_record_count(0, 3, 2);
            recompute_crc(&mut uncompressed);
            let mut cases = vec![("uncompressed".to_string(), uncompressed, remaining.to_string())];
            for compression in codecs() {
                let buf = compressed_batch(3, 2, 0, &compression);
                cases.push((format!("{compression:?}"), buf, remaining.to_string()));
            }
            // A gzip stream ends with its CRC-32 and then its length, four
            // little-endian bytes each.
            let mut wrong_checksum = compressed_batch(2, 2, 0, &gzip);
            let checksum = wrong_checksum.len() - 8;
            wrong_checksum[checksum] ^= 0x01;
            recompute_crc(&mut wrong_checksum);
            let mismatch = checking("corrupt gzip stream does not have a matching checksum");
            cases.push(("gzip, checksum wrong".to_string(), wrong_checksum, mismatch));
            let whole = compressed_batch(2, 2, 0, &gzip);
            let mut cut = whole[..whole.len() - 8].to_vec();
            let length = (cut.len() - AbstractRecords::LOG_OVERHEAD) as i32;
            put_i32(&mut cut, RecordBatch::LENGTH_OFFSET, length);
            recompute_crc(&mut cut);
            cases.push(("gzip, trailer cut off".to_string(), cut, checking("unexpected end of file")));
            for (shape, buf, expected) in cases {
                for check_crcs in [false, true] {
                    let mut cf = fetch_on_path(read_ahead, 0, buf.clone());
                    let config = make_fetch_config(IsolationLevel::ReadUncommitted, check_crcs);
                    let first = cf
                        .fetch_records_now::<String, String>(&config, &StringDeserializer, &StringDeserializer, 10)
                        .expect("the records before the last are returned");
                    assert_eq!(vec![0], first.iter().map(ConsumerRecord::offset).collect::<Vec<_>>(), "{shape}");
                    assert_eq!(1, cf.next_fetch_offset(), "{shape}: the position stays on the withheld record");
                    let err = cf
                        .fetch_records_now::<String, String>(&config, &StringDeserializer, &StringDeserializer, 10)
                        .expect_err("the fault surfaces on the next call");
                    assert_eq!(SEEK_PAST_MESSAGE, err.message());
                    assert_eq!(expected, cause(&err).message(), "{shape} check.crcs={check_crcs}");
                    assert_eq!(1, cf.next_fetch_offset(), "{shape}: the position still stays on it");
                }
            }
        }
    }

    /// A batch declaring no records yields none and is not checked for bytes
    /// in its records section, uncompressed or under any codec, as Java's
    /// iterator reads nothing of it (`DefaultRecordBatch.RecordIterator#hasNext`): the
    /// position moves past it (`CompletedFetch#nextFetchedRecord`).
    #[test]
    fn test_batch_declaring_no_records_is_not_read() {
        let mut uncompressed = batch_with_overridden_record_count(0, 1, 0);
        recompute_crc(&mut uncompressed);
        let mut cases = vec![("uncompressed".to_string(), uncompressed)];
        for compression in codecs() {
            cases.push((format!("{compression:?}"), compressed_batch(1, 0, 0, &compression)));
        }
        for (shape, buf) in cases {
            for check_crcs in [false, true] {
                let mut cf = new_completed_fetch(0, buf.clone());
                let config = make_fetch_config(IsolationLevel::ReadUncommitted, check_crcs);
                let records = cf
                    .fetch_records_now::<String, String>(&config, &StringDeserializer, &StringDeserializer, 10)
                    .expect("a batch declaring no records is not an error");
                assert!(records.is_empty(), "{shape} check.crcs={check_crcs}");
                assert_eq!(1, cf.next_fetch_offset(), "{shape} check.crcs={check_crcs}");
                assert!(cf.is_exhausted(), "{shape} check.crcs={check_crcs}");
            }
        }
    }

    /// A transactional control batch of `count` records whose first is a marker
    /// of `control_type`, as a broker writes one: the type's record key and an
    /// `EndTransactionMarker` v0 value (version 0, coordinator epoch 0). The
    /// others are `value-{offset}` records. The control flag is set after the
    /// batch is built, as [`control_batch`] sets it.
    fn marker_batch(base_offset: i64, count: i32, producer_id: i64, control_type: ControlRecordType) -> Vec<u8> {
        const CONTROL_FLAG_MASK: u8 = 0x20;
        let mut builder = MemoryRecords::builder_with_options(
            MemoryRecordsBuilderOptionsBuilder::new()
                .set_initial_capacity(512)
                .set_magic(RecordBatch::MAGIC_VALUE_V2)
                .set_compression(Compression::none().build())
                .set_timestamp_type(TimestampType::CreateTime)
                .set_base_offset(base_offset)
                .set_log_append_time(-1)
                .set_producer_id(producer_id)
                .set_producer_epoch(0)
                .set_base_sequence(0)
                .set_is_transactional(true)
                .set_is_control_batch(false)
                .set_partition_leader_epoch(-1)
                .set_write_limit(512)
                .build()
                .expect("MemoryRecordsBuilderOptionsBuilder::build: every mandatory parameter is set above"),
        );
        let key = control_type.record_key().expect("the type has a record key");
        builder.append_with_offset_bytes(base_offset, 0, Some(&key), Some(&[0; 6]));
        for i in 1..count {
            let offset = base_offset + i64::from(i);
            let value = format!("value-{offset}");
            builder.append_with_offset_bytes(offset, 0, None, Some(value.as_bytes()));
        }
        let mut buf = builder.build().buffer().to_vec();
        buf[RecordBatch::ATTRIBUTES_OFFSET + 1] |= CONTROL_FLAG_MASK;
        recompute_crc(&mut buf);
        buf
    }

    /// A compressed control batch's marker is read off its stream: an ABORT
    /// marker ends the producer's aborted transaction, so its next transaction
    /// is returned, while a COMMIT marker leaves the transaction aborted. Java
    /// reads the marker through `batch.iterator()` (`CompletedFetch#containsAbortMarker`).
    #[test]
    fn test_marker_in_a_compressed_control_batch_is_read() {
        const PRODUCER_ID: i64 = 42;
        for compression in codecs() {
            for (control_type, expected) in [
                (ControlRecordType::Abort, vec![3, 4]),
                (ControlRecordType::Commit, vec![]),
            ] {
                let mut buf = batch_full(0, 2, PRODUCER_ID, true, false);
                buf.extend_from_slice(&compressed_by_record(
                    &marker_batch(2, 1, PRODUCER_ID, control_type),
                    &compression,
                ));
                buf.extend_from_slice(&batch_full(3, 2, PRODUCER_ID, true, false));
                let mut cf = reading_ahead(CompletedFetch::with_full(
                    make_subscriptions(),
                    Arc::new(BufferSupplier::create()),
                    tp("test", 0),
                    partition_data_with_aborted_txn(buf, PRODUCER_ID, 0),
                    test_aggregator(),
                    0,
                ));
                let config = make_fetch_config(IsolationLevel::ReadCommitted, true);
                let records = cf
                    .fetch_records_now::<String, String>(&config, &StringDeserializer, &StringDeserializer, 10)
                    .expect("the batches are valid");
                assert_eq!(
                    expected,
                    records.iter().map(ConsumerRecord::offset).collect::<Vec<_>>(),
                    "{compression:?} {control_type:?}"
                );
            }
        }
    }

    /// Under READ_UNCOMMITTED a compressed control batch is read like any other
    /// and its records are dropped one by one, as Java opens every batch's
    /// `streamingIterator` and skips control records
    /// (`CompletedFetch#nextFetchedRecord`). The aborted transaction's records
    /// are returned too, whichever marker the batch holds.
    #[test]
    fn test_compressed_control_batch_is_skipped_under_read_uncommitted() {
        const PRODUCER_ID: i64 = 42;
        for compression in codecs() {
            for control_type in [ControlRecordType::Abort, ControlRecordType::Commit] {
                // The marker at offset 2, then two more control records.
                let mut buf = batch_full(0, 2, PRODUCER_ID, true, false);
                buf.extend_from_slice(&compressed_by_record(
                    &marker_batch(2, 3, PRODUCER_ID, control_type),
                    &compression,
                ));
                buf.extend_from_slice(&batch_full(5, 2, PRODUCER_ID, true, false));
                let mut cf = reading_ahead(CompletedFetch::with_full(
                    make_subscriptions(),
                    Arc::new(BufferSupplier::create()),
                    tp("test", 0),
                    partition_data_with_aborted_txn(buf, PRODUCER_ID, 0),
                    test_aggregator(),
                    0,
                ));
                let config = make_fetch_config(IsolationLevel::ReadUncommitted, true);
                let records = cf
                    .fetch_records_now::<String, String>(&config, &StringDeserializer, &StringDeserializer, 10)
                    .expect("the batches are valid");
                assert_eq!(
                    vec![0, 1, 5, 6],
                    records.iter().map(ConsumerRecord::offset).collect::<Vec<_>>(),
                    "{compression:?} {control_type:?}"
                );
                assert_eq!(7, cf.next_fetch_offset(), "{compression:?} {control_type:?}");
            }
        }
    }

    /// A compressed control batch is read to its end before its marker counts,
    /// as Java's `batch.iterator()` reads every record of a compressed batch
    /// (`DefaultRecordBatch#iterator`): a record after the marker that ends
    /// early fails the fetch before any of the batch's records is consumed.
    #[test]
    fn test_compressed_control_batch_with_a_short_later_record_is_invalid() {
        const PRODUCER_ID: i64 = 42;
        for compression in codecs() {
            let marker = marker_batch(0, 2, PRODUCER_ID, ControlRecordType::Abort);
            let records = &marker[RecordBatch::RECORD_BATCH_OVERHEAD..marker.len() - 3];
            let buf = compressed_batch_with_records(&marker, &[records], &compression);
            let mut cf = reading_ahead(CompletedFetch::with_full(
                make_subscriptions(),
                Arc::new(BufferSupplier::create()),
                tp("test", 0),
                partition_data_with_aborted_txn(buf, PRODUCER_ID, 0),
                test_aggregator(),
                0,
            ));
            let config = make_fetch_config(IsolationLevel::ReadCommitted, true);
            let err = cf
                .fetch_records_now::<String, String>(&config, &StringDeserializer, &StringDeserializer, 10)
                .expect_err("the second control record is short");
            assert_eq!(SEEK_PAST_MESSAGE, err.message());
            let cause = cause(&err);
            assert!(matches!(cause, Error::InvalidRecord(_)), "{cause:?}");
            assert_eq!(
                "Control batch for partition test-0 at offset 0 is invalid, cause: Invalid record size: expected \
                 13 bytes in record payload, but the record payload reached EOF.",
                cause.message(),
                "{compression:?}"
            );
            assert_eq!(0, cf.next_fetch_offset, "{compression:?}");
        }
    }

    /// A compressed control batch whose stream ends inside a later record's
    /// size, or whose later record's size runs past its fifth byte, fails with
    /// the premature-EOF text, as Java's stream reader reports both
    /// (`DefaultRecordBatch.StreamRecordIterator#readNext`), before any of the batch's records is
    /// consumed.
    #[test]
    fn test_compressed_control_batch_with_a_record_size_cut_off_or_too_long_is_premature_eof() {
        const PRODUCER_ID: i64 = 42;
        // The first byte of a size; a size too long, and a byte after it.
        let sizes: [&[u8]; 2] = [&[0x80], &[0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0x01]];
        for size in sizes {
            for compression in codecs() {
                // The marker, then the second record's size.
                let mut marker = marker_batch(0, 1, PRODUCER_ID, ControlRecordType::Abort);
                put_i32(&mut marker, RecordBatch::RECORDS_COUNT_OFFSET, 2);
                let records = [&marker[RecordBatch::RECORD_BATCH_OVERHEAD..], size];
                let buf = compressed_batch_with_records(&marker, &records, &compression);
                let mut cf = reading_ahead(CompletedFetch::with_full(
                    make_subscriptions(),
                    Arc::new(BufferSupplier::create()),
                    tp("test", 0),
                    partition_data_with_aborted_txn(buf, PRODUCER_ID, 0),
                    test_aggregator(),
                    0,
                ));
                let config = make_fetch_config(IsolationLevel::ReadCommitted, true);
                let err = cf
                    .fetch_records_now::<String, String>(&config, &StringDeserializer, &StringDeserializer, 10)
                    .expect_err("the second control record's size does not end");
                assert_eq!(SEEK_PAST_MESSAGE, err.message());
                let cause = cause(&err);
                assert!(matches!(cause, Error::InvalidRecord(_)), "{cause:?}");
                assert_eq!(
                    "Incorrect declared batch size for partition test-0, premature EOF reached \
                     (declared record count exceeds the records present in the batch)",
                    cause.message(),
                    "{compression:?} size {size:02X?}"
                );
                assert_eq!(0, cf.next_fetch_offset, "{compression:?} size {size:02X?}");
            }
        }
    }

    /// Per-record allocation budget for a compressed batch, on each of its two
    /// read paths. The same batch is read uncompressed first, as in
    /// [`test_per_record_loop_is_pure_counter_no_sensor_record`], and the
    /// compressed reads are measured against it:
    ///
    /// - read ahead of the cursor ([`RecordStream::read_ahead`]), as these
    ///   200 KB fit one chunk: nothing per record, the decompressor, its block
    ///   buffers and the chunk the records share being allocated once per
    ///   batch, its allocations on the CPU pool counted here too, and the read
    ///   buffer once per fetch ([`RecordStream`]). It measured 29 to 43 under
    ///   the four codecs, against 5 uncompressed, so one allocation per record
    ///   (2000) cannot hide in its budget;
    /// - read by the cursor, the fetch having no decode slot: one allocation
    ///   per record, the buffer the record is read into
    ///   ([`RecordStream::read_record`]), as Java allocates one per record
    ///   (`DefaultRecord.readFrom(InputStream, ...)`), and nothing else per
    ///   record. This is one more per record than `consumer-threading.md` §27
    ///   budgets for the receive path, which allows only the deserializer's
    ///   output, and a second one per record would exceed its budget.
    #[test]
    fn test_compressed_per_record_allocation_budget() {
        const RECORD_COUNT: i32 = 2000;
        /// The stream's own allocations: the decompressor, its block buffers,
        /// the read buffer, which the fetch's pool does not hold yet, the
        /// chunk read ahead, and the box the stream is held in.
        const STREAM_BUDGET: usize = 64;
        let batch = batch_of_values(RECORD_COUNT, 100);
        let fetch_config = make_fetch_config(IsolationLevel::ReadUncommitted, true);
        let allocations = |mut cf: CompletedFetch, read_ahead: bool| {
            settle_decode_ahead(&cf);
            cf.ensure_cursor();
            let _guard = crate::AllocTrackingGuard::new();
            let records = cf
                .fetch_records_now::<usize, usize>(&fetch_config, &LenDeserializer, &LenDeserializer, RECORD_COUNT)
                .expect("the batch is valid");
            assert_eq!(RECORD_COUNT as usize, records.len());
            assert_eq!(usize::from(read_ahead), cf.decoded_ahead_batches, "the read path");
            crate::AllocTrackingGuard::count()
        };
        let pool = || Arc::new(BufferSupplier::create());
        let plain = allocations(new_completed_fetch_reading_inline(0, batch.clone(), pool()), false);
        let ahead_budget = plain + STREAM_BUDGET;
        let cursor_budget = plain + RECORD_COUNT as usize + STREAM_BUDGET;
        for compression in pooled_codecs() {
            let compressed = compressed_by_record(&batch, &compression);
            let ahead = allocations(new_completed_fetch(0, compressed.clone()), true);
            assert!(
                ahead <= ahead_budget,
                "{compression:?}: {ahead} allocations for {RECORD_COUNT} compressed records read ahead, {plain} for \
                 them uncompressed (budget {ahead_budget}: {STREAM_BUDGET} for the stream and none per record). A \
                 per-record allocation entered the read-ahead path."
            );
            let by_cursor = allocations(new_completed_fetch_reading_inline(0, compressed, pool()), false);
            assert!(
                (RECORD_COUNT as usize..=cursor_budget).contains(&by_cursor),
                "{compression:?}: {by_cursor} allocations for {RECORD_COUNT} compressed records read by the cursor, \
                 {plain} for them uncompressed (budget {cursor_budget}: one per record and {STREAM_BUDGET} for the \
                 stream). A second per-record allocation entered the cursor's read path."
            );
            eprintln!(
                "{compression:?}: {ahead} allocations read ahead, {by_cursor} read by the cursor, for \
                 {RECORD_COUNT} compressed records; {plain} for them uncompressed"
            );
        }
    }

    /// A fetch's compressed batches decoded ahead read through one buffer:
    /// each batch's stream takes one from the fetch's pool, as Java's
    /// `ChunkedBytesStream` takes its buffer from the fetch's
    /// `CompletedFetch#decompressionBufferSupplier`, and a batch read ahead
    /// whole gives it back as soon as it is read ([`RecordStream::read_ahead`]),
    /// before the next batch's decoding takes it. Once the fetch is drained,
    /// or dropped, the pool holds that one buffer and no more, however many
    /// batches were read, whether the decoding ahead was taken, or given up on
    /// unread.
    #[test]
    fn test_compressed_batches_decoded_ahead_reuse_one_read_buffer_from_the_fetch_pool() {
        for compression in pooled_codecs() {
            let size = compression.decompression_output_size().expect("a codec has a buffer size");
            // Read whole, then dropped.
            let pool = Arc::new(BufferSupplier::create());
            let buf = new_multi_batch_records(0, 3, 5, compression.clone());
            let mut cf = new_completed_fetch_with_pool(0, buf.clone(), Arc::clone(&pool));
            assert_eq!(15, fetch_all_lengths_settled(&mut cf, 4).len(), "{compression:?}");
            assert_eq!(3, cf.decoded_ahead_batches, "{compression:?}: every batch was decoded ahead");
            drop(cf);
            assert_eq!(1, pooled_buffers(&pool, size), "{compression:?}: read whole, then dropped");

            // Read in part, the second batch's decoding finished but not
            // taken, then drained.
            let pool = Arc::new(BufferSupplier::create());
            let mut cf = new_completed_fetch_with_pool(0, buf.clone(), Arc::clone(&pool));
            let config = make_fetch_config(IsolationLevel::ReadUncommitted, true);
            let read = cf
                .fetch_records_now::<String, String>(&config, &StringDeserializer, &StringDeserializer, 2)
                .expect("the batch is valid");
            assert_eq!(2, read.len(), "{compression:?}");
            settle_decode_ahead(&cf);
            assert_eq!(
                1,
                pooled_buffers(&pool, size),
                "{compression:?}: neither the batch installed nor the one decoded ahead holds it"
            );
            cf.drain();
            assert_eq!(
                1,
                pooled_buffers(&pool, size),
                "{compression:?}: drained with a decoding pending"
            );

            // Dropped before its cursor is set up, the first batch's decoding
            // finished but not taken.
            let pool = Arc::new(BufferSupplier::create());
            let cf = new_completed_fetch_with_pool(0, buf, Arc::clone(&pool));
            settle_decode_ahead(&cf);
            assert_eq!(1, cf.decodes_started, "{compression:?}");
            drop(cf);
            assert_eq!(
                1,
                pooled_buffers(&pool, size),
                "{compression:?}: a dropped decoding gives its buffer back"
            );
        }
    }

    /// The fetches of one consumer have at most one decoding started and not
    /// yet consumed per slot of the consumer's budget ([`DecodeBudget`]), and
    /// the slots go to the fetches the application reads next: the first in
    /// the queue when they arrive, then the next in line as one is given back,
    /// the fetch being read keeping one for its next batch. A fetch that got no
    /// slot decodes ahead once it is read and a slot is free.
    #[test]
    fn test_a_consumers_fetches_decode_ahead_no_more_batches_than_its_slots() {
        let started = |buffer: &FetchBuffer| {
            let mut started = Vec::new();
            buffer.has_completed_fetches(|cf| {
                started.push(cf.decodes_started);
                false
            });
            started
        };
        for compression in pooled_codecs() {
            let buffer = FetchBuffer::with_decode_slots(2);
            buffer.add_all((0..4).map(|n| {
                new_completed_fetch_reading_inline(
                    n * 10,
                    new_multi_batch_records(n * 10, 2, 3, compression.clone()),
                    Arc::new(BufferSupplier::create()),
                )
            }));
            assert_eq!(
                vec![1, 1, 0, 0],
                started(&buffer),
                "{compression:?}: the first two take the slots"
            );
            let mut first = buffer.poll().expect("a fetch");
            assert_eq!(vec![1, 0, 0], started(&buffer), "{compression:?}: no slot is free");
            assert_eq!(6, fetch_all_lengths(&mut first, 10).len(), "{compression:?}");
            assert_eq!(
                2, first.decoded_ahead_batches,
                "{compression:?}: the fetch being read takes a slot for its next batch"
            );
            drop(first);
            let second = buffer.poll().expect("a fetch");
            assert_eq!(
                vec![1, 0],
                started(&buffer),
                "{compression:?}: the free slot goes to the next in line"
            );
            let third = buffer.poll().expect("a fetch");
            assert_eq!(vec![0], started(&buffer), "{compression:?}: no slot is free");
            // A decoding given up while it runs keeps its slot until it ends.
            settle_decode_ahead(&second);
            settle_decode_ahead(&third);
            drop((second, third));
            let mut last = buffer.poll().expect("a fetch");
            assert_eq!(0, last.decodes_started, "{compression:?}");
            assert_eq!(
                0,
                buffer.wanting_decode_slot_for_test(),
                "{compression:?}: a fetch leaving while it waits for a slot is no longer counted"
            );
            assert_eq!(
                (30..36).collect::<Vec<i64>>(),
                fetch_all_lengths(&mut last, 10)
                    .into_iter()
                    .map(|(offset, _)| offset)
                    .collect::<Vec<_>>(),
                "{compression:?}"
            );
            assert_eq!(
                (1, 1, 0),
                (last.decodes_started, last.decoded_ahead_batches, last.decodes_claimed),
                "{compression:?}: a fetch that got no slot reads its first batch itself, \
                 starting no job for it, and decodes the next ahead once it is read"
            );
            // Fetches waiting for a slot, then dropped by `retain_all` or
            // handed out and put back, are counted exactly.
            let full = FetchBuffer::with_decode_slots(0);
            full.add_all((0..3).map(|n| {
                new_completed_fetch_reading_inline(
                    n * 10,
                    new_multi_batch_records(n * 10, 2, 3, compression.clone()),
                    Arc::new(BufferSupplier::create()),
                )
            }));
            assert_eq!(3, full.wanting_decode_slot_for_test(), "{compression:?}");
            let cf = full.poll_checked_out().expect("a fetch");
            assert_eq!(2, full.wanting_decode_slot_for_test(), "{compression:?}");
            full.set_next_in_line_fetch(Some(cf));
            assert_eq!(3, full.wanting_decode_slot_for_test(), "{compression:?}");
            full.retain_all(&std::collections::HashSet::new());
            assert_eq!(0, full.wanting_decode_slot_for_test(), "{compression:?}");
        }
    }

    /// While no buffered fetch can use a decode slot, uncompressed ones here,
    /// the buffer's operations visit none of them however many are buffered
    /// and however many slots are free, as Java's `FetchBuffer` operations
    /// touch one fetch each: every operation the collector makes, and
    /// `retain_all`, on 200 buffered uncompressed fetches with 4 free slots.
    #[test]
    fn test_buffer_operations_visit_no_fetch_while_none_can_use_a_slot() {
        const FETCHES: i64 = 200;
        let buffer = FetchBuffer::with_decode_slots(4);
        buffer.add_all((0..FETCHES).map(|n| {
            new_completed_fetch_reading_inline(n * 10, new_records(n * 10, 3, 0), Arc::new(BufferSupplier::create()))
        }));
        for _ in 0..FETCHES {
            let cf = buffer.poll().expect("a fetch");
            buffer.push_front(cf);
            let cf = buffer.poll_checked_out().expect("a fetch");
            buffer.set_next_in_line_fetch(Some(cf));
            let cf = buffer.take_next_in_line_fetch().expect("the next in line");
            buffer.set_next_in_line_fetch(Some(cf));
            buffer.set_next_in_line_fetch(None);
        }
        buffer.add(new_completed_fetch_reading_inline(
            0,
            new_records(0, 3, 0),
            Arc::new(BufferSupplier::create()),
        ));
        buffer.retain_all(&std::collections::HashSet::from([tp("test", 0)]));
        assert_eq!(0, buffer.wanting_decode_slot_for_test());
        assert_eq!(0, buffer.top_up_visits_for_test(), "no fetch was visited");
    }

    /// A compressed fetch behind many uncompressed ones still gets its slot,
    /// in one scan when it arrives, and the scans stop once it has it.
    #[test]
    fn test_a_compressed_fetch_behind_uncompressed_ones_gets_its_slot() {
        const FETCHES: i64 = 200;
        let buffer = FetchBuffer::with_decode_slots(4);
        let pool = || Arc::new(BufferSupplier::create());
        buffer.add_all(
            (0..FETCHES).map(|n| new_completed_fetch_reading_inline(n * 10, new_records(n * 10, 3, 0), pool())),
        );
        let compression = codecs().remove(0);
        buffer.add(new_completed_fetch_reading_inline(
            FETCHES * 10,
            new_multi_batch_records(FETCHES * 10, 2, 3, compression),
            pool(),
        ));
        let mut started = Vec::new();
        buffer.has_completed_fetches(|cf| {
            started.push(cf.decodes_started);
            false
        });
        assert_eq!(Some(&1), started.last(), "the compressed fetch has its slot");
        assert_eq!(1, started.iter().sum::<usize>());
        assert_eq!(0, buffer.wanting_decode_slot_for_test());
        let visits = buffer.top_up_visits_for_test();
        assert!(visits <= FETCHES as usize + 1, "{visits} visits: one scan to reach it");
        for _ in 0..10 {
            let cf = buffer.poll().expect("a fetch");
            buffer.push_front(cf);
        }
        assert_eq!(visits, buffer.top_up_visits_for_test(), "no scan once no fetch wants a slot");
    }

    /// A decoding given up while it runs gives its slot back only once its
    /// pool thread has finished and dropped what it read, so the slots bound
    /// the memory of the decodings given up too; one given up before it ran,
    /// or after it finished, gives its slot back at once.
    #[test]
    fn test_a_decoding_given_up_while_it_runs_keeps_its_slot_until_it_ends() {
        let compression = codecs().remove(0);
        let budget = DecodeBudget::with_slots(1);
        let fetch = || {
            let mut cf = new_completed_fetch_reading_inline(
                0,
                new_multi_batch_records(0, 2, 3, compression.clone()),
                Arc::new(BufferSupplier::create()),
            );
            cf.set_decode_budget(Arc::clone(&budget));
            cf
        };
        let gate = Arc::new(DecodeGate::default());
        let mut cf = fetch();
        with_decode_hook(gate.hook(), || cf.maybe_start_decode_ahead());
        assert_eq!(1, cf.decodes_started);
        gate.wait_entered();
        cf.drain();
        assert!(!budget.has_free_slot(), "the running decoding still holds its slot");
        gate.release();
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
        while !budget.has_free_slot() {
            assert!(
                std::time::Instant::now() < deadline,
                "the slot comes back once the decoding ends"
            );
            std::thread::yield_now();
        }
        let mut cf = fetch();
        cf.maybe_start_decode_ahead();
        settle_decode_ahead(&cf);
        assert!(!budget.has_free_slot(), "a finished decoding holds its slot until taken");
        cf.drain();
        assert!(budget.has_free_slot(), "a finished decoding given up frees its slot at once");
    }

    /// While the CPU pool is unavailable no batch is decoded ahead, whatever
    /// slots the fetch's budget has, so no decoding runs on the task that
    /// starts it: the cursor reads every batch itself.
    #[test]
    fn test_no_batch_is_decoded_ahead_while_the_pool_is_unavailable() {
        /// Makes the pool report available again, even when an assertion fails.
        struct Available;
        impl Drop for Available {
            fn drop(&mut self) {
                cpu_pool::report_unavailable_for_test(false);
            }
        }
        for compression in codecs() {
            let _available = Available;
            cpu_pool::report_unavailable_for_test(true);
            assert!(
                !DecodeBudget::for_consumer().has_free_slot(),
                "{compression:?}: a consumer gets no slot"
            );
            let mut cf = new_completed_fetch_reading_inline(
                0,
                new_multi_batch_records(0, 2, 3, compression.clone()),
                Arc::new(BufferSupplier::create()),
            );
            cf.set_decode_budget(DecodeBudget::with_slots(4));
            cf.maybe_start_decode_ahead();
            assert_eq!(0, cf.decodes_started, "{compression:?}");
            assert_eq!(6, fetch_all_lengths(&mut cf, 10).len(), "{compression:?}");
            assert_eq!(0, cf.decodes_started, "{compression:?}");
            assert_eq!(0, cf.decoded_ahead_batches, "{compression:?}");
        }
    }

    /// The ranges of the records read ahead count against
    /// [`DECODE_AHEAD_MAX_BYTES`] with the chunk: a forged batch of empty
    /// records, a zero size field each (which the read-ahead takes, the parser
    /// refusing it later), holds no more than the cap, though its 4 Mi records
    /// would take 64 MiB of ranges for a 4 MiB chunk. The records are
    /// compressed in 16 KiB writes, so lz4 frames them in small blocks; zstd's
    /// decoder state is allocated by its C library, which the tracker does not
    /// see.
    #[test]
    fn test_read_ahead_of_empty_records_holds_no_more_than_the_cap() {
        const DECLARED: i32 = 4 * 1024 * 1024;
        /// The decoder's state, the read buffer and the stream's box.
        const DECODER: usize = 1024 * 1024;
        let header = batch_with_overridden_record_count(0, 1, DECLARED);
        let records = vec![0u8; DECLARED as usize];
        let pieces: Vec<&[u8]> = records.chunks(16 * 1024).collect();
        for compression in codecs() {
            let buf = compressed_batch_with_records(&header, &pieces, &compression);
            let pending = ChunkDecode::for_test(decode_input(&buf), &no_caching());
            let (stream, held, largest) = {
                let _guard = crate::AllocTrackingGuard::new();
                pending.run();
                let stream = pending.take_stream_for_test(0);
                (
                    stream,
                    crate::AllocTrackingGuard::net_bytes(),
                    crate::AllocTrackingGuard::max_allocation(),
                )
            };
            let ahead = stream.prefetched.len();
            assert!(
                (100_000..DECLARED as usize).contains(&ahead),
                "{compression:?}: {ahead} records read ahead, stopped at the cap"
            );
            let held = usize::try_from(held).unwrap();
            assert!(
                held <= DECODE_AHEAD_MAX_BYTES + DECODER,
                "{compression:?}: the read-ahead holds {held} bytes, more than {DECODE_AHEAD_MAX_BYTES} and \
                 {DECODER} for the decoder"
            );
            assert!(
                largest <= DECODE_AHEAD_MAX_BYTES,
                "{compression:?}: {largest} bytes allocated at once"
            );
            eprintln!("{compression:?}: {ahead} empty records read ahead into {held} bytes");
        }
    }

    /// A fetch whose next compressed batch follows a batch the cursor skips (a
    /// control batch, read and dropped, or an aborted transaction's, dropped
    /// unread under READ_COMMITTED) waits for that batch's running decoding in
    /// `fetch_records`, returning control to its caller, rather than reading
    /// the batch itself. The decoding is started once the cursor stands
    /// before the skipped batch, and held running on the pool until well
    /// after the call is polled, so a call that did not wait would come back
    /// done.
    #[test]
    fn test_a_batch_after_a_skipped_batch_is_awaited_not_blocked_on() {
        const PRODUCER_ID: i64 = 42;
        let config = |isolation| make_fetch_config(isolation, true);
        for compression in pooled_codecs() {
            let first = new_multi_batch_records(0, 1, 3, compression.clone());
            let control = {
                let mut buf = first.clone();
                buf.extend_from_slice(&marker_batch(3, 1, PRODUCER_ID, ControlRecordType::Commit));
                let second_start = buf.len();
                buf.extend_from_slice(&new_multi_batch_records(4, 1, 3, compression.clone()));
                (buf, second_start, IsolationLevel::ReadUncommitted, None, 4)
            };
            let aborted = {
                let mut buf = first.clone();
                buf.extend_from_slice(&batch_full(3, 2, PRODUCER_ID, true, false));
                let second_start = buf.len();
                buf.extend_from_slice(&new_multi_batch_records(5, 1, 3, compression.clone()));
                buf.extend_from_slice(&marker_batch(8, 1, PRODUCER_ID, ControlRecordType::Abort));
                (buf, second_start, IsolationLevel::ReadCommitted, Some(3), 5)
            };
            for (buf, second_start, isolation, aborted_from, second) in [control, aborted] {
                let partition_data = match aborted_from {
                    Some(first_offset) => partition_data_with_aborted_txn(buf, PRODUCER_ID, first_offset),
                    None => {
                        let mut partition_data = PartitionData::new();
                        partition_data.set_records(Some(bytes::Bytes::from(buf)));
                        partition_data
                    },
                };
                let mut cf = reading_ahead(CompletedFetch::with_full(
                    make_subscriptions(),
                    Arc::new(BufferSupplier::create()),
                    tp("test", 0),
                    partition_data,
                    test_aggregator(),
                    0,
                ));
                cf.claims_unstarted_decodes = true;
                settle_decode_ahead(&cf);
                let config = config(isolation);
                let read = cf
                    .fetch_records_now::<usize, usize>(&config, &LenDeserializer, &LenDeserializer, 3)
                    .expect("the batch is valid");
                assert_eq!(
                    vec![0, 1, 2],
                    read.iter().map(ConsumerRecord::offset).collect::<Vec<_>>(),
                    "{compression:?} {isolation:?}"
                );
                assert!(
                    cf.decode_ahead.is_empty(),
                    "{compression:?} {isolation:?}: the window ends there"
                );
                // The batch after the skipped one decoding, held running.
                let gate = Arc::new(DecodeGate::default());
                {
                    let buffer = cf.cursor.as_ref().expect("a batch was installed").memory_records.buffer_bytes();
                    let batch = DecodeAhead::decodable(buffer, second_start).expect("a compressed batch");
                    let slot = cf
                        .decode_budget
                        .as_ref()
                        .and_then(|budget| budget.try_acquire())
                        .expect("a free slot");
                    with_decode_hook(gate.hook(), || {
                        DecodeAhead::start_chunk(
                            buffer,
                            vec![(second_start, batch)],
                            &cf.decompression_buffer_supplier,
                            slot,
                            &mut cf.decode_ahead,
                        );
                    });
                }
                gate.wait_entered();
                let (release, released) = std::sync::mpsc::channel::<()>();
                let releaser = {
                    let gate = Arc::clone(&gate);
                    std::thread::spawn(move || {
                        let _ = released.recv_timeout(std::time::Duration::from_secs(2));
                        gate.release();
                    })
                };
                let mut out = Vec::new();
                let pending = {
                    let call = cf.fetch_records(&config, &LenDeserializer, &LenDeserializer, 10, &mut out);
                    futures_util::FutureExt::now_or_never(call).is_none()
                };
                release.send(()).expect("the releaser waits");
                releaser.join().unwrap();
                assert!(pending, "{compression:?} {isolation:?}: the call waits for the decoding");
                assert!(out.is_empty(), "{compression:?} {isolation:?}");
                let rest = cf
                    .fetch_records_now::<usize, usize>(&config, &LenDeserializer, &LenDeserializer, 10)
                    .expect("the batch is valid");
                assert_eq!(
                    (second..second + 3).collect::<Vec<i64>>(),
                    rest.iter().map(ConsumerRecord::offset).collect::<Vec<_>>(),
                    "{compression:?} {isolation:?}"
                );
                assert_eq!(
                    2, cf.decoded_ahead_batches,
                    "{compression:?} {isolation:?}: the batch after the skipped one was decoded ahead"
                );
                assert_eq!(0, cf.decodes_claimed, "{compression:?} {isolation:?}: by the pool");
            }
        }
    }

    /// A latch a decoding's test hook ([`NEXT_DECODE_HOOK`]) stops on: the
    /// hook marks it entered and waits until the test releases it.
    #[derive(Default)]
    struct DecodeGate {
        /// (entered, released).
        state: Mutex<(bool, bool)>,
        changed: Condvar,
    }

    impl DecodeGate {
        /// The hook: marks the gate entered and waits for its release.
        fn hook(self: &Arc<Self>) -> Arc<dyn Fn() + Send + Sync> {
            let gate = Arc::clone(self);
            Arc::new(move || {
                let mut state = gate.state.lock().unwrap();
                state.0 = true;
                gate.changed.notify_all();
                while !state.1 {
                    state = gate.changed.wait(state).unwrap();
                }
            })
        }

        fn wait_entered(&self) {
            let mut state = self.state.lock().unwrap();
            while !state.0 {
                state = self.changed.wait(state).unwrap();
            }
        }

        fn release(&self) {
            self.state.lock().unwrap().1 = true;
            self.changed.notify_all();
        }
    }

    /// Runs `create` with `hook` as the hook of the decodings it starts on
    /// this thread ([`NEXT_DECODE_HOOK`]), and none afterwards.
    fn with_decode_hook<R>(hook: Arc<dyn Fn() + Send + Sync>, create: impl FnOnce() -> R) -> R {
        NEXT_DECODE_HOOK.with(|next| *next.borrow_mut() = Some(hook));
        let created = create();
        NEXT_DECODE_HOOK.with(|next| *next.borrow_mut() = None);
        created
    }

    /// The decoding input of the compressed batch `buf`, as
    /// [`DecodeAhead::start`] builds it.
    fn decode_input(buf: &[u8]) -> DecodeInput {
        let batch = DefaultRecordBatchRef::new(buf).expect("a valid batch");
        DecodeInput {
            batch: bytes::Bytes::copy_from_slice(buf),
            compression_type: batch.try_compression_type().expect("a known codec"),
            magic: batch.magic(),
            records_count: batch.records_count(),
        }
    }

    /// The stream installed by the cursor, when the current batch is compressed.
    fn installed_stream(cf: &CompletedFetch) -> &RecordStream {
        match &cf.cursor.as_ref().expect("a cursor").record_source {
            RecordSource::Stream(stream) => stream,
            other => panic!("not a compressed batch: {other:?}"),
        }
    }

    /// Every batch of a compressed fetch is decoded ahead of the cursor, by
    /// one job started at the fetch's creation for its run of batches as one
    /// chunk, and every record comes out once, in order.
    #[test]
    fn test_every_compressed_batch_of_a_fetch_is_decoded_ahead() {
        for compression in pooled_codecs() {
            let mut cf = new_completed_fetch(0, new_multi_batch_records(0, 4, 3, compression.clone()));
            assert_eq!(
                1, cf.decodes_started,
                "{compression:?}: the whole run from the fetch's creation"
            );
            let read = fetch_all_lengths(&mut cf, 2);
            assert_eq!(
                (0..12).collect::<Vec<i64>>(),
                read.iter().map(|&(offset, _)| offset).collect::<Vec<_>>(),
                "{compression:?}"
            );
            assert_eq!(1, cf.decodes_started, "{compression:?}: no other job");
            assert_eq!(4, cf.decoded_ahead_batches, "{compression:?}: each by the pool");
            assert_eq!(0, cf.decodes_claimed, "{compression:?}");
        }
    }

    /// `records` in a fetch given `budget`, its first batch's decoding started
    /// when the budget allows it.
    fn fetch_with_budget(records: Vec<u8>, budget: &Arc<DecodeBudget>) -> CompletedFetch {
        let mut cf = new_completed_fetch_reading_inline(0, records, Arc::new(BufferSupplier::create()));
        cf.set_decode_budget(Arc::clone(budget));
        cf.maybe_start_decode_ahead();
        cf
    }

    /// Reads `cf` to its end or its fault: the offsets returned, and the
    /// cause of the fault, if any.
    fn read_to_end_or_fault(cf: &mut CompletedFetch) -> (Vec<i64>, Option<String>) {
        let config = make_fetch_config(IsolationLevel::ReadUncommitted, true);
        let mut offsets = Vec::new();
        loop {
            match cf.fetch_records_now::<usize, usize>(&config, &LenDeserializer, &LenDeserializer, 10) {
                Ok(records) if records.is_empty() => return (offsets, None),
                Ok(records) => offsets.extend(records.iter().map(ConsumerRecord::offset)),
                Err(err) => return (offsets, Some(cause(&err).message().to_string())),
            }
        }
    }

    /// A compressed batch smaller on the wire than the budget's minimum
    /// ([`DECODE_AHEAD_MIN_GROUP_BYTES`] for a consumer) starts no decoding,
    /// takes no slot and does not count as wanting one, and the cursor reads
    /// it as it reads a fetch with no budget: the same records, and a fault at
    /// the same record. A batch of exactly the minimum is decoded ahead, with
    /// the same result.
    #[test]
    fn test_a_batch_below_the_minimum_size_is_read_by_the_cursor() {
        for compression in pooled_codecs() {
            // A valid batch, and one whose records end inside its second record.
            for buf in [
                new_multi_batch_records(0, 1, 3, compression.clone()),
                compressed_batch(2, 2, 3, &compression),
            ] {
                let size = buf.len();
                let mut inline = new_completed_fetch_reading_inline(0, buf.clone(), Arc::new(BufferSupplier::create()));
                let expected = read_to_end_or_fault(&mut inline);

                let below = DecodeBudget::with_slots_and_min_chunk_bytes(4, size);
                let mut cf = fetch_with_budget(buf.clone(), &below);
                assert_eq!(0, cf.decodes_started, "{compression:?}: nothing is decoded ahead");
                assert_eq!(4, below.free_slots_for_test(), "{compression:?}: no slot is taken");
                assert!(!cf.wants_decode_slot(), "{compression:?}");
                let buffer = FetchBuffer::with_decode_slots_and_min_chunk_bytes(4, size);
                buffer.add(new_completed_fetch_reading_inline(
                    0,
                    buf.clone(),
                    Arc::new(BufferSupplier::create()),
                ));
                assert_eq!(
                    0,
                    buffer.wanting_decode_slot_for_test(),
                    "{compression:?}: not counted as wanting a slot"
                );
                assert_eq!(expected, read_to_end_or_fault(&mut cf), "{compression:?}");
                assert_eq!(0, cf.decodes_started, "{compression:?}");
                assert_eq!(0, cf.decoded_ahead_batches, "{compression:?}");
                assert_eq!(4, below.free_slots_for_test(), "{compression:?}");

                let at = DecodeBudget::with_slots_and_min_chunk_bytes(4, size - 1);
                let mut cf = fetch_with_budget(buf, &at);
                assert_eq!(1, cf.decodes_started, "{compression:?}: decoded ahead at the minimum");
                settle_decode_ahead(&cf);
                assert_eq!(expected, read_to_end_or_fault(&mut cf), "{compression:?}");
                assert_eq!(1, cf.decoded_ahead_batches, "{compression:?}");
            }
        }
    }

    /// A fetch mixing small and large batches is split by the bytes, not the
    /// batches: its chunks follow the rule ([`DecodeRun`]), a small batch
    /// sharing a job with the large one after it, and every record is read
    /// once, in order, every batch from its chunk's job.
    #[test]
    fn test_a_fetch_mixing_small_and_large_batches_reads_every_record_in_order() {
        for compression in pooled_codecs() {
            // (records, large) per batch.
            let layout = [(1, false), (40, true), (1, false), (40, true), (40, true), (1, false)];
            let mut buf = Vec::new();
            let mut offset = 0;
            let mut smallest_large = usize::MAX;
            let mut largest_small = 0;
            let mut starts = Vec::new();
            for (records, large) in layout {
                let batch = new_multi_batch_records(offset, 1, records, compression.clone());
                starts.push(buf.len());
                if large {
                    smallest_large = smallest_large.min(batch.len());
                } else {
                    largest_small = largest_small.max(batch.len());
                }
                buf.extend_from_slice(&batch);
                offset += i64::from(records);
            }
            assert!(largest_small < smallest_large, "{compression:?}");
            let budget = DecodeBudget::with_policy(4, smallest_large, 4);
            let total = buf.len();
            let mut cf = fetch_with_budget(buf, &budget);
            let chunks = decoding_groups(&cf);
            assert_split(&chunks, &starts, total, 0, smallest_large, 4, &format!("{compression:?}"));
            assert!(chunks.iter().any(|chunk| chunk.len() > 1), "{compression:?}: {chunks:?}");
            assert_eq!(
                (0..offset).collect::<Vec<_>>(),
                fetch_all_lengths(&mut cf, 7)
                    .into_iter()
                    .map(|(offset, _)| offset)
                    .collect::<Vec<_>>(),
                "{compression:?}"
            );
            assert_eq!(chunks.len(), cf.decodes_started, "{compression:?}: a job per chunk");
            assert_eq!(6, cf.decoded_ahead_batches, "{compression:?}: every batch by the pool");
        }
    }

    /// `count` compressed batches of `records_per_batch` records each, from
    /// offset 0, and where each batch starts.
    fn batches_with_starts(count: i32, records_per_batch: i32, compression: &Compression) -> (Vec<u8>, Vec<usize>) {
        let mut buf = Vec::new();
        let mut starts = Vec::new();
        for n in 0..count {
            starts.push(buf.len());
            let base = i64::from(n * records_per_batch);
            buf.extend_from_slice(&new_multi_batch_records(base, 1, records_per_batch, compression.clone()));
        }
        (buf, starts)
    }

    /// Where the batches decoded ahead of `cf`'s cursor start, in the order
    /// they are held.
    fn decoding_starts(cf: &CompletedFetch) -> Vec<usize> {
        cf.decode_ahead.iter().map(|ahead| ahead.batch_start).collect()
    }

    /// A budget of `slots` slots decoding ahead every compressed batch as a
    /// chunk of its own, a fetch taking as many slots as it has batches.
    fn batch_budget(slots: usize) -> Arc<DecodeBudget> {
        DecodeBudget::with_slots(slots)
    }

    /// `records` in a fetch given `budget` and nothing decoded ahead yet.
    fn fetch_with_budget_not_started(records: Vec<u8>, budget: &Arc<DecodeBudget>) -> CompletedFetch {
        let mut cf = new_completed_fetch_reading_inline(0, records, Arc::new(BufferSupplier::create()));
        cf.set_decode_budget(Arc::clone(budget));
        cf
    }

    /// Starts the chunks of `cf`: the decoding of the batch its cursor
    /// installs next held by `gate`, then those after it, as many as the
    /// budget's free slots, unheld. Only one slot is left free for the first, so
    /// it alone starts with the gate's hook.
    fn start_window_with_front_held(cf: &mut CompletedFetch, budget: &Arc<DecodeBudget>, gate: &Arc<DecodeGate>) {
        let free = budget.free_slots_for_test();
        let held: Vec<DecodeSlot> = (1..free).map(|_| budget.try_acquire().expect("a free slot")).collect();
        with_decode_hook(gate.hook(), || cf.maybe_start_decode_ahead());
        assert_eq!(1, cf.decode_ahead.len(), "the first decoding alone is held");
        drop(held);
        cf.maybe_start_decode_ahead();
        gate.wait_entered();
    }

    /// Waits until the budget has `slots` free slots again.
    fn wait_for_free_slots(budget: &DecodeBudget, slots: usize) {
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
        while budget.free_slots_for_test() != slots {
            assert!(
                std::time::Instant::now() < deadline,
                "{} slots free, not {slots}",
                budget.free_slots_for_test()
            );
            std::thread::yield_now();
        }
    }

    /// A fetch, before it is read and while it is, decodes as many chunks
    /// ahead as it gets slots, here a batch each, in batch order from the one
    /// its cursor installs next; another starts as soon as the cursor takes
    /// the first. Every record comes out once, in offset order, and every
    /// slot comes back.
    #[test]
    fn test_a_fetch_decodes_ahead_as_many_chunks_as_it_gets_slots() {
        let config = make_fetch_config(IsolationLevel::ReadUncommitted, true);
        for compression in pooled_codecs() {
            let (buf, starts) = batches_with_starts(6, 3, &compression);
            let budget = batch_budget(4);
            let mut cf = fetch_with_budget(buf, &budget);
            assert_eq!(
                starts[0..4].to_vec(),
                decoding_starts(&cf),
                "{compression:?}: four before it is read"
            );
            let mut read = cf
                .fetch_records_now::<usize, usize>(&config, &LenDeserializer, &LenDeserializer, 1)
                .expect("the records are valid");
            assert_eq!(
                starts[1..5].to_vec(),
                decoding_starts(&cf),
                "{compression:?}: four in flight once the first is installed"
            );
            assert_eq!(5, cf.decodes_started, "{compression:?}");
            assert_eq!(0, budget.free_slots_for_test(), "{compression:?}: a slot each");
            // The rest of the first batch and the first record of the second.
            read.extend(
                cf.fetch_records_now::<usize, usize>(&config, &LenDeserializer, &LenDeserializer, 3)
                    .expect("the records are valid"),
            );
            assert_eq!(
                starts[2..6].to_vec(),
                decoding_starts(&cf),
                "{compression:?}: a fifth started when the first was taken"
            );
            assert_eq!(6, cf.decodes_started, "{compression:?}");
            let offsets: Vec<i64> = read
                .iter()
                .map(ConsumerRecord::offset)
                .chain(fetch_all_lengths(&mut cf, 4).into_iter().map(|(offset, _)| offset))
                .collect();
            assert_eq!((0..18).collect::<Vec<i64>>(), offsets, "{compression:?}");
            assert_eq!(6, cf.decoded_ahead_batches, "{compression:?}");
            assert_eq!(4, budget.free_slots_for_test(), "{compression:?}: every slot is back");
        }
    }

    /// Decodings that finish before the one the cursor needs first wait in
    /// their slots: `fetch_records` waits for that first one only, and a call
    /// dropped while it waits loses nothing, the next call returning every
    /// record once, in order.
    #[test]
    fn test_decodings_finishing_out_of_order_are_consumed_in_order() {
        let config = make_fetch_config(IsolationLevel::ReadUncommitted, true);
        for compression in pooled_codecs() {
            let (buf, starts) = batches_with_starts(6, 3, &compression);
            let budget = batch_budget(4);
            let mut cf = fetch_with_budget_not_started(buf, &budget);
            let gate = Arc::new(DecodeGate::default());
            start_window_with_front_held(&mut cf, &budget, &gate);
            assert_eq!(starts[..4].to_vec(), decoding_starts(&cf), "{compression:?}");
            for ahead in cf.decode_ahead.iter().skip(1) {
                block_on(ahead.pending.wait());
            }
            assert!(!cf.decode_ahead[0].pending.is_done(), "{compression:?}: the first is held");
            {
                let mut out = Vec::new();
                let call = cf.fetch_records(&config, &LenDeserializer, &LenDeserializer, 10, &mut out);
                assert!(
                    futures_util::FutureExt::now_or_never(call).is_none(),
                    "{compression:?}: the call waits for the first decoding, though the others are done"
                );
                assert!(out.is_empty(), "{compression:?}");
            }
            assert_eq!(starts[..4].to_vec(), decoding_starts(&cf), "{compression:?}: nothing was lost");
            gate.release();
            assert_eq!(
                (0..18).collect::<Vec<i64>>(),
                fetch_all_lengths(&mut cf, 4)
                    .into_iter()
                    .map(|(offset, _)| offset)
                    .collect::<Vec<_>>(),
                "{compression:?}"
            );
            assert_eq!(6, cf.decoded_ahead_batches, "{compression:?}");
        }
    }

    /// Queues the decoding of the batch `cf`'s cursor installs next, in a
    /// slot of `cf`'s budget, as the pool would hold it when its threads are
    /// all busy: started on no pool thread. The returned handle is the pool
    /// job's, run by the test when it chooses ([`ChunkDecode::run`]).
    /// `hook` is the decoding's test hook.
    fn queue_decoding_not_started(cf: &mut CompletedFetch, hook: Arc<dyn Fn() + Send + Sync>) -> Arc<ChunkDecode> {
        let (batch_start, batch) = cf.decode_target(false).expect("a batch to decode");
        let slot = cf
            .decode_budget
            .as_ref()
            .and_then(|budget| budget.try_acquire())
            .expect("a free slot");
        let buffer = match &cf.cursor {
            Some(cursor) => cursor.memory_records.buffer_bytes(),
            None => cf.partition_data.records.as_ref().expect("the records"),
        };
        let input = DecodeAhead::input(buffer, batch_start, &batch);
        let pool = Arc::clone(&cf.decompression_buffer_supplier);
        let pending = Arc::new(with_decode_hook(hook, || ChunkDecode::new(vec![input], pool, Some(slot))));
        cf.decode_ahead.push_back(DecodeAhead {
            batch_start,
            size: batch.size,
            last_of_chunk: true,
            index: 0,
            pending: Arc::clone(&pending),
        });
        pending
    }

    /// A hook counting the decodings that ran it, and the count.
    fn counting_hook() -> (Arc<dyn Fn() + Send + Sync>, Arc<std::sync::atomic::AtomicUsize>) {
        let count = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let counted = Arc::clone(&count);
        let hook: Arc<dyn Fn() + Send + Sync> = Arc::new(move || {
            counted.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        });
        (hook, count)
    }

    /// When the cursor reaches a batch whose decoding no pool thread has
    /// started, the pool being busy, it claims the decoding and reads the
    /// batch itself rather than waiting: `fetch_records` returns without
    /// waiting, the decoding's slot is back for the next batch, and the
    /// records, and a fault, come out as when the fetch decodes nothing
    /// ahead. The pool job that later finds the decoding claimed does
    /// nothing.
    #[test]
    fn test_a_decoding_no_pool_thread_started_is_read_by_the_cursor() {
        let config = make_fetch_config(IsolationLevel::ReadUncommitted, true);
        for compression in pooled_codecs() {
            // Valid batches, and a batch whose records end inside its second
            // record, after a valid one.
            let (valid, _) = batches_with_starts(3, 3, &compression);
            let faulting = {
                let mut buf = new_multi_batch_records(0, 1, 3, compression.clone());
                let second = batch_with_overridden_record_count(3, 2, 2);
                let records = &second[RecordBatch::RECORD_BATCH_OVERHEAD..second.len() - 3];
                buf.extend_from_slice(&compressed_batch_with_records(&second, &[records], &compression));
                buf
            };
            for buf in [valid, faulting] {
                let mut inline = new_completed_fetch_reading_inline(0, buf.clone(), Arc::new(BufferSupplier::create()));
                let expected = read_to_end_or_fault(&mut inline);

                let budget = batch_budget(1);
                let mut cf = fetch_with_budget_not_started(buf, &budget);
                cf.claims_unstarted_decodes = true;
                let (hook, ran) = counting_hook();
                let job = queue_decoding_not_started(&mut cf, hook);
                assert_eq!(
                    0,
                    budget.free_slots_for_test(),
                    "{compression:?}: the queued decoding holds the slot"
                );
                let mut out = Vec::new();
                let returned = {
                    let call = cf.fetch_records(&config, &LenDeserializer, &LenDeserializer, 1, &mut out);
                    futures_util::FutureExt::now_or_never(call)
                };
                assert!(returned.is_some(), "{compression:?}: the call does not wait for the pool");
                assert_eq!(1, cf.decodes_claimed, "{compression:?}: the cursor claimed the decoding");
                assert_eq!(0, cf.decoded_ahead_batches, "{compression:?}: not read by the pool");
                assert_eq!(1, cf.decodes_started, "{compression:?}: the next batch got the slot back");
                assert_eq!(0, budget.free_slots_for_test(), "{compression:?}: the slot, the next batch's");

                // The pool job, run late, finds the decoding claimed.
                job.run();
                assert_eq!(
                    0,
                    ran.load(std::sync::atomic::Ordering::SeqCst),
                    "{compression:?}: nothing decoded"
                );
                assert!(matches!(job.lock().phase, ChunkPhase::GivenUp), "{compression:?}");
                assert_eq!(0, budget.free_slots_for_test(), "{compression:?}: no slot given back twice");

                let (mut offsets, fault) = read_to_end_or_fault(&mut cf);
                offsets.splice(0..0, out.iter().map(ConsumerRecord::offset));
                assert_eq!(expected, (offsets, fault), "{compression:?}");
                drop(cf);
                wait_for_free_slots(&budget, 1);
            }
        }
    }

    /// When the cursor reaches a batch whose decoding a pool thread runs,
    /// `fetch_records` waits for it rather than claiming it, and the records,
    /// and a fault, come out as when the fetch decodes nothing ahead.
    #[test]
    fn test_a_running_decoding_is_awaited_by_the_cursor() {
        let config = make_fetch_config(IsolationLevel::ReadUncommitted, true);
        for compression in pooled_codecs() {
            let (valid, _) = batches_with_starts(3, 3, &compression);
            let faulting = compressed_batch(2, 2, 3, &compression);
            for buf in [valid, faulting] {
                let mut inline = new_completed_fetch_reading_inline(0, buf.clone(), Arc::new(BufferSupplier::create()));
                let expected = read_to_end_or_fault(&mut inline);

                let budget = batch_budget(1);
                let mut cf = fetch_with_budget_not_started(buf, &budget);
                cf.claims_unstarted_decodes = true;
                let gate = Arc::new(DecodeGate::default());
                start_window_with_front_held(&mut cf, &budget, &gate);
                {
                    let mut out = Vec::new();
                    let call = cf.fetch_records(&config, &LenDeserializer, &LenDeserializer, 10, &mut out);
                    assert!(
                        futures_util::FutureExt::now_or_never(call).is_none(),
                        "{compression:?}: the call waits for the running decoding"
                    );
                    assert!(out.is_empty(), "{compression:?}");
                }
                gate.release();
                let first = cf
                    .fetch_records_now::<usize, usize>(&config, &LenDeserializer, &LenDeserializer, 1)
                    .expect("the first record is valid");
                assert_eq!(1, cf.decoded_ahead_batches, "{compression:?}");
                assert_eq!(0, cf.decodes_claimed, "{compression:?}: decoded on the pool");
                let (mut offsets, fault) = read_to_end_or_fault(&mut cf);
                offsets.splice(0..0, first.iter().map(ConsumerRecord::offset));
                assert_eq!(expected, (offsets, fault), "{compression:?}");
            }
        }
    }

    /// A batch in the middle of the window that fails its checksum, or its
    /// decoding, fails at the same record as when the fetch decodes nothing
    /// ahead, nothing after it is returned, and the decodings after it give
    /// their slots back.
    #[cfg(feature = "gzip")]
    #[test]
    fn test_a_corrupt_batch_in_the_window_fails_where_it_fails_without_one() {
        for compression in codecs() {
            for resign in [false, true] {
                let (mut buf, starts) = batches_with_starts(6, 3, &compression);
                // Garbled as a gzip batch, whatever its codec was.
                buf[starts[2] + RecordBatch::ATTRIBUTES_OFFSET + 1] &= !0x07;
                garble_as_compressed(&mut buf[starts[2]..starts[3]]);
                if resign {
                    recompute_crc(&mut buf[starts[2]..starts[3]]);
                }
                let mut inline = new_completed_fetch_reading_inline(0, buf.clone(), Arc::new(BufferSupplier::create()));
                let expected = read_to_end_or_fault(&mut inline);
                assert_eq!((0..6).collect::<Vec<i64>>(), expected.0, "{compression:?} resign={resign}");
                assert!(expected.1.is_some(), "{compression:?} resign={resign}");

                let budget = batch_budget(4);
                let mut cf = fetch_with_budget(buf, &budget);
                assert_eq!(expected, read_to_end_or_fault(&mut cf), "{compression:?} resign={resign}");
                assert_eq!(
                    (Vec::new(), expected.1.clone()),
                    read_to_end_or_fault(&mut cf),
                    "{compression:?} resign={resign}: nothing after it"
                );
                assert!(cf.decode_ahead.is_empty(), "{compression:?} resign={resign}");
                wait_for_free_slots(&budget, 4);
                assert!(
                    !cf.wants_decode_slot(),
                    "{compression:?} resign={resign}: none is started again"
                );
            }
        }
    }

    /// An aborted batch in the middle of the window is skipped under
    /// READ_COMMITTED, its decoding dropped unseen, and the batches after it
    /// are read from theirs.
    #[cfg(feature = "gzip")]
    #[test]
    fn test_an_aborted_batch_in_the_window_is_skipped() {
        const PRODUCER_ID: i64 = 42;
        for compression in pooled_codecs() {
            let mut buf = new_multi_batch_records(0, 2, 3, compression.clone());
            let aborted_start = buf.len();
            buf.extend_from_slice(&batch_full(6, 2, PRODUCER_ID, true, false));
            garble_as_compressed(&mut buf[aborted_start..]);
            recompute_crc(&mut buf[aborted_start..]);
            buf.extend_from_slice(&new_multi_batch_records(8, 2, 3, compression.clone()));
            let budget = batch_budget(4);
            let mut cf = CompletedFetch::with_full(
                make_subscriptions(),
                Arc::new(BufferSupplier::create()),
                tp("test", 0),
                partition_data_with_aborted_txn(buf, PRODUCER_ID, 6),
                test_aggregator(),
                0,
            );
            cf.set_decode_budget(Arc::clone(&budget));
            cf.maybe_start_decode_ahead();
            let config = make_fetch_config(IsolationLevel::ReadCommitted, true);
            let mut offsets = Vec::new();
            loop {
                let records = cf
                    .fetch_records_now::<usize, usize>(&config, &LenDeserializer, &LenDeserializer, 2)
                    .expect("the aborted batch is skipped");
                if records.is_empty() {
                    break;
                }
                offsets.extend(records.iter().map(ConsumerRecord::offset));
            }
            assert_eq!(vec![0, 1, 2, 3, 4, 5, 8, 9, 10, 11, 12, 13], offsets, "{compression:?}");
            assert_eq!(
                5, cf.decodes_started,
                "{compression:?}: the aborted batch was decoded ahead too"
            );
            assert_eq!(4, cf.decoded_ahead_batches, "{compression:?}: and dropped unseen");
            wait_for_free_slots(&budget, 4);
        }
    }

    /// The cursor starts no decoding for the batch it installs in the same
    /// call when nothing is decoded ahead: it reads that batch itself and the
    /// window starts at the batch after it, so no pool thread is woken for a
    /// job the cursor would claim at once.
    #[test]
    fn test_no_decoding_is_started_for_the_batch_the_cursor_installs_now() {
        let config = make_fetch_config(IsolationLevel::ReadUncommitted, true);
        for compression in pooled_codecs() {
            let (buf, starts) = batches_with_starts(4, 3, &compression);
            let budget = batch_budget(4);
            let mut cf = fetch_with_budget_not_started(buf, &budget);
            cf.claims_unstarted_decodes = true;
            let read = cf
                .fetch_records_now::<usize, usize>(&config, &LenDeserializer, &LenDeserializer, 1)
                .expect("the records are valid");
            assert_eq!(
                vec![0],
                read.iter().map(ConsumerRecord::offset).collect::<Vec<_>>(),
                "{compression:?}"
            );
            assert_eq!(
                starts[1..].to_vec(),
                decoding_starts(&cf),
                "{compression:?}: the window starts after it"
            );
            assert_eq!(
                (3, 0, 0),
                (cf.decodes_started, cf.decoded_ahead_batches, cf.decodes_claimed),
                "{compression:?}: the first batch was read by the cursor, with no job started for it"
            );
            settle_decode_ahead(&cf);
            assert_eq!(
                (1..12).collect::<Vec<i64>>(),
                fetch_all_lengths(&mut cf, 4)
                    .into_iter()
                    .map(|(offset, _)| offset)
                    .collect::<Vec<_>>(),
                "{compression:?}"
            );
            assert_eq!((3, 0), (cf.decoded_ahead_batches, cf.decodes_claimed), "{compression:?}");
        }
    }

    /// After a batch the cursor skips as aborted under READ_COMMITTED, when
    /// that batch ended the window (here, being uncompressed), the cursor
    /// reads the batch after it itself, with no job started for it, and the
    /// window resumes from the batch after that one, which the pool decodes.
    #[test]
    fn test_the_window_resumes_past_the_batch_after_a_skipped_batch() {
        const PRODUCER_ID: i64 = 42;
        let config = make_fetch_config(IsolationLevel::ReadCommitted, true);
        for compression in pooled_codecs() {
            let mut buf = new_multi_batch_records(0, 1, 3, compression.clone());
            buf.extend_from_slice(&batch_full(3, 2, PRODUCER_ID, true, false));
            buf.extend_from_slice(&new_multi_batch_records(5, 1, 3, compression.clone()));
            let last_start = buf.len();
            buf.extend_from_slice(&new_multi_batch_records(8, 1, 3, compression.clone()));
            let budget = batch_budget(4);
            let mut cf = CompletedFetch::with_full(
                make_subscriptions(),
                Arc::new(BufferSupplier::create()),
                tp("test", 0),
                partition_data_with_aborted_txn(buf, PRODUCER_ID, 3),
                test_aggregator(),
                0,
            );
            cf.set_decode_budget(Arc::clone(&budget));
            cf.claims_unstarted_decodes = true;
            let read = cf
                .fetch_records_now::<usize, usize>(&config, &LenDeserializer, &LenDeserializer, 4)
                .expect("the aborted batch is skipped");
            assert_eq!(
                vec![0, 1, 2, 5],
                read.iter().map(ConsumerRecord::offset).collect::<Vec<_>>(),
                "{compression:?}"
            );
            assert_eq!(
                vec![last_start],
                decoding_starts(&cf),
                "{compression:?}: the window resumes after it"
            );
            assert_eq!(
                (1, 0, 0),
                (cf.decodes_started, cf.decoded_ahead_batches, cf.decodes_claimed),
                "{compression:?}: the batch after the skipped one was read by the cursor, with no job started for it"
            );
            settle_decode_ahead(&cf);
            let rest = cf
                .fetch_records_now::<usize, usize>(&config, &LenDeserializer, &LenDeserializer, 10)
                .expect("the batches are valid");
            assert_eq!(
                (6..11).collect::<Vec<i64>>(),
                rest.iter().map(ConsumerRecord::offset).collect::<Vec<_>>(),
                "{compression:?}"
            );
            assert_eq!(
                (1, 0),
                (cf.decoded_ahead_batches, cf.decodes_claimed),
                "{compression:?}: by the pool"
            );
        }
    }

    /// A batch of `value_size` random bytes, one record at `base_offset`,
    /// compressed with `compression`, which can hardly shrink it.
    fn incompressible_batch(base_offset: i64, value_size: usize, compression: &Compression) -> Vec<u8> {
        let mut state = 0x2545_f491_4f6c_dd1d_u64 ^ base_offset as u64;
        let value: Vec<u8> = (0..value_size)
            .map(|_| {
                state ^= state << 13;
                state ^= state >> 7;
                state ^= state << 17;
                state as u8
            })
            .collect();
        let mut builder = MemoryRecords::builder_with_initial_capacity_magic(
            value_size + 512,
            RecordBatch::MAGIC_VALUE_V2,
            Compression::none().build(),
            TimestampType::CreateTime,
            base_offset,
        );
        builder.append_with_offset_bytes(base_offset, 0, None, Some(&value));
        compressed_by_record(builder.build().buffer(), compression)
    }

    /// Checks `chunks`, the batches of each chunk by where they start, against
    /// the split of the run from `run_start` to `end` of a fetch whose
    /// batches start at `starts`, under a floor of `min_chunk_bytes` and at
    /// most `max_chunks` chunks: `max(total / P, floor)` bytes a chunk,
    /// `total / chunk_size` chunks, each but the last ending at the first
    /// batch boundary at or past the next mark after its start, the last
    /// taking the rest.
    fn assert_split(
        chunks: &[Vec<usize>],
        starts: &[usize],
        end: usize,
        run_start: usize,
        min_chunk_bytes: usize,
        max_chunks: usize,
        context: &str,
    ) {
        let total = end - run_start;
        let chunk_size = (total / max_chunks).max(min_chunk_bytes).max(1);
        let count = (total / chunk_size).clamp(1, max_chunks);
        assert_eq!(count, chunks.len(), "{context}: {chunks:?}, chunks of {chunk_size} bytes");
        let boundary_after = |start: usize| starts.iter().copied().find(|&next| next > start).unwrap_or(end);
        let mut chunk_start = run_start;
        for (index, chunk) in chunks.iter().enumerate() {
            assert_eq!(Some(&chunk_start), chunk.first(), "{context}: chunk {index} of {chunks:?}");
            for pair in chunk.windows(2) {
                assert_eq!(boundary_after(pair[0]), pair[1], "{context}: consecutive batches {chunks:?}");
            }
            let last = *chunk.last().expect("a batch");
            let chunk_end = boundary_after(last);
            if index + 1 < count {
                let mark = run_start + ((chunk_start - run_start) / chunk_size + 1) * chunk_size;
                assert!(
                    chunk_end >= mark && last < mark,
                    "{context}: chunk {index} of {chunks:?} and mark {mark}"
                );
            } else {
                assert_eq!(end, chunk_end, "{context}: the last chunk takes the rest, {chunks:?}");
            }
            chunk_start = chunk_end;
        }
    }

    /// A consumer's fetch buffer ([`FetchBuffer::new`], whose budget is
    /// [`DecodeBudget::for_consumer`]) decodes ahead a compressed batch of
    /// more than [`DECODE_AHEAD_MIN_CHUNK_BYTES`] on the wire and not one of
    /// exactly that, and splits a fetch into up to
    /// [`DECODE_AHEAD_MAX_CHUNKS`] chunks, as the pool's threads allow,
    /// whether it is queued or being read.
    #[test]
    fn test_a_consumers_fetch_buffer_decodes_ahead_by_the_production_policy() {
        assert_eq!(64 * 1024, DECODE_AHEAD_MIN_CHUNK_BYTES);
        assert_eq!(4, DECODE_AHEAD_MAX_CHUNKS);
        let compression = codecs().remove(0);
        // The largest value whose batch is at most the floor on the wire.
        let (mut below, mut above) = (DECODE_AHEAD_MIN_CHUNK_BYTES / 2, 2 * DECODE_AHEAD_MIN_CHUNK_BYTES);
        while above - below > 1 {
            let middle = (below + above) / 2;
            if incompressible_batch(0, middle, &compression).len() > DECODE_AHEAD_MIN_CHUNK_BYTES {
                above = middle;
            } else {
                below = middle;
            }
        }
        let at_floor = incompressible_batch(0, below, &compression);
        let past_floor = incompressible_batch(0, above, &compression);
        assert!(at_floor.len() <= DECODE_AHEAD_MIN_CHUNK_BYTES, "{}", at_floor.len());
        assert!(DECODE_AHEAD_MIN_CHUNK_BYTES - at_floor.len() < 64, "{}", at_floor.len());
        assert!(past_floor.len() > DECODE_AHEAD_MIN_CHUNK_BYTES, "{}", past_floor.len());
        for (buf, decoded) in [(at_floor, 0), (past_floor, 1)] {
            let size = buf.len();
            let buffer = FetchBuffer::new();
            buffer.add(new_completed_fetch_reading_inline(0, buf, Arc::new(BufferSupplier::create())));
            let mut cf = buffer.poll().expect("a fetch");
            settle_decode_ahead(&cf);
            assert_eq!(decoded, cf.decodes_started, "a batch of {size} bytes on the wire");
            assert_eq!(1, fetch_all_lengths(&mut cf, 10).len(), "{size}");
            assert_eq!(decoded, cf.decoded_ahead_batches, "{size}");
        }
        let threads = cpu_pool::thread_count();
        let chunks = DECODE_AHEAD_MAX_CHUNKS.min(threads);
        {
            let budget = DecodeBudget::for_consumer();
            assert_eq!(
                (threads, DECODE_AHEAD_MIN_CHUNK_BYTES, chunks.max(1)),
                (budget.free_slots_for_test(), budget.min_chunk_bytes, budget.max_chunks),
                "the consumer's budget"
            );
        }
        // A queued fetch of small batches is split into its chunks at once.
        let batches: Vec<Vec<u8>> = (0..30)
            .map(|offset| incompressible_batch(offset, 40 * 1024, &compression))
            .collect();
        let starts: Vec<usize> = batches
            .iter()
            .scan(0, |start, batch| {
                let at = *start;
                *start += batch.len();
                Some(at)
            })
            .collect();
        let buf = batches.concat();
        let total = buf.len();
        assert!(total > DECODE_AHEAD_MAX_CHUNKS * DECODE_AHEAD_MIN_CHUNK_BYTES, "{total}");
        let buffer = FetchBuffer::new();
        buffer.add(new_completed_fetch_reading_inline(0, buf, Arc::new(BufferSupplier::create())));
        let mut cf = buffer.poll().expect("a fetch");
        if threads > 0 {
            assert_split(
                &decoding_groups(&cf),
                &starts,
                total,
                0,
                DECODE_AHEAD_MIN_CHUNK_BYTES,
                chunks,
                &format!("{threads} pool threads"),
            );
        }
        assert_eq!(decoding_groups(&cf).len(), cf.decodes_started, "one job per chunk");
        assert_eq!(
            (0..30).collect::<Vec<i64>>(),
            fetch_all_lengths(&mut cf, 7)
                .into_iter()
                .map(|(offset, _)| offset)
                .collect::<Vec<_>>()
        );
        if threads > 0 {
            assert!(
                cf.decodes_started < cf.decoded_ahead_batches,
                "fewer jobs than batches: {} jobs, {} batches",
                cf.decodes_started,
                cf.decoded_ahead_batches
            );
        }
    }

    /// Small batches of one size, with a floor of one batch and up to four
    /// chunks: ten batches split by `10 * size / 4` bytes a chunk, marks at
    /// 2.5, 5 and 7.5 batches, into chunks of 3, 2, 3 and 2 batches, each
    /// ending at the first batch boundary at or past its mark, the last
    /// taking the rest. A queued fetch starts them all at once, one job and
    /// one slot each, and reads every record from them.
    #[test]
    fn test_a_queued_fetch_starts_all_its_chunks() {
        for compression in pooled_codecs() {
            let (buf, starts, size) = same_size_batches(10, &compression);
            let mut inline = new_completed_fetch_reading_inline(0, buf.clone(), Arc::new(BufferSupplier::create()));
            let expected = fetch_all_lengths(&mut inline, 2);
            let budget = DecodeBudget::with_policy(6, size, 4);
            let buffer = FetchBuffer::with_decode_budget_for_test(Arc::clone(&budget));
            buffer.add(new_completed_fetch_reading_inline(
                0,
                buf.clone(),
                Arc::new(BufferSupplier::create()),
            ));
            let chunks = buffer.has_completed_fetches(|cf| {
                assert_eq!(4, cf.decodes_started, "{compression:?}");
                assert_eq!(
                    vec![
                        starts[0..3].to_vec(),
                        starts[3..5].to_vec(),
                        starts[5..8].to_vec(),
                        starts[8..10].to_vec()
                    ],
                    decoding_groups(cf),
                    "{compression:?}"
                );
                assert_split(
                    &decoding_groups(cf),
                    &starts,
                    buf.len(),
                    0,
                    size,
                    4,
                    &format!("{compression:?}"),
                );
                false
            });
            assert!(!chunks, "{compression:?}");
            assert_eq!(2, budget.free_slots_for_test(), "{compression:?}: one slot per chunk");
            assert_eq!(0, buffer.wanting_decode_slot_for_test(), "{compression:?}: no chunk left");
            let mut cf = buffer.poll().expect("a fetch");
            assert_eq!(expected, fetch_all_lengths(&mut cf, 2), "{compression:?}");
            assert_eq!(
                (4, 10, 0, 0),
                (
                    cf.decodes_started,
                    cf.decoded_ahead_batches,
                    cf.decodes_claimed,
                    cf.decodes_left_to_cursor
                ),
                "{compression:?}: every batch from its chunk's job"
            );
            drop(cf);
            wait_for_free_slots(&budget, 6);
        }
    }

    /// A fetch is split into at most the budget's number of chunks however
    /// many slots are free, and a fetch of the floor or less into none.
    #[test]
    fn test_a_fetch_is_split_into_at_most_max_chunks() {
        for compression in pooled_codecs() {
            let (buf, starts, size) = same_size_batches(10, &compression);
            for max_chunks in [1, 2, 3, 4] {
                let budget = DecodeBudget::with_policy(8, size, max_chunks);
                let cf = read_fetch_with_budget(buf.clone(), &budget);
                let context = format!("{compression:?} max_chunks={max_chunks}");
                assert_eq!(max_chunks, cf.decodes_started, "{context}");
                assert_split(&decoding_groups(&cf), &starts, buf.len(), 0, size, max_chunks, &context);
                assert_eq!(8 - max_chunks, budget.free_slots_for_test(), "{context}");
                drop(cf);
                wait_for_free_slots(&budget, 8);
            }
            // Ten batches with a floor of four: two chunks, the first ending
            // at the mark of four batches, the last taking the rest.
            let budget = DecodeBudget::with_policy(8, 4 * size, 4);
            let cf = read_fetch_with_budget(buf.clone(), &budget);
            assert_eq!(
                vec![starts[0..4].to_vec(), starts[4..10].to_vec()],
                decoding_groups(&cf),
                "{compression:?}"
            );
            drop(cf);
            wait_for_free_slots(&budget, 8);
            // A fetch of exactly the floor: none.
            let budget = DecodeBudget::with_policy(8, buf.len(), 4);
            let mut cf = read_fetch_with_budget(buf.clone(), &budget);
            assert_eq!(0, cf.decodes_started, "{compression:?}");
            assert!(!cf.wants_decode_slot(), "{compression:?}");
            assert_eq!(8, budget.free_slots_for_test(), "{compression:?}");
        }
    }

    /// A fetch offered fewer slots than it has chunks starts the rest as
    /// slots come back, from the marks of its first split, not from a split
    /// of the bytes left: here, the cursor taking each chunk's batches gives
    /// its slot back, and the next chunk starts with the marks at 2.5, 5 and
    /// 7.5 batches.
    #[test]
    fn test_a_fetch_short_of_slots_starts_its_other_chunks_with_the_same_marks() {
        let config = make_fetch_config(IsolationLevel::ReadUncommitted, true);
        for compression in pooled_codecs() {
            let (buf, starts, size) = same_size_batches(10, &compression);
            let budget = DecodeBudget::with_policy(1, size, 4);
            let buffer = FetchBuffer::with_decode_budget_for_test(Arc::clone(&budget));
            buffer.add(new_completed_fetch_reading_inline(
                0,
                buf.clone(),
                Arc::new(BufferSupplier::create()),
            ));
            assert_eq!(1, buffer.wanting_decode_slot_for_test(), "{compression:?}: three chunks left");
            let mut cf = buffer.poll().expect("a fetch");
            assert_eq!(vec![starts[0..3].to_vec()], decoding_groups(&cf), "{compression:?}");
            let mut seen = vec![decoding_groups(&cf)[0].clone()];
            let mut offsets = Vec::new();
            loop {
                settle_decode_ahead(&cf);
                for chunk in decoding_groups(&cf) {
                    if !seen.iter().any(|known| known.contains(&chunk[0])) {
                        seen.push(chunk);
                    }
                }
                let records = cf
                    .fetch_records_now::<usize, usize>(&config, &LenDeserializer, &LenDeserializer, 1)
                    .expect("the records are valid");
                if records.is_empty() {
                    break;
                }
                offsets.extend(records.iter().map(ConsumerRecord::offset));
            }
            assert_eq!((0..30).collect::<Vec<i64>>(), offsets, "{compression:?}");
            assert_eq!(
                vec![
                    starts[0..3].to_vec(),
                    starts[3..5].to_vec(),
                    starts[5..8].to_vec(),
                    starts[8..10].to_vec()
                ],
                seen,
                "{compression:?}: the marks of the first split"
            );
            assert_eq!(4, cf.decodes_started, "{compression:?}");
            drop(cf);
            wait_for_free_slots(&budget, 1);
        }
    }

    /// Parking the fetch gives up its whole window: every slot not held by a
    /// running decoding comes back at once, and that one's when it ends. Read
    /// again, the fetch returns every record once, in order.
    #[test]
    fn test_parking_a_fetch_gives_its_whole_window_back() {
        for compression in pooled_codecs() {
            let (buf, starts) = batches_with_starts(6, 3, &compression);
            let budget = batch_budget(4);
            let mut cf = fetch_with_budget_not_started(buf, &budget);
            let gate = Arc::new(DecodeGate::default());
            start_window_with_front_held(&mut cf, &budget, &gate);
            assert_eq!(starts[..4].to_vec(), decoding_starts(&cf), "{compression:?}");
            for ahead in cf.decode_ahead.iter().skip(1) {
                block_on(ahead.pending.wait());
            }
            cf.park_decode_ahead();
            assert!(cf.decode_ahead.is_empty(), "{compression:?}");
            assert!(!cf.wants_decode_slot(), "{compression:?}: parked");
            assert_eq!(
                3,
                budget.free_slots_for_test(),
                "{compression:?}: the running one keeps its slot"
            );
            gate.release();
            wait_for_free_slots(&budget, 4);
            assert_eq!(
                (0..18).collect::<Vec<i64>>(),
                fetch_all_lengths(&mut cf, 4)
                    .into_iter()
                    .map(|(offset, _)| offset)
                    .collect::<Vec<_>>(),
                "{compression:?}"
            );
            assert_eq!(4, budget.free_slots_for_test(), "{compression:?}");
        }
    }

    /// A batch in the middle that is not decoded ahead (a control batch, an
    /// uncompressed batch) ends the window: the cursor reads it itself, and
    /// once it has installed it the window goes on from the batch after it.
    #[test]
    fn test_a_batch_not_decoded_ahead_ends_the_window() {
        let config = make_fetch_config(IsolationLevel::ReadUncommitted, true);
        for compression in pooled_codecs() {
            // Two batches before the separator and three after it.
            let large: Vec<Vec<u8>> = [0, 3, 7, 10, 13]
                .into_iter()
                .map(|base| new_multi_batch_records(base, 1, 3, compression.clone()))
                .collect();
            let min = large.iter().map(Vec::len).min().expect("batches");
            let mut separators: Vec<(String, Vec<u8>, i64)> = vec![
                ("control".to_string(), marker_batch(6, 1, 42, ControlRecordType::Commit), 0),
                ("uncompressed".to_string(), new_records(6, 1, 6), 1),
            ];
            // A batch of a codec the pool does not decompress ends the window too.
            for cheap in inline_codecs() {
                separators.push((format!("{cheap:?}"), new_multi_batch_records(6, 1, 1, cheap), 1));
            }
            for (name, separator, returned) in separators {
                let mut buf = [&large[0][..], &large[1][..]].concat();
                let separator_start = buf.len();
                buf.extend_from_slice(&separator);
                for batch in &large[2..] {
                    buf.extend_from_slice(batch);
                }
                assert!(separator.len() < min, "{compression:?} {name}");
                let budget = DecodeBudget::with_policy(4, min, 4);
                let mut cf = fetch_with_budget(buf, &budget);
                let first = cf
                    .fetch_records_now::<usize, usize>(&config, &LenDeserializer, &LenDeserializer, 1)
                    .expect("the records are valid");
                assert_eq!(1, first.len(), "{compression:?} {name}");
                assert_eq!(
                    vec![large[0].len()],
                    decoding_starts(&cf),
                    "{compression:?} {name}: the window stops before the separator"
                );
                assert_eq!(Some(separator_start), cf.undecodable_batch, "{compression:?} {name}");
                // The first two batches' remaining records.
                let rest = cf
                    .fetch_records_now::<usize, usize>(&config, &LenDeserializer, &LenDeserializer, 5)
                    .expect("the records are valid");
                assert_eq!(5, rest.len(), "{compression:?} {name}");
                assert!(cf.decode_ahead.is_empty(), "{compression:?} {name}");
                // One chunk of the two batches before the separator: the run's
                // first mark lies past the first batch.
                assert_eq!(1, cf.decodes_started, "{compression:?} {name}: none started past the separator");
                let mut offsets: Vec<i64> = first.iter().chain(&rest).map(ConsumerRecord::offset).collect();
                offsets.extend(fetch_all_lengths(&mut cf, 1).into_iter().map(|(offset, _)| offset));
                let expected: Vec<i64> = (0..6).chain(6..6 + returned).chain(7..16).collect();
                assert_eq!(expected, offsets, "{compression:?} {name}");
                // A new run after the separator, of three batches of at least
                // the floor: a chunk each.
                assert_eq!(4, cf.decodes_started, "{compression:?} {name}: resumed after the separator");
                assert_eq!(5, cf.decoded_ahead_batches, "{compression:?} {name}");
            }
        }
    }

    /// Several fetches decoding ahead at once, read a few records at a time in
    /// turn, each return every one of their records once, in order.
    #[test]
    fn test_interleaved_compressed_fetches_return_every_record_once_in_order() {
        let config = make_fetch_config(IsolationLevel::ReadUncommitted, true);
        for compression in codecs() {
            let mut fetches: Vec<CompletedFetch> = (0..4)
                .map(|n| new_completed_fetch(n * 100, new_multi_batch_records(n * 100, 3, 4, compression.clone())))
                .collect();
            let mut read: Vec<Vec<i64>> = vec![Vec::new(); fetches.len()];
            let mut done = vec![false; fetches.len()];
            while done.iter().any(|done| !done) {
                for (n, cf) in fetches.iter_mut().enumerate() {
                    let records = cf
                        .fetch_records_now::<usize, usize>(&config, &LenDeserializer, &LenDeserializer, 3)
                        .expect("the records are valid");
                    done[n] = records.is_empty();
                    read[n].extend(records.iter().map(ConsumerRecord::offset));
                }
            }
            for (n, (cf, read)) in fetches.iter().zip(&read).enumerate() {
                let base = n as i64 * 100;
                assert_eq!((base..base + 12).collect::<Vec<_>>(), *read, "{compression:?}, fetch {n}");
                let pooled = cpu_pool::decompresses(compression.compression_type());
                assert_eq!(
                    if pooled { 3 } else { 0 },
                    cf.decoded_ahead_batches,
                    "{compression:?}, fetch {n}: each by the pool, or by the cursor"
                );
                assert_eq!(0, cf.decodes_claimed, "{compression:?}, fetch {n}");
            }
        }
    }

    /// A batch bigger than [`DECODE_AHEAD_MAX_BYTES`] is read ahead up to the
    /// cap, on a record boundary, and the rest by the cursor, a record at a
    /// time, in order. A record read ahead keeps the chunk it was read into;
    /// one the cursor read keeps a buffer of its own size: held alone, it
    /// keeps that and no chunk.
    #[test]
    fn test_compressed_batch_is_read_ahead_up_to_the_cap_then_by_the_cursor() {
        const RECORD_COUNT: i32 = 4500;
        const VALUE_SIZE: usize = 1000;
        /// What one held record keeps besides its bytes: the reference count
        /// of its buffer and the records vector, with room to spare.
        const BOOKKEEPING: usize = 8192;
        let batch = batch_of_values(RECORD_COUNT, VALUE_SIZE);
        let records = &batch[RecordBatch::RECORD_BATCH_OVERHEAD..];
        let (size, size_length) = ByteUtils::read_varint(records).expect("a record starts with its size");
        // Every record is this long, give or take a byte of its offset delta.
        let record_size = size_length + size as usize;
        let deserializer = crate::common::serialization::BytesDeserializer::new();
        let config = make_fetch_config(IsolationLevel::ReadUncommitted, true);
        let fetch = |cf: &mut CompletedFetch, max_records: i32| {
            cf.fetch_records_now::<bytes::Bytes, bytes::Bytes>(&config, &deserializer, &deserializer, max_records)
                .expect("the records are valid")
        };
        for compression in pooled_codecs() {
            let mut cf = new_completed_fetch(0, compressed_by_record(&batch, &compression));
            settle_decode_ahead(&cf);
            let mut read = fetch(&mut cf, 1);
            assert_eq!(1, cf.decoded_ahead_batches, "{compression:?}");
            let ahead = installed_stream(&cf).prefetched.len() + 1;
            assert!(
                ahead < RECORD_COUNT as usize,
                "{compression:?}: the read-ahead stopped at the cap, {ahead} records"
            );
            // The records' ranges count against the cap with their bytes.
            let ranges = installed_stream(&cf).prefetched.capacity() * std::mem::size_of::<std::ops::Range<usize>>();
            assert!(
                (ahead + 1) * (record_size + 1) + ranges > DECODE_AHEAD_MAX_BYTES
                    && ahead * record_size + ranges <= DECODE_AHEAD_MAX_BYTES,
                "{compression:?}: {ahead} records of about {record_size} bytes and {ranges} bytes of ranges fill the \
                 read-ahead to its cap"
            );
            read.extend(fetch(&mut cf, ahead as i32 - 1));
            assert!(installed_stream(&cf).prefetched.is_empty(), "{compression:?}");
            // Past the cap: read by the cursor, each into a buffer of its own.
            let (past, kept_by_one) = {
                let _guard = crate::AllocTrackingGuard::new();
                let mut past = fetch(&mut cf, 10);
                past.truncate(1);
                (past, crate::AllocTrackingGuard::net_bytes())
            };
            assert!(
                kept_by_one <= isize::try_from(record_size + BOOKKEEPING).unwrap(),
                "{compression:?}: a record read by the cursor keeps {kept_by_one} bytes, not its own {record_size}"
            );
            read.extend(past);
            loop {
                let more = fetch(&mut cf, 500);
                if more.is_empty() {
                    break;
                }
                read.extend(more);
            }
            assert_eq!(
                RECORD_COUNT as usize - 9,
                read.len(),
                "{compression:?}: nine were dropped above"
            );
            let mut offsets = read.iter().map(ConsumerRecord::offset);
            assert!(
                (0..i64::from(RECORD_COUNT))
                    .filter(|&offset| !(ahead as i64 + 1..ahead as i64 + 10).contains(&offset))
                    .eq(&mut offsets),
                "{compression:?}: every record once, in order"
            );
            for record in &read {
                let value = record.value().expect("a value");
                assert_eq!(text_value(record.offset(), VALUE_SIZE), value[..], "{compression:?}");
            }
        }
    }

    /// A `fetch_records` call dropped while it waits for the decoding of the
    /// next batch loses nothing: the decoding stays with the fetch, and the
    /// next call takes it and returns every record, in order.
    #[test]
    fn test_fetch_records_dropped_while_a_decoding_runs_resumes_on_the_next_call() {
        let config = make_fetch_config(IsolationLevel::ReadUncommitted, true);
        for compression in pooled_codecs() {
            let gate = Arc::new(DecodeGate::default());
            let mut cf = with_decode_hook(gate.hook(), || {
                new_completed_fetch(0, new_multi_batch_records(0, 2, 3, compression.clone()))
            });
            gate.wait_entered();
            {
                let mut out = Vec::new();
                let call = cf.fetch_records(&config, &LenDeserializer, &LenDeserializer, 10, &mut out);
                assert!(
                    futures_util::FutureExt::now_or_never(call).is_none(),
                    "{compression:?}: the call waits for the decoding"
                );
                assert!(out.is_empty(), "{compression:?}");
            }
            assert!(
                !cf.decode_ahead.is_empty(),
                "{compression:?}: the decoding stays with the fetch"
            );
            gate.release();
            assert_eq!(
                (0..6).collect::<Vec<i64>>(),
                fetch_all_lengths(&mut cf, 10)
                    .into_iter()
                    .map(|(offset, _)| offset)
                    .collect::<Vec<_>>(),
                "{compression:?}"
            );
            assert_eq!(2, cf.decoded_ahead_batches, "{compression:?}: the held decoding was taken");
        }
    }

    /// A panic while a batch is decoded ahead resurfaces on the task that
    /// reads the batch, with its payload.
    #[test]
    fn test_panic_in_a_decoding_resurfaces_to_the_caller() {
        let config = make_fetch_config(IsolationLevel::ReadUncommitted, true);
        let compression = codecs().remove(0);
        let mut cf = with_decode_hook(Arc::new(|| panic!("decoding failed on the pool")), || {
            new_completed_fetch(0, new_multi_batch_records(0, 1, 3, compression.clone()))
        });
        // Finished, panicking, before the cursor reaches it, which would
        // otherwise claim it and read the batch itself.
        settle_decode_ahead(&cf);
        let caught = catch_unwind(AssertUnwindSafe(|| {
            cf.fetch_records_now::<usize, usize>(&config, &LenDeserializer, &LenDeserializer, 10)
        }))
        .expect_err("the panic resurfaces");
        assert_eq!(Some(&"decoding failed on the pool"), caught.downcast_ref::<&str>());
    }

    /// [`ChunkDecode::take`] on a chunk no pool thread has started claims the
    /// batch for the cursor, which reads it itself; the job then finds
    /// nothing to do.
    #[test]
    fn test_chunk_decode_take_before_the_pool_starts_claims_the_batch() {
        let compression = codecs().remove(0);
        let pool = Arc::new(BufferSupplier::create());
        let buf = new_multi_batch_records(0, 1, 3, compression);
        let (hook, ran) = counting_hook();
        let pending = with_decode_hook(hook, || ChunkDecode::for_test(decode_input(&buf), &pool));
        assert!(!pending.is_done());
        assert!(matches!(pending.take(0), Taken::Claimed), "the cursor reads the batch itself");
        assert!(pending.is_done(), "nothing is left for the job");
        pending.run();
        assert_eq!(0, ran.load(std::sync::atomic::Ordering::SeqCst), "the pool thread did nothing");
        assert!(matches!(pending.lock().phase, ChunkPhase::GivenUp));
        assert!(matches!(pending.take(0), Taken::Claimed), "still the cursor's");
    }

    /// A queued chunk of three batches, decoding in a slot of a budget of its
    /// own, with `hook` as its test hook.
    fn three_batch_chunk(compression: &Compression, hook: Arc<dyn Fn() + Send + Sync>) -> Arc<ChunkDecode> {
        let (buf, mut starts) = batches_with_starts(3, 3, compression);
        starts.push(buf.len());
        let inputs = starts.windows(2).map(|at| decode_input(&buf[at[0]..at[1]])).collect();
        let slot = DecodeBudget::with_slots(1).try_acquire().expect("a free slot");
        let pool = Arc::new(BufferSupplier::create());
        Arc::new(with_decode_hook(hook, || ChunkDecode::new(inputs, pool, Some(slot))))
    }

    /// `take(index)` run on another thread, so a take that blocked fails the
    /// test instead of hanging it: whether it returned what the job read
    /// (`Some(true)`), the batch for the cursor to read (`Some(false)`), or
    /// nothing within ten seconds (`None`).
    fn take_without_blocking(pending: &Arc<ChunkDecode>, index: usize) -> Option<bool> {
        let (tx, rx) = std::sync::mpsc::channel();
        let taking = Arc::clone(pending);
        std::thread::spawn(move || {
            let decoded = match taking.take(index) {
                Taken::Decoded(BatchDecoded { read: BatchRead::Records(..), .. }) => true,
                Taken::Decoded(..) => panic!("batch {index} was not read whole"),
                Taken::Claimed | Taken::LeftToCursor => false,
            };
            let _ = tx.send(decoded);
        });
        rx.recv_timeout(std::time::Duration::from_secs(10)).ok()
    }

    /// A batch the cursor claimed in a chunk of several batches stays the
    /// cursor's when a pool thread starts the job afterwards: the job begins
    /// after it, the cursor neither waits for the job
    /// ([`ChunkDecode::claim_unless_running`]) nor blocks on it
    /// ([`ChunkDecode::take`]), and the batches after it are the job's.
    #[test]
    fn test_chunk_decode_claimed_batch_of_a_chunk_started_later_is_the_cursors() {
        for compression in pooled_codecs() {
            let gate = Arc::new(DecodeGate::default());
            let pending = three_batch_chunk(&compression, gate.hook());
            assert!(!pending.claim_unless_running(0), "{compression:?}: queued, so claimed");
            let job = {
                let pending = Arc::clone(&pending);
                std::thread::spawn(move || pending.run())
            };
            gate.wait_entered();
            assert!(matches!(pending.lock().phase, ChunkPhase::Running), "{compression:?}");
            assert!(
                !pending.claim_unless_running(0),
                "{compression:?}: the claimed batch is not awaited"
            );
            let taken = take_without_blocking(&pending, 0);
            assert!(
                pending.claim_unless_running(1),
                "{compression:?}: the next batch is the running job's"
            );
            gate.release();
            job.join().unwrap();
            assert_eq!(
                Some(false),
                taken,
                "{compression:?}: the claimed batch, at once, for the cursor"
            );
            assert_eq!(Some(true), take_without_blocking(&pending, 1), "{compression:?}");
            assert_eq!(Some(true), take_without_blocking(&pending, 2), "{compression:?}");
        }
    }

    /// The claim, in every order against the job: claimed and then run to the
    /// end, the job reads only the batches after the claim; run first, the
    /// batch is the running job's, which the cursor awaits and then takes; run
    /// to the end first, the batch is taken, never claimed.
    #[test]
    fn test_chunk_decode_claim_in_every_order_against_the_job() {
        for compression in pooled_codecs() {
            // Claimed, then run to the end.
            let pending = three_batch_chunk(&compression, Arc::new(|| {}));
            assert!(!pending.claim_unless_running(0));
            pending.run();
            assert!(!pending.claim_unless_running(0), "{compression:?}: done");
            assert_eq!(Some(false), take_without_blocking(&pending, 0), "{compression:?}");
            assert_eq!(Some(true), take_without_blocking(&pending, 1), "{compression:?}");
            assert_eq!(Some(true), take_without_blocking(&pending, 2), "{compression:?}");

            // Run first, then claimed while running.
            let gate = Arc::new(DecodeGate::default());
            let pending = three_batch_chunk(&compression, gate.hook());
            let job = {
                let pending = Arc::clone(&pending);
                std::thread::spawn(move || pending.run())
            };
            gate.wait_entered();
            assert!(
                pending.claim_unless_running(0),
                "{compression:?}: the running job reads batch 0, so the cursor waits for it"
            );
            gate.release();
            block_on(pending.wait());
            job.join().unwrap();
            assert_eq!(Some(true), take_without_blocking(&pending, 0), "{compression:?}");

            // Done, then claimed.
            let pending = three_batch_chunk(&compression, Arc::new(|| {}));
            pending.run();
            assert!(!pending.claim_unless_running(0), "{compression:?}: done");
            assert_eq!(Some(true), take_without_blocking(&pending, 0), "{compression:?}");
        }
    }

    /// [`ChunkDecode::wait`] returns once a running job finishes, and
    /// [`ChunkDecode::take`] then returns what it read: every record of a
    /// small batch, read whole into the chunk's output, with its checksum.
    #[test]
    fn test_chunk_decode_wait_returns_once_the_job_finishes() {
        let compression = codecs().remove(0);
        let pool = Arc::new(BufferSupplier::create());
        let buf = new_multi_batch_records(0, 1, 3, compression);
        let gate = Arc::new(DecodeGate::default());
        let pending = with_decode_hook(gate.hook(), || ChunkDecode::start_for_test(decode_input(&buf), &pool));
        gate.wait_entered();
        assert!(!pending.is_done(), "running");
        let releaser = {
            let gate = Arc::clone(&gate);
            std::thread::spawn(move || gate.release())
        };
        block_on(pending.wait());
        releaser.join().unwrap();
        assert!(pending.is_done());
        let Taken::Decoded(BatchDecoded { checksum, read: BatchRead::Records(records) }) = pending.take(0) else {
            panic!("the batch was read whole");
        };
        assert!(matches!(checksum, Some(Ok(()))), "the checksum holds");
        let mut count = 0;
        let mut at = 0;
        while at < records.len() {
            let (size, size_length) = ByteUtils::read_varint(&records[at..]).expect("a record size");
            at += size_length + size as usize;
            count += 1;
        }
        assert_eq!((3, records.len()), (count, at), "every record, whole, and nothing else");
    }

    /// Letting go of every batch of a running chunk gives it up: the job
    /// finishes for nobody, drops what it read, giving its read buffer back
    /// to the pool, and only then gives the slot back.
    #[test]
    fn test_chunk_decode_let_go_gives_a_running_job_up() {
        let compression = codecs().remove(0);
        let size = compression.decompression_output_size().expect("a codec has a buffer size");
        let pool = Arc::new(BufferSupplier::create());
        let buf = new_multi_batch_records(0, 1, 3, compression);
        let gate = Arc::new(DecodeGate::default());
        let budget = DecodeBudget::with_slots(1);
        let slot = budget.try_acquire().expect("a free slot");
        let pending = with_decode_hook(gate.hook(), || {
            Arc::new(ChunkDecode::new(vec![decode_input(&buf)], Arc::clone(&pool), Some(slot)))
        });
        pending.start();
        gate.wait_entered();
        pending.let_go(0);
        assert!(!pending.is_done(), "still running");
        assert_eq!(0, budget.free_slots_for_test(), "the slot is held while the job runs");
        gate.release();
        wait_for_free_slots(&budget, 1);
        assert!(matches!(pending.lock().phase, ChunkPhase::GivenUp));
        assert_eq!(1, pooled_buffers(&pool, size), "the dropped stream gave its buffer back");
        assert!(matches!(pending.take(0), Taken::LeftToCursor), "nothing to take");
    }

    /// Declares a batch's first record 63 bytes long where 13 remain, by
    /// rewriting its one-byte size varint (zigzag 26 → 126), and re-signs the
    /// batch so the fault is the record, not the checksum. The batch must hold
    /// one record whose value is 7 bytes and whose key is null, as `batch_full`
    /// and `control_batch` build it.
    fn overstate_first_record_size(batch: &mut [u8]) {
        assert_eq!(26, batch[RecordBatch::RECORD_BATCH_OVERHEAD], "a 13-byte record body");
        batch[RecordBatch::RECORD_BATCH_OVERHEAD] = 126;
        recompute_crc(batch);
    }

    /// Java's text for the overstated record (`DefaultRecord#readFrom(ByteBuffer,int,long,long,int,Long)`).
    const OVERSTATED_RECORD_CAUSE: &str =
        "Invalid record size: expected 63 bytes in record payload, but instead the buffer has only 13 remaining bytes.";

    /// A malformed record is reported with the cause's message after `cause: `,
    /// as Java's `getMessage()` gives it, not with its `Display`, which prefixes
    /// the class name (`InvalidRecordError: `).
    #[test]
    fn test_malformed_record_is_reported_by_the_cause_message() {
        let mut buf = batch_full(0, 1, RecordBatch::NO_PRODUCER_ID, false, false);
        overstate_first_record_size(&mut buf);
        let mut cf = new_completed_fetch(0, buf);
        let config = make_fetch_config(IsolationLevel::ReadUncommitted, true);
        let err = cf
            .fetch_records_now::<String, String>(&config, &StringDeserializer, &StringDeserializer, 10)
            .expect_err("the record declares more bytes than its batch holds");
        assert_eq!(SEEK_PAST_MESSAGE, err.message());
        let cause = cause(&err);
        assert!(matches!(cause, Error::InvalidRecord(_)), "{cause:?}");
        assert_eq!(
            format!("Record batch for partition test-0 at offset 0 is invalid, cause: {OVERSTATED_RECORD_CAUSE}"),
            cause.message()
        );
    }

    /// The same for a control batch's first record, read under READ_COMMITTED by
    /// `contains_abort_marker` (Java's `batchIterator.next()` in
    /// `CompletedFetch#containsAbortMarker`).
    #[test]
    fn test_malformed_control_record_is_reported_by_the_cause_message() {
        let mut buf = control_batch(2, 1, 1000);
        overstate_first_record_size(&mut buf);
        let mut cf = new_completed_fetch(2, buf);
        let config = make_fetch_config(IsolationLevel::ReadCommitted, true);
        let err = cf
            .fetch_records_now::<String, String>(&config, &StringDeserializer, &StringDeserializer, 10)
            .expect_err("the control record declares more bytes than its batch holds");
        assert_eq!(SEEK_PAST_MESSAGE, err.message());
        let cause = cause(&err);
        assert!(matches!(cause, Error::InvalidRecord(_)), "{cause:?}");
        assert_eq!(
            format!("Control batch for partition test-0 at offset 2 is invalid, cause: {OVERSTATED_RECORD_CAUSE}"),
            cause.message()
        );
    }

    /// A header declaring more bytes than remain is no batch — Java's
    /// `remaining < batchSize` (`ByteBufferLogInputStream#nextBatch`) — so
    /// iteration ends without an error, at the end of the last complete batch.
    #[test]
    fn test_batch_declaring_more_bytes_than_remain_ends_iteration() {
        let (mut buf, second) = two_batches();
        let declared = (buf.len() - second - AbstractRecords::LOG_OVERHEAD) as i32 + 100;
        put_i32(&mut buf, second + RecordBatch::LENGTH_OFFSET, declared);
        let mut cf = new_completed_fetch(0, buf);
        let config = make_fetch_config(IsolationLevel::ReadUncommitted, true);
        let first = cf
            .fetch_records_now::<String, String>(&config, &StringDeserializer, &StringDeserializer, 10)
            .expect("a truncated batch is no batch, not an error");
        assert_eq!(vec![0, 1], first.iter().map(ConsumerRecord::offset).collect::<Vec<_>>());
        // Exhausted, not drained: `FetchCollector` drains after the position
        // update (KAFKA-15529).
        assert!(cf.is_exhausted());
        assert!(!cf.is_consumed());
        assert_eq!(2, cf.next_fetch_offset(), "the next fetch starts at the truncated batch");
        let rest = cf
            .fetch_records_now::<String, String>(&config, &StringDeserializer, &StringDeserializer, 10)
            .unwrap();
        assert!(rest.is_empty());
    }

    /// A trailing fragment of every size from `LOG_OVERHEAD` to one byte short of
    /// a v2 header, whose length field declares exactly the fragment, fails with
    /// the stream's or the D2 error — never a panic — under `check.crcs=false`,
    /// the setting that used to let the header reads run off the end.
    #[test]
    fn test_trailing_fragment_below_the_header_size_errors_without_panicking() {
        for fragment_len in AbstractRecords::LOG_OVERHEAD..RecordBatch::RECORD_BATCH_OVERHEAD {
            let (buf, second) = two_batches();
            let mut buf = buf[..second].to_vec();
            let mut fragment = vec![0u8; fragment_len];
            fragment[..8].copy_from_slice(&2_i64.to_be_bytes());
            let length = (fragment_len - AbstractRecords::LOG_OVERHEAD) as i32;
            put_i32(&mut fragment, RecordBatch::LENGTH_OFFSET, length);
            if fragment_len > RecordBatch::MAGIC_OFFSET {
                fragment[RecordBatch::MAGIC_OFFSET] = RecordBatch::MAGIC_VALUE_V2 as u8;
            }
            buf.extend_from_slice(&fragment);

            let err = fault_after_first_batch(buf, false);
            let expected = if length < 14 {
                format!("Record size {length} is less than the minimum record overhead (14)")
            } else {
                format!(
                    "Record batch for partition test-0 at offset 2 is invalid, cause: Record batch is corrupt \
                     (the size {fragment_len} is smaller than the minimum allowed overhead 61)"
                )
            };
            assert_eq!(expected, cause(&err).message(), "fragment of {fragment_len} bytes");
        }
    }

    /// The batches of each group `cf` decodes ahead, by where they start, in
    /// batch order.
    fn decoding_groups(cf: &CompletedFetch) -> Vec<Vec<usize>> {
        let mut groups = vec![Vec::new()];
        for ahead in &cf.decode_ahead {
            groups.last_mut().expect("a group").push(ahead.batch_start);
            if ahead.last_of_chunk {
                groups.push(Vec::new());
            }
        }
        groups.retain(|group| !group.is_empty());
        groups
    }

    /// A batch of three 100-byte records from `base_offset`, compressed with
    /// `compression`, or uncompressed: every such batch has the same size.
    fn fixed_batch(base_offset: i64, compression: Option<&Compression>) -> Vec<u8> {
        let mut builder = MemoryRecords::builder_with_initial_capacity_magic(
            1024,
            RecordBatch::MAGIC_VALUE_V2,
            Compression::none().build(),
            TimestampType::CreateTime,
            base_offset,
        );
        for offset in base_offset..base_offset + 3 {
            builder.append_with_offset_bytes(offset, 0, None, Some(&[b'x'; 100]));
        }
        let batch = builder.build().buffer().to_vec();
        match compression {
            Some(compression) => compressed_by_record(&batch, compression),
            None => batch,
        }
    }

    /// `count` compressed [`fixed_batch`]es from offset 0, where each starts,
    /// and their size, the same for all.
    fn same_size_batches(count: i32, compression: &Compression) -> (Vec<u8>, Vec<usize>, usize) {
        let mut buf = Vec::new();
        let mut starts = Vec::new();
        for n in 0..count {
            starts.push(buf.len());
            buf.extend_from_slice(&fixed_batch(i64::from(n * 3), Some(compression)));
        }
        let size = buf.len() / starts.len();
        for (n, start) in starts.iter().enumerate() {
            assert_eq!(n * size, *start, "{compression:?}: batches of one size");
        }
        (buf, starts, size)
    }

    /// `records` in a fetch the application reads, given `budget`, its
    /// window started.
    fn read_fetch_with_budget(records: Vec<u8>, budget: &Arc<DecodeBudget>) -> CompletedFetch {
        let mut cf = fetch_with_budget_not_started(records, budget);
        cf.maybe_start_decode_ahead();
        cf
    }

    /// Small batches are decoded ahead in groups, one job and one slot per
    /// group: a group ends once it reaches the minimum on the wire, unless
    /// less than the minimum is left after it, which then joins it. Every
    /// batch is read from its group's job, and the records are those read
    /// with nothing decoded ahead.
    #[test]
    fn test_small_batches_are_decoded_ahead_in_groups_of_the_minimum() {
        for compression in pooled_codecs() {
            let (buf, starts, size) = same_size_batches(10, &compression);
            let mut inline = new_completed_fetch_reading_inline(0, buf.clone(), Arc::new(BufferSupplier::create()));
            let expected = fetch_all_lengths(&mut inline, 2);
            assert_eq!(30, expected.len(), "{compression:?}");

            let budget = DecodeBudget::with_policy(4, 3 * size, 4);
            let mut cf = read_fetch_with_budget(buf.clone(), &budget);
            assert_eq!(
                vec![starts[0..3].to_vec(), starts[3..6].to_vec(), starts[6..10].to_vec()],
                decoding_groups(&cf),
                "{compression:?}: the last batch, too small for a group, joins the last one"
            );
            assert_eq!(
                (3, 3),
                (cf.decodes_started, decoding_groups(&cf).len()),
                "{compression:?}: one job per chunk"
            );
            assert_eq!(1, budget.free_slots_for_test(), "{compression:?}: one slot per group");
            assert_eq!(expected, fetch_all_lengths(&mut cf, 2), "{compression:?}");
            assert_eq!(
                (3, 10, 0, 0),
                (
                    cf.decodes_started,
                    cf.decoded_ahead_batches,
                    cf.decodes_claimed,
                    cf.decodes_left_to_cursor
                ),
                "{compression:?}: every batch from its group's job"
            );
            wait_for_free_slots(&budget, 4);

            // Two slots: two groups, and the third once the first is read.
            let budget = DecodeBudget::with_policy(2, 3 * size, 4);
            let mut cf = read_fetch_with_budget(buf, &budget);
            assert_eq!(
                vec![starts[0..3].to_vec(), starts[3..6].to_vec()],
                decoding_groups(&cf),
                "{compression:?}"
            );
            assert_eq!(0, budget.free_slots_for_test(), "{compression:?}");
            assert_eq!(expected, fetch_all_lengths(&mut cf, 2), "{compression:?}");
            assert_eq!((3, 10), (cf.decodes_started, cf.decoded_ahead_batches), "{compression:?}");
            wait_for_free_slots(&budget, 2);
        }
    }

    /// A fetch holding less than the minimum from its next batch to its end
    /// starts no job and takes no slot: the cursor reads it, the same
    /// records. One holding exactly the minimum is one group.
    #[test]
    fn test_a_fetch_below_the_minimum_starts_no_job() {
        for compression in pooled_codecs() {
            let (buf, starts, _) = same_size_batches(4, &compression);
            let mut inline = new_completed_fetch_reading_inline(0, buf.clone(), Arc::new(BufferSupplier::create()));
            let expected = fetch_all_lengths(&mut inline, 2);

            let below = DecodeBudget::with_policy(4, buf.len(), 4);
            let mut cf = read_fetch_with_budget(buf.clone(), &below);
            assert_eq!(0, cf.decodes_started, "{compression:?}: no job");
            assert_eq!(4, below.free_slots_for_test(), "{compression:?}: no slot");
            assert!(!cf.wants_decode_slot(), "{compression:?}");
            assert_eq!(expected, fetch_all_lengths(&mut cf, 2), "{compression:?}");
            assert_eq!(
                (0, 0, 0, 0),
                (
                    cf.decodes_started,
                    cf.decoded_ahead_batches,
                    cf.decodes_claimed,
                    cf.decodes_left_to_cursor
                ),
                "{compression:?}: every batch by the cursor"
            );

            let at = DecodeBudget::with_policy(4, buf.len() - 1, 4);
            let mut cf = read_fetch_with_budget(buf, &at);
            assert_eq!(vec![starts], decoding_groups(&cf), "{compression:?}");
            assert_eq!(1, cf.decodes_started, "{compression:?}");
            assert_eq!(expected, fetch_all_lengths(&mut cf, 2), "{compression:?}");
            assert_eq!(4, cf.decoded_ahead_batches, "{compression:?}");
            wait_for_free_slots(&at, 4);
        }
    }

    /// A batch of at least the minimum is a group of its own, with a slot of
    /// its own, as before groups; the small batch after the last one joins it.
    #[test]
    fn test_a_large_batch_is_a_group_of_its_own() {
        for compression in pooled_codecs() {
            let large = new_multi_batch_records(0, 1, 40, compression.clone());
            let mut buf = large.clone();
            buf.extend_from_slice(&new_multi_batch_records(40, 1, 40, compression.clone()));
            let small_start = buf.len();
            buf.extend_from_slice(&new_multi_batch_records(80, 1, 1, compression.clone()));
            assert!(buf.len() - small_start < large.len(), "{compression:?}");
            let mut inline = new_completed_fetch_reading_inline(0, buf.clone(), Arc::new(BufferSupplier::create()));
            let expected = fetch_all_lengths(&mut inline, 7);

            let budget = DecodeBudget::with_policy(4, large.len(), 4);
            let mut cf = read_fetch_with_budget(buf, &budget);
            assert_eq!(
                vec![vec![0], vec![large.len(), small_start]],
                decoding_groups(&cf),
                "{compression:?}"
            );
            assert_eq!((2, 2), (cf.decodes_started, budget.free_slots_for_test()), "{compression:?}");
            assert_eq!(expected, fetch_all_lengths(&mut cf, 7), "{compression:?}");
            assert_eq!(3, cf.decoded_ahead_batches, "{compression:?}");
            wait_for_free_slots(&budget, 4);
        }
    }

    /// A batch that is not decoded ahead, uncompressed or a control batch,
    /// ends the group before it and the window; a group it cuts short below
    /// the minimum starts no job, its batches read by the cursor, and the
    /// batches after it, too small for a group, are read by the cursor too:
    /// the records are those read with nothing decoded ahead.
    #[test]
    fn test_a_batch_not_decoded_ahead_ends_its_group() {
        for compression in codecs() {
            for control in [false, true] {
                let mut buf = Vec::new();
                for n in 0..6 {
                    let base = n * 3;
                    buf.extend_from_slice(&match n {
                        2 if control => control_batch(base, 3, 7),
                        2 => fixed_batch(base, None),
                        _ => fixed_batch(base, Some(&compression)),
                    });
                }
                let mut inline = new_completed_fetch_reading_inline(0, buf.clone(), Arc::new(BufferSupplier::create()));
                let expected = fetch_all_lengths(&mut inline, 2);

                let budget = DecodeBudget::with_policy(4, buf.len() - 1, 4);
                let mut cf = read_fetch_with_budget(buf, &budget);
                assert!(decoding_groups(&cf).is_empty(), "{compression:?} control={control}");
                assert!(!cf.wants_decode_slot(), "{compression:?} control={control}");
                assert_eq!(expected, fetch_all_lengths(&mut cf, 2), "{compression:?} control={control}");
                assert_eq!(
                    (0, 0, 0, 0),
                    (
                        cf.decodes_started,
                        cf.decoded_ahead_batches,
                        cf.decodes_claimed,
                        cf.decodes_left_to_cursor
                    ),
                    "{compression:?} control={control}: every batch by the cursor"
                );
                assert_eq!(4, budget.free_slots_for_test(), "{compression:?} control={control}");
            }
        }
    }

    /// Reads `cf` to its end under `isolation_level`: the offset and value
    /// length of every record, in order.
    fn fetch_all_lengths_with(cf: &mut CompletedFetch, isolation_level: IsolationLevel) -> Vec<(i64, usize)> {
        let config = make_fetch_config(isolation_level, true);
        let mut out = Vec::new();
        loop {
            let records = cf
                .fetch_records_now::<usize, usize>(&config, &LenDeserializer, &LenDeserializer, 2)
                .expect("the records are valid");
            if records.is_empty() {
                return out;
            }
            out.extend(records.iter().map(|r| (r.offset(), *r.value().expect("a value"))));
        }
    }

    /// A transactional partition of small transactions, its small compressed
    /// data batches each followed by a commit marker, starts no job however
    /// much it holds: each marker cuts its batch's group short below the
    /// minimum, so the cursor reads every batch, the records those an inline
    /// read gives, under either isolation level.
    #[test]
    fn test_small_transactions_between_commit_markers_start_no_job() {
        const PRODUCER_ID: i64 = 42;
        for compression in codecs() {
            let data_size = compressed_by_record(&batch_full(0, 3, PRODUCER_ID, true, false), &compression).len();
            let mut buf = Vec::new();
            for n in 0..40 {
                let base = 4 * n;
                buf.extend_from_slice(&compressed_by_record(
                    &batch_full(base, 3, PRODUCER_ID, true, false),
                    &compression,
                ));
                buf.extend_from_slice(&marker_batch(base + 3, 1, PRODUCER_ID, ControlRecordType::Commit));
            }
            let min = 4 * data_size;
            assert!(buf.len() > 10 * min, "{compression:?}: far above the minimum");
            for isolation_level in [IsolationLevel::ReadUncommitted, IsolationLevel::ReadCommitted] {
                let mut inline = new_completed_fetch_reading_inline(0, buf.clone(), Arc::new(BufferSupplier::create()));
                let expected = fetch_all_lengths_with(&mut inline, isolation_level);
                assert_eq!(
                    (0..40).flat_map(|n| 4 * n..4 * n + 3).collect::<Vec<i64>>(),
                    expected.iter().map(|&(offset, _)| offset).collect::<Vec<_>>(),
                    "{compression:?} {isolation_level:?}"
                );

                let budget = DecodeBudget::with_policy(4, min, 4);
                let mut cf = read_fetch_with_budget(buf.clone(), &budget);
                assert!(!cf.wants_decode_slot(), "{compression:?} {isolation_level:?}");
                assert_eq!(
                    expected,
                    fetch_all_lengths_with(&mut cf, isolation_level),
                    "{compression:?} {isolation_level:?}"
                );
                assert_eq!(
                    (0, 0, 0, 0),
                    (
                        cf.decodes_started,
                        cf.decoded_ahead_batches,
                        cf.decodes_claimed,
                        cf.decodes_left_to_cursor
                    ),
                    "{compression:?} {isolation_level:?}: every batch by the cursor"
                );
                assert_eq!(4, budget.free_slots_for_test(), "{compression:?} {isolation_level:?}");
            }
        }
    }

    /// Small batches below the minimum before a commit marker start no job;
    /// once the cursor has passed the marker, the batches after it, enough
    /// for a group, are decoded ahead as one.
    #[test]
    fn test_a_group_starts_past_a_marker_that_cut_the_one_before_it_short() {
        for compression in pooled_codecs() {
            let size = fixed_batch(0, Some(&compression)).len();
            let mut buf = Vec::new();
            for base in [0, 3] {
                buf.extend_from_slice(&fixed_batch(base, Some(&compression)));
            }
            buf.extend_from_slice(&marker_batch(6, 1, 7, ControlRecordType::Commit));
            let after = buf.len();
            for base in [7, 10, 13, 16] {
                buf.extend_from_slice(&fixed_batch(base, Some(&compression)));
            }
            let mut inline = new_completed_fetch_reading_inline(0, buf.clone(), Arc::new(BufferSupplier::create()));
            let expected = fetch_all_lengths(&mut inline, 2);

            let budget = DecodeBudget::with_policy(4, 3 * size, 4);
            let mut cf = read_fetch_with_budget(buf, &budget);
            assert_eq!(0, cf.decodes_started, "{compression:?}: no job before the marker");
            let first = fetch_all_lengths_with_max(&mut cf, 6);
            assert_eq!(
                vec![0, 1, 2, 3, 4, 5],
                first.iter().map(|&(offset, _)| offset).collect::<Vec<_>>(),
                "{compression:?}"
            );
            assert_eq!(
                (0, 0),
                (cf.decodes_started, cf.decoded_ahead_batches),
                "{compression:?}: read by the cursor"
            );
            let rest = fetch_all_lengths(&mut cf, 2);
            assert_eq!(expected, [first, rest].concat(), "{compression:?}");
            assert_eq!(
                (1, 4, 0),
                (cf.decodes_started, cf.decoded_ahead_batches, cf.decodes_claimed),
                "{compression:?}: one group past the marker, from {after}"
            );
            wait_for_free_slots(&budget, 4);
        }
    }

    /// One `fetch_records` call returning up to `max_records` records: their
    /// offsets and value lengths.
    fn fetch_all_lengths_with_max(cf: &mut CompletedFetch, max_records: i32) -> Vec<(i64, usize)> {
        let config = make_fetch_config(IsolationLevel::ReadUncommitted, true);
        cf.fetch_records_now::<usize, usize>(&config, &LenDeserializer, &LenDeserializer, max_records)
            .expect("the records are valid")
            .iter()
            .map(|r| (r.offset(), *r.value().expect("a value")))
            .collect()
    }

    /// A group cut short by a batch that is not decoded ahead still gets its
    /// job when it reaches the minimum.
    #[test]
    fn test_a_group_cut_short_at_the_minimum_gets_its_job() {
        for compression in pooled_codecs() {
            let (mut buf, starts, size) = same_size_batches(4, &compression);
            let marker = marker_batch(12, 1, 7, ControlRecordType::Commit);
            assert!(marker.len() < 4 * size, "{compression:?}: the marker is too small for a group");
            buf.extend_from_slice(&marker);
            let mut inline = new_completed_fetch_reading_inline(0, buf.clone(), Arc::new(BufferSupplier::create()));
            let expected = fetch_all_lengths(&mut inline, 2);

            let budget = DecodeBudget::with_policy(4, 4 * size - 1, 4);
            let mut cf = read_fetch_with_budget(buf, &budget);
            assert_eq!(vec![starts], decoding_groups(&cf), "{compression:?}: cut short by the marker");
            assert_eq!(1, cf.decodes_started, "{compression:?}");
            assert_eq!(expected, fetch_all_lengths(&mut cf, 2), "{compression:?}");
            assert_eq!(4, cf.decoded_ahead_batches, "{compression:?}: by the pool");
            wait_for_free_slots(&budget, 4);
        }
    }

    /// Many small batches in groups give the records an inline read gives,
    /// in order, whether the cursor claims the batches no pool thread has
    /// started or waits for them; every batch is read through its group.
    #[test]
    fn test_many_small_batches_in_groups_read_as_inline() {
        for compression in pooled_codecs() {
            let (buf, _, size) = same_size_batches(20, &compression);
            let mut inline = new_completed_fetch_reading_inline(0, buf.clone(), Arc::new(BufferSupplier::create()));
            let expected = fetch_all_lengths(&mut inline, 2);
            assert_eq!(60, expected.len(), "{compression:?}");
            for claims in [false, true] {
                let budget = DecodeBudget::with_policy(4, 3 * size, 4);
                let mut cf = fetch_with_budget_not_started(buf.clone(), &budget);
                cf.claims_unstarted_decodes = claims;
                cf.maybe_start_decode_ahead();
                assert_eq!(expected, fetch_all_lengths(&mut cf, 2), "{compression:?} claims={claims}");
                // Four chunks of five batches: 20 batches split by
                // max(20 * size / 4, 3 * size) = 5 * size.
                assert_eq!(4, cf.decodes_started, "{compression:?} claims={claims}");
                assert_eq!(
                    20,
                    cf.decoded_ahead_batches + cf.decodes_claimed + cf.decodes_left_to_cursor,
                    "{compression:?} claims={claims}: every batch through its group"
                );
                if !claims {
                    assert_eq!(
                        (20, 0),
                        (cf.decoded_ahead_batches, cf.decodes_claimed),
                        "{compression:?}: every batch by the pool"
                    );
                }
                drop(cf);
                wait_for_free_slots(&budget, 4);
            }
        }
    }

    /// A batch in the middle of a group that fails its checksum, or its
    /// decoding, fails at the same record as when the fetch decodes nothing
    /// ahead, nothing after it is returned, and the group's slot comes back.
    #[cfg(feature = "gzip")]
    #[test]
    fn test_a_corrupt_batch_in_a_group_fails_where_it_fails_without_one() {
        for compression in pooled_codecs() {
            for resign in [false, true] {
                let (mut buf, starts, _) = same_size_batches(6, &compression);
                buf[starts[2] + RecordBatch::ATTRIBUTES_OFFSET + 1] &= !0x07;
                garble_as_compressed(&mut buf[starts[2]..starts[3]]);
                if resign {
                    recompute_crc(&mut buf[starts[2]..starts[3]]);
                }
                let mut inline = new_completed_fetch_reading_inline(0, buf.clone(), Arc::new(BufferSupplier::create()));
                let expected = read_to_end_or_fault(&mut inline);
                assert_eq!((0..6).collect::<Vec<i64>>(), expected.0, "{compression:?} resign={resign}");
                assert!(expected.1.is_some(), "{compression:?} resign={resign}");

                let budget = DecodeBudget::with_policy(2, buf.len() - 1, 4);
                let mut cf = read_fetch_with_budget(buf, &budget);
                assert_eq!(vec![starts], decoding_groups(&cf), "{compression:?} resign={resign}");
                assert_eq!(expected, read_to_end_or_fault(&mut cf), "{compression:?} resign={resign}");
                assert_eq!(
                    (Vec::new(), expected.1.clone()),
                    read_to_end_or_fault(&mut cf),
                    "{compression:?} resign={resign}: nothing after it"
                );
                // Refused on its checksum before its decoding is taken, or
                // installed from its decoding and failing in it.
                assert_eq!(
                    (1, 2 + usize::from(resign)),
                    (cf.decodes_started, cf.decoded_ahead_batches),
                    "{compression:?} resign={resign}"
                );
                assert!(cf.decode_ahead.is_empty(), "{compression:?} resign={resign}");
                wait_for_free_slots(&budget, 2);
                assert!(!cf.wants_decode_slot(), "{compression:?} resign={resign}");
            }
        }
    }

    /// An aborted batch inside a group is skipped under READ_COMMITTED, its
    /// decoding, failed, dropped unseen, and the batches after it are read
    /// from the group's job: a batch whose read fails holds no codec, so the
    /// job goes on past it.
    #[cfg(feature = "gzip")]
    #[test]
    fn test_an_aborted_batch_in_a_group_is_skipped() {
        const PRODUCER_ID: i64 = 42;
        for compression in pooled_codecs() {
            let mut buf = new_multi_batch_records(0, 2, 3, compression.clone());
            let aborted_start = buf.len();
            buf.extend_from_slice(&batch_full(6, 2, PRODUCER_ID, true, false));
            garble_as_compressed(&mut buf[aborted_start..]);
            recompute_crc(&mut buf[aborted_start..]);
            buf.extend_from_slice(&new_multi_batch_records(8, 2, 3, compression.clone()));
            let budget = DecodeBudget::with_policy(2, buf.len() - 1, 4);
            let mut cf = CompletedFetch::with_full(
                make_subscriptions(),
                Arc::new(BufferSupplier::create()),
                tp("test", 0),
                partition_data_with_aborted_txn(buf, PRODUCER_ID, 6),
                test_aggregator(),
                0,
            );
            cf.set_decode_budget(Arc::clone(&budget));
            cf.maybe_start_decode_ahead();
            assert_eq!(1, decoding_groups(&cf).len(), "{compression:?}");
            assert_eq!(5, cf.decode_ahead.len(), "{compression:?}: the aborted batch in it");
            let config = make_fetch_config(IsolationLevel::ReadCommitted, true);
            let mut offsets = Vec::new();
            loop {
                let records = cf
                    .fetch_records_now::<usize, usize>(&config, &LenDeserializer, &LenDeserializer, 2)
                    .expect("the aborted batch is skipped");
                if records.is_empty() {
                    break;
                }
                offsets.extend(records.iter().map(ConsumerRecord::offset));
            }
            assert_eq!(vec![0, 1, 2, 3, 4, 5, 8, 9, 10, 11, 12, 13], offsets, "{compression:?}");
            assert_eq!(
                (1, 4, 0),
                (cf.decodes_started, cf.decoded_ahead_batches, cf.decodes_left_to_cursor),
                "{compression:?}: the batches after the aborted one by the pool"
            );
            wait_for_free_slots(&budget, 2);
        }
    }

    /// A `fetch_records` call dropped while it waits for a batch of a group
    /// loses nothing: the next call takes the group's batches and returns
    /// every record, in order.
    #[test]
    fn test_fetch_records_dropped_while_a_group_runs_resumes_on_the_next_call() {
        let config = make_fetch_config(IsolationLevel::ReadUncommitted, true);
        for compression in pooled_codecs() {
            let (buf, starts, _) = same_size_batches(4, &compression);
            let budget = DecodeBudget::with_policy(2, buf.len() - 1, 4);
            let gate = Arc::new(DecodeGate::default());
            let mut cf = with_decode_hook(gate.hook(), || read_fetch_with_budget(buf, &budget));
            assert_eq!(vec![starts], decoding_groups(&cf), "{compression:?}");
            gate.wait_entered();
            {
                let mut out = Vec::new();
                let call = cf.fetch_records(&config, &LenDeserializer, &LenDeserializer, 10, &mut out);
                assert!(
                    futures_util::FutureExt::now_or_never(call).is_none(),
                    "{compression:?}: the call waits for the group"
                );
                assert!(out.is_empty(), "{compression:?}");
            }
            assert_eq!(4, cf.decode_ahead.len(), "{compression:?}: the group stays with the fetch");
            gate.release();
            assert_eq!(
                (0..12).collect::<Vec<i64>>(),
                fetch_all_lengths(&mut cf, 10)
                    .into_iter()
                    .map(|(offset, _)| offset)
                    .collect::<Vec<_>>(),
                "{compression:?}"
            );
            assert_eq!((1, 4), (cf.decodes_started, cf.decoded_ahead_batches), "{compression:?}");
            wait_for_free_slots(&budget, 2);
        }
    }

    /// Parking, draining (as a seek does) or dropping a fetch while its
    /// group's job is part way, its first batch decoded and its second
    /// running, gives the group's slot back once the job has finished, and not
    /// before, and the job reads no batch after the one it was on. A fetch
    /// error in the group's first batch is reported once the job has finished,
    /// the cursor waiting for it, and then gives the slot back.
    #[test]
    fn test_a_partly_run_group_gives_its_slot_back_when_given_up() {
        for action in ["park", "drain", "drop", "error"] {
            for compression in pooled_codecs() {
                let (mut buf, starts, _) = same_size_batches(4, &compression);
                if action == "error" {
                    buf[starts[0] + RecordBatch::CRC_OFFSET] ^= 0xFF;
                }
                let budget = DecodeBudget::with_policy(2, buf.len() - 1, 4);
                let gate = Arc::new(DecodeGate::default());
                let hold = gate.hook();
                let runs = Arc::new(std::sync::atomic::AtomicUsize::new(0));
                let counted = Arc::clone(&runs);
                let hook: Arc<dyn Fn() + Send + Sync> = Arc::new(move || {
                    if counted.fetch_add(1, std::sync::atomic::Ordering::SeqCst) == 1 {
                        hold();
                    }
                });
                let mut cf = Some(with_decode_hook(hook, || read_fetch_with_budget(buf, &budget)));
                gate.wait_entered();
                let fetch = cf.as_mut().expect("the fetch");
                assert_eq!(vec![starts], decoding_groups(fetch), "{action} {compression:?}");
                assert!(
                    !fetch.decode_ahead[0].pending.is_done(),
                    "{action} {compression:?}: the job runs"
                );
                assert_eq!(1, budget.free_slots_for_test(), "{action} {compression:?}");
                if action == "error" {
                    let config = make_fetch_config(IsolationLevel::ReadUncommitted, true);
                    {
                        let mut out = Vec::new();
                        let call = fetch.fetch_records(&config, &LenDeserializer, &LenDeserializer, 10, &mut out);
                        assert!(
                            futures_util::FutureExt::now_or_never(call).is_none(),
                            "{compression:?}: the cursor waits for the job"
                        );
                    }
                    gate.release();
                    let (offsets, fault) = read_to_end_or_fault(fetch);
                    assert!(offsets.is_empty(), "{compression:?}");
                    assert!(
                        fault
                            .as_deref()
                            .is_some_and(|fault| fault.contains("Record is corrupt (stored crc = ")),
                        "{compression:?}: the checksum fails, {fault:?}"
                    );
                    assert!(fetch.decode_ahead.is_empty(), "{compression:?}");
                    wait_for_free_slots(&budget, 2);
                    assert_eq!(
                        4,
                        runs.load(std::sync::atomic::Ordering::SeqCst),
                        "{compression:?}: the job read the group"
                    );
                    continue;
                }
                match action {
                    "park" => fetch.park_decode_ahead(),
                    "drain" => fetch.drain(),
                    _ => cf = None,
                }
                if let Some(fetch) = &cf {
                    assert!(fetch.decode_ahead.is_empty(), "{action} {compression:?}");
                }
                assert_eq!(
                    1,
                    budget.free_slots_for_test(),
                    "{action} {compression:?}: held by the running job"
                );
                gate.release();
                wait_for_free_slots(&budget, 2);
                assert_eq!(
                    2,
                    runs.load(std::sync::atomic::Ordering::SeqCst),
                    "{action} {compression:?}: the batches after it not decoded"
                );
            }
        }
    }

    /// A one-record batch of a `size`-byte text value at `base_offset`,
    /// compressed with `compression`: small on the wire, large decoded.
    fn text_batch(base_offset: i64, size: usize, compression: &Compression) -> Vec<u8> {
        let mut builder = MemoryRecords::builder_with_initial_capacity_magic(
            size + 512,
            RecordBatch::MAGIC_VALUE_V2,
            Compression::none().build(),
            TimestampType::CreateTime,
            base_offset,
        );
        builder.append_with_offset_bytes(base_offset, 0, None, Some(&text_value(base_offset, size)));
        compressed_by_record(builder.build().buffer(), compression)
    }

    /// A group holds at most [`DECODE_AHEAD_MAX_BYTES`] of records decoded
    /// ahead: its job stops once its batches reach it, and the cursor reads
    /// the batches after that itself, the same records.
    #[test]
    fn test_a_group_decodes_ahead_at_most_the_cap() {
        const VALUE_SIZE: usize = 1 << 20;
        for compression in pooled_codecs() {
            let mut buf = Vec::new();
            for offset in 0..8 {
                buf.extend_from_slice(&text_batch(offset, VALUE_SIZE, &compression));
            }
            let budget = DecodeBudget::with_policy(2, buf.len() - 1, 4);
            let mut cf = read_fetch_with_budget(buf, &budget);
            assert_eq!(1, decoding_groups(&cf).len(), "{compression:?}");
            assert_eq!(8, cf.decode_ahead.len(), "{compression:?}");
            settle_decode_ahead(&cf);
            assert_eq!(
                (0..8).map(|offset| (offset, VALUE_SIZE)).collect::<Vec<_>>(),
                fetch_all_lengths(&mut cf, 3),
                "{compression:?}"
            );
            // Each batch holds 1 MiB and at most twice that, so two to four
            // are read whole and at most one more in part.
            assert!(
                (2..=5).contains(&cf.decoded_ahead_batches),
                "{compression:?}: {} decoded ahead",
                cf.decoded_ahead_batches
            );
            assert_eq!(
                8,
                cf.decoded_ahead_batches + cf.decodes_left_to_cursor,
                "{compression:?}: the rest left to the cursor"
            );
            assert_eq!(0, cf.decodes_claimed, "{compression:?}");
            wait_for_free_slots(&budget, 2);
        }
    }

    /// A fetch whose run of batches is one chunk read ahead by one job
    /// (`reading_ahead`), held for the job to finish before it is read.
    fn fetch_as_one_chunk(records: Vec<u8>) -> CompletedFetch {
        let cf = new_completed_fetch(0, records);
        assert_eq!(1, decoding_groups(&cf).len(), "one chunk");
        settle_decode_ahead(&cf);
        cf
    }

    /// Reads `cf` to its end or its fault under `config`, 3 records a call:
    /// each record's offset and value, and the cause of the fault, if any.
    fn read_values_to_end_or_fault(
        cf: &mut CompletedFetch,
        config: &FetchConfig,
    ) -> (Vec<(i64, Option<bytes::Bytes>)>, Option<String>) {
        let deserializer = crate::common::serialization::BytesDeserializer::new();
        let mut read = Vec::new();
        loop {
            match cf.fetch_records_now::<bytes::Bytes, bytes::Bytes>(config, &deserializer, &deserializer, 3) {
                Ok(records) if records.is_empty() => return (read, None),
                Ok(records) => read.extend(records.into_iter().map(|r| (r.offset(), r.value().cloned()))),
                Err(err) => return (read, Some(cause(&err).message().to_string())),
            }
        }
    }

    /// A batch of a codec the pool does not decompress (snappy, lz4, zstd:
    /// `cpu_pool::decompresses`) starts no job, even with free slots and no
    /// floor, and is read by the cursor, the records and their values those
    /// of a fetch with no budget.
    #[test]
    fn test_a_codec_the_pool_does_not_decompress_is_read_by_the_cursor() {
        let config = make_fetch_config(IsolationLevel::ReadUncommitted, true);
        for compression in inline_codecs() {
            let buf = new_multi_batch_records(0, 4, 3, compression.clone());
            let mut inline = new_completed_fetch_reading_inline(0, buf.clone(), Arc::new(BufferSupplier::create()));
            let expected = read_values_to_end_or_fault(&mut inline, &config);
            assert_eq!(
                (0..12).collect::<Vec<i64>>(),
                expected.0.iter().map(|(offset, _)| *offset).collect::<Vec<_>>(),
                "{compression:?}"
            );
            assert_eq!(None, expected.1, "{compression:?}");

            let budget = batch_budget(4);
            let mut cf = fetch_with_budget(buf, &budget);
            assert!(cf.decode_ahead.is_empty(), "{compression:?}");
            assert_eq!(Some(0), cf.undecodable_batch, "{compression:?}");
            assert_eq!(4, budget.free_slots_for_test(), "{compression:?}: no slot taken");
            assert_eq!(expected, read_values_to_end_or_fault(&mut cf, &config), "{compression:?}");
            assert_eq!(
                (0, 0, 0),
                (cf.decodes_started, cf.decoded_ahead_batches, cf.decodes_claimed),
                "{compression:?}: no job"
            );
            assert_eq!(4, budget.free_slots_for_test(), "{compression:?}");
        }
    }

    /// A fetch mixing gzip batches with a batch of a codec the pool does not
    /// decompress decodes the gzip batches ahead and leaves the other to the
    /// cursor: that batch ends the run, as an uncompressed one does, and once
    /// the cursor has installed it a new run starts from the batch after it.
    /// Every record is returned once, in order, with the values of a fetch
    /// with no budget.
    #[cfg(feature = "gzip")]
    #[test]
    fn test_a_fetch_mixing_gzip_with_a_cheap_codec_decodes_only_the_gzip_batches_ahead() {
        let config = make_fetch_config(IsolationLevel::ReadUncommitted, true);
        let gzip = Compression::gzip().build();
        for cheap in inline_codecs() {
            let codecs = [&gzip, &gzip, &cheap, &gzip, &gzip];
            let mut buf = Vec::new();
            let mut starts = Vec::new();
            for (n, compression) in (0..).zip(codecs) {
                starts.push(buf.len());
                buf.extend_from_slice(&new_multi_batch_records(n * 3, 1, 3, compression.clone()));
            }
            let mut inline = new_completed_fetch_reading_inline(0, buf.clone(), Arc::new(BufferSupplier::create()));
            let expected = read_values_to_end_or_fault(&mut inline, &config);
            assert_eq!(
                ((0..15).collect::<Vec<i64>>(), None),
                (
                    expected.0.iter().map(|(offset, _)| *offset).collect::<Vec<_>>(),
                    expected.1.clone()
                ),
                "{cheap:?}"
            );

            let budget = batch_budget(4);
            let mut cf = fetch_with_budget(buf, &budget);
            assert_eq!(
                vec![vec![starts[0]], vec![starts[1]]],
                decoding_groups(&cf),
                "{cheap:?}: the run stops before the {cheap:?} batch"
            );
            assert_eq!(Some(starts[2]), cf.undecodable_batch, "{cheap:?}");
            assert_eq!(expected, read_values_to_end_or_fault(&mut cf, &config), "{cheap:?}");
            assert_eq!(
                (4, 4),
                (cf.decodes_started, cf.decoded_ahead_batches),
                "{cheap:?}: the four gzip batches by the pool, resumed after the {cheap:?} batch"
            );
            wait_for_free_slots(&budget, 4);
        }
    }

    /// A batch in the middle of a chunk read ahead by one job that fails its
    /// checksum fails, under `check.crcs`, at that batch, after every record
    /// before it is returned, with the text the cursor reports when it reads
    /// the batch itself; the batches before it are installed from the job.
    /// Without `check.crcs` its records are returned, as the cursor's are.
    #[test]
    fn test_a_checksum_failure_in_a_chunk_read_ahead_fails_at_its_batch() {
        for compression in codecs() {
            // A codec the pool does not decompress is read by the cursor alone.
            let pooled = cpu_pool::decompresses(compression.compression_type());
            for check_crcs in [true, false] {
                let (mut buf, starts) = batches_with_starts(4, 3, &compression);
                buf[starts[2] + RecordBatch::CRC_OFFSET] ^= 0xFF;
                let config = make_fetch_config(IsolationLevel::ReadUncommitted, check_crcs);
                let mut inline = new_completed_fetch_reading_inline(0, buf.clone(), Arc::new(BufferSupplier::create()));
                let expected = read_values_to_end_or_fault(&mut inline, &config);
                let mut cf = if pooled {
                    fetch_as_one_chunk(buf)
                } else {
                    let cf = new_completed_fetch(0, buf);
                    assert!(cf.decode_ahead.is_empty(), "{compression:?}: no chunk");
                    cf
                };
                let read = read_values_to_end_or_fault(&mut cf, &config);
                assert_eq!(expected, read, "{compression:?} check.crcs={check_crcs}");
                if check_crcs {
                    assert_eq!(6, read.0.len(), "{compression:?}: the first two batches' records");
                    assert!(
                        read.1.as_deref().is_some_and(|fault| fault.starts_with(
                            "Record batch for partition test-0 at offset 6 is invalid, cause: Record is corrupt \
                             (stored crc = "
                        )),
                        "{compression:?}: {:?}",
                        read.1
                    );
                    assert_eq!(
                        if pooled { 2 } else { 0 },
                        cf.decoded_ahead_batches,
                        "{compression:?}: those before it from the job"
                    );
                } else {
                    assert_eq!((12, None), (read.0.len(), read.1.clone()), "{compression:?}");
                    assert_eq!(if pooled { 4 } else { 0 }, cf.decoded_ahead_batches, "{compression:?}");
                }
            }
        }
    }

    /// A batch in the middle of a chunk read ahead by one job whose stream is
    /// corrupt, or ends inside a record, fails at the same record and offset
    /// as when the cursor reads it, the records before the corruption, in
    /// that batch and those before it, returned first, with the same values.
    #[cfg(feature = "gzip")]
    #[test]
    fn test_a_corrupt_stream_in_a_chunk_read_ahead_fails_where_the_cursor_fails() {
        let config = make_fetch_config(IsolationLevel::ReadUncommitted, true);
        for compression in pooled_codecs() {
            let (valid, starts) = batches_with_starts(2, 3, &compression);
            // Garbled as a gzip stream, whatever its codec was, and re-signed.
            let garbled = {
                let mut buf = valid.clone();
                let mut third = new_multi_batch_records(6, 1, 3, compression.clone());
                third[RecordBatch::ATTRIBUTES_OFFSET + 1] &= !0x07;
                garble_as_compressed(&mut third);
                recompute_crc(&mut third);
                buf.extend_from_slice(&third);
                buf.extend_from_slice(&new_multi_batch_records(9, 1, 3, compression.clone()));
                buf
            };
            // A batch whose records end inside its second record.
            let cut = {
                let mut buf = valid.clone();
                let third = batch_with_overridden_record_count(6, 2, 2);
                let records = &third[RecordBatch::RECORD_BATCH_OVERHEAD..third.len() - 3];
                buf.extend_from_slice(&compressed_batch_with_records(&third, &[records], &compression));
                buf.extend_from_slice(&new_multi_batch_records(8, 1, 3, compression.clone()));
                buf
            };
            assert_eq!(2, starts.len());
            for (name, buf) in [("garbled", garbled), ("cut", cut)] {
                let mut inline = new_completed_fetch_reading_inline(0, buf.clone(), Arc::new(BufferSupplier::create()));
                let expected = read_values_to_end_or_fault(&mut inline, &config);
                assert!(expected.1.is_some(), "{compression:?} {name}: the batch fails");
                let mut cf = fetch_as_one_chunk(buf);
                assert_eq!(
                    expected,
                    read_values_to_end_or_fault(&mut cf, &config),
                    "{compression:?} {name}"
                );
                assert_eq!(
                    3, cf.decoded_ahead_batches,
                    "{compression:?} {name}: the failing one from the job too"
                );
            }
        }
    }

    /// An aborted transaction's batch inside a chunk read ahead by one job,
    /// its stream garbage and its checksum good, is skipped under
    /// READ_COMMITTED without a fault, its read dropped unseen, and the
    /// batches after it are installed from the job; the records are those the
    /// cursor returns reading the fetch itself.
    #[cfg(feature = "gzip")]
    #[test]
    fn test_an_aborted_batch_inside_a_chunk_read_ahead_raises_nothing() {
        const PRODUCER_ID: i64 = 42;
        let config = make_fetch_config(IsolationLevel::ReadCommitted, true);
        for compression in pooled_codecs() {
            let mut buf = new_multi_batch_records(0, 2, 3, compression.clone());
            let aborted_start = buf.len();
            buf.extend_from_slice(&batch_full(6, 2, PRODUCER_ID, true, false));
            garble_as_compressed(&mut buf[aborted_start..]);
            recompute_crc(&mut buf[aborted_start..]);
            buf.extend_from_slice(&new_multi_batch_records(8, 2, 3, compression.clone()));
            let fetch = |buf: Vec<u8>| {
                CompletedFetch::with_full(
                    make_subscriptions(),
                    Arc::new(BufferSupplier::create()),
                    tp("test", 0),
                    partition_data_with_aborted_txn(buf, PRODUCER_ID, 6),
                    test_aggregator(),
                    0,
                )
            };
            let mut inline = fetch(buf.clone());
            let expected = read_values_to_end_or_fault(&mut inline, &config);
            assert_eq!(None, expected.1, "{compression:?}");
            let mut cf = reading_ahead(fetch(buf));
            assert_eq!(
                vec![5],
                decoding_groups(&cf).iter().map(Vec::len).collect::<Vec<_>>(),
                "{compression:?}"
            );
            settle_decode_ahead(&cf);
            let read = read_values_to_end_or_fault(&mut cf, &config);
            assert_eq!(expected, read, "{compression:?}");
            assert_eq!(
                vec![0, 1, 2, 3, 4, 5, 8, 9, 10, 11, 12, 13],
                read.0.iter().map(|(offset, _)| *offset).collect::<Vec<_>>(),
                "{compression:?}"
            );
            assert_eq!(4, cf.decoded_ahead_batches, "{compression:?}: the others from the job");
        }
    }

    /// A chunk whose job reaches [`DECODE_AHEAD_MAX_BYTES`] part way leaves
    /// the rest of the chunk to the cursor, which reads it itself: the
    /// records, values included, are those read with nothing decoded ahead.
    #[test]
    fn test_a_chunk_capped_part_way_leaves_the_rest_to_the_cursor_with_the_same_records() {
        const VALUE_SIZE: usize = 1 << 20;
        let config = make_fetch_config(IsolationLevel::ReadUncommitted, true);
        for compression in pooled_codecs() {
            let mut buf = Vec::new();
            for offset in 0..7 {
                buf.extend_from_slice(&text_batch(offset, VALUE_SIZE, &compression));
            }
            let mut inline = new_completed_fetch_reading_inline(0, buf.clone(), Arc::new(BufferSupplier::create()));
            let expected = read_values_to_end_or_fault(&mut inline, &config);
            assert_eq!((7, None), (expected.0.len(), expected.1.clone()), "{compression:?}");
            let mut cf = fetch_as_one_chunk(buf);
            assert_eq!(expected, read_values_to_end_or_fault(&mut cf, &config), "{compression:?}");
            assert!(cf.decoded_ahead_batches >= 2, "{compression:?}: {}", cf.decoded_ahead_batches);
            assert!(cf.decodes_left_to_cursor >= 1, "{compression:?}: {}", cf.decodes_left_to_cursor);
            assert_eq!(7, cf.decoded_ahead_batches + cf.decodes_left_to_cursor, "{compression:?}");
        }
    }

    /// The records of a fetch's first chunk are returned while its second
    /// chunk's job still runs: `fetch_records` waits only once the cursor
    /// reaches the second chunk, and a call dropped there loses nothing.
    #[test]
    fn test_the_first_chunk_is_read_while_the_second_still_decodes() {
        let config = make_fetch_config(IsolationLevel::ReadUncommitted, true);
        for compression in pooled_codecs() {
            let (buf, starts, _) = same_size_batches(4, &compression);
            let budget = DecodeBudget::with_policy(2, 0, 2);
            let mut cf = fetch_with_budget_not_started(buf, &budget);
            // The first chunk alone, unheld, then the second, held.
            let held = budget.try_acquire().expect("a free slot");
            cf.maybe_start_decode_ahead();
            assert_eq!(vec![vec![starts[0], starts[1]]], decoding_groups(&cf), "{compression:?}");
            settle_decode_ahead(&cf);
            drop(held);
            let gate = Arc::new(DecodeGate::default());
            with_decode_hook(gate.hook(), || cf.maybe_start_decode_ahead());
            assert_eq!(
                vec![vec![starts[0], starts[1]], vec![starts[2], starts[3]]],
                decoding_groups(&cf),
                "{compression:?}"
            );
            gate.wait_entered();
            let mut out = Vec::new();
            {
                let call = cf.fetch_records(&config, &LenDeserializer, &LenDeserializer, 6, &mut out);
                assert!(
                    futures_util::FutureExt::now_or_never(call).is_some_and(|result| result.is_ok()),
                    "{compression:?}: the first chunk's records come without waiting"
                );
            }
            assert_eq!(
                (0..6).collect::<Vec<i64>>(),
                out.iter().map(ConsumerRecord::offset).collect::<Vec<_>>(),
                "{compression:?}"
            );
            {
                let mut more = Vec::new();
                let call = cf.fetch_records(&config, &LenDeserializer, &LenDeserializer, 6, &mut more);
                assert!(
                    futures_util::FutureExt::now_or_never(call).is_none(),
                    "{compression:?}: the second chunk is waited for"
                );
                assert!(more.is_empty(), "{compression:?}");
            }
            gate.release();
            let rest = fetch_all_lengths(&mut cf, 10);
            assert_eq!(
                (6..12).collect::<Vec<i64>>(),
                rest.iter().map(|&(offset, _)| offset).collect::<Vec<_>>(),
                "{compression:?}: nothing lost by the dropped call"
            );
            assert_eq!(4, cf.decoded_ahead_batches, "{compression:?}");
            wait_for_free_slots(&budget, 2);
        }
    }
}
