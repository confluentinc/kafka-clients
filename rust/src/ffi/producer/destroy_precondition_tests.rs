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

//! A client's `_destroy` while one of the caller's C functions runs on one of
//! the client's threads (the notify hook, a C partitioner, serializer or
//! deserializer), or from a thread inside a call, callback or C function of the
//! same client, is a type precondition failure, reported at once through the
//! `_err` twin, the client staying usable; a successful `_destroy` lets no such
//! function start afterwards
//! ([`ClientGate::release`](crate::ffi::client_gate::ClientGate::release)).

use std::collections::HashSet;
use std::ffi::{CStr, CString, c_char, c_void};
use std::sync::atomic::{AtomicI64, AtomicUsize, Ordering};
use std::sync::{Condvar, Mutex};
use std::time::{Duration, Instant};

use crate::common::{Cluster, Node, PartitionInfo};
use crate::ffi::cancellation_token::kafka_CancellationToken_t;
use crate::ffi::common::cluster::{box_cluster, kafka_common_Cluster_destroy, kafka_common_Cluster_t};
use crate::ffi::common::release_probe::wait_stopped;
use crate::ffi::common::serialization::serializer::{
    kafka_common_serialization_Serializer__set_callback_result, kafka_common_serialization_Serializer_new_async,
    kafka_common_serialization_Serializer_t,
};
use crate::ffi::common::{kafka_common_Error_destroy, kafka_common_Error_message, kafka_common_Error_t};
use crate::ffi::error_predicates::kafka_common_Error_is_local_illegal_state_error;
use crate::ffi::kafka_future::{kafka_common_KafkaFuture_destroy, kafka_common_KafkaFuture_t};
use crate::ffi::producer::kafka_producer::{
    kafka_producer_KafkaProducer__as_Producer, kafka_producer_KafkaProducer_destroy_err,
    kafka_producer_KafkaProducer_new, kafka_producer_KafkaProducer_t,
};
use crate::ffi::producer::mock_producer::{
    kafka_producer_MockProducer__as_Producer, kafka_producer_MockProducer_destroy,
    kafka_producer_MockProducer_destroy_err, kafka_producer_MockProducer_t, kafka_producer_MockProducer_with_options,
    kafka_producer_MockProducerOptions_destroy, kafka_producer_MockProducerOptionsBuilder_build,
    kafka_producer_MockProducerOptionsBuilder_destroy, kafka_producer_MockProducerOptionsBuilder_new,
    kafka_producer_MockProducerOptionsBuilder_set_auto_complete, kafka_producer_MockProducerOptionsBuilder_set_cluster,
    kafka_producer_MockProducerOptionsBuilder_set_partitioner,
    kafka_producer_MockProducerOptionsBuilder_set_value_serializer,
};
use crate::ffi::producer::partitioner::kafka_producer_Partitioner_new;
use crate::ffi::producer::producer_config::{kafka_producer_ProducerConfig_destroy, kafka_producer_ProducerConfig_new};
use crate::ffi::producer::producer_record::{kafka_producer_ProducerRecord_destroy, kafka_producer_ProducerRecord_new};
use crate::ffi::producer::{
    kafka_producer_Producer__execute_callbacks, kafka_producer_Producer__set_callbacks_notify,
    kafka_producer_Producer_send_cb, kafka_producer_Producer_t,
};
use crate::ffi::util::{box_string_map, kafka_Bytes_t, kafka_Map_destroy};

/// A C function that blocks until the test opens it, counting its calls.
#[derive(Default)]
struct Blocking {
    calls: AtomicUsize,
    open: Mutex<bool>,
    opened: Condvar,
}

impl Blocking {
    fn enter(&self) {
        self.calls.fetch_add(1, Ordering::SeqCst);
        let mut open = self.open.lock().unwrap();
        while !*open {
            open = self.opened.wait(open).unwrap();
        }
    }

    fn wait_calls(&self, calls: usize) {
        let deadline = Instant::now() + Duration::from_secs(10);
        while self.calls.load(Ordering::SeqCst) < calls {
            assert!(Instant::now() < deadline, "the C function was called");
            std::thread::sleep(Duration::from_millis(1));
        }
    }

    fn open(&self) {
        *self.open.lock().unwrap() = true;
        self.opened.notify_all();
    }
}

unsafe extern "C" fn blocking_partition(
    self_: *mut c_void,
    _topic: *const c_char,
    _key: *const c_void,
    _key_bytes: kafka_Bytes_t,
    _value: *const c_void,
    _value_bytes: kafka_Bytes_t,
    _cluster: *const kafka_common_Cluster_t,
) -> i32 {
    // SAFETY: Test code: `self_` is the `Blocking` the test registered, alive until the producer is
    // destroyed.
    unsafe { &*(self_ as *const Blocking) }.enter();
    0
}

/// A raw pointer handed to another thread of the test.
#[derive(Clone, Copy)]
struct Ptr<T>(*const T);
// SAFETY: Test code: each pointer is used by the thread it is sent to while the test keeps what it
// points at alive, and the C API documents the handles as usable from any thread.
unsafe impl<T> Send for Ptr<T> {}

impl<T> Ptr<T> {
    fn get(self) -> *const T {
        self.0
    }
}

/// The cluster of one topic `t` with one partition, so the mock partitions.
fn one_partition_cluster() -> *mut kafka_common_Cluster_t {
    let node = Node::new(0, "localhost".into(), 9092);
    box_cluster(Cluster::new(
        None,
        vec![node.clone()],
        vec![PartitionInfo::new(
            "t".into(),
            0,
            Some(node.clone()),
            vec![node.clone()],
            vec![node],
        )],
        HashSet::new(),
        HashSet::new(),
    ))
}

/// A mock producer auto-completing its sends, with the given C partitioner
/// and value serializer (`NULL` for none).
///
/// # Safety
///
/// Test code: the handles are live and consumed by the builder.
unsafe fn mock(
    partitioner: *mut crate::ffi::producer::partitioner::kafka_producer_Partitioner_t,
    value_serializer: *mut kafka_common_serialization_Serializer_t,
) -> *mut kafka_producer_MockProducer_t {
    // SAFETY: Per this function's `# Safety`; every handle made here is destroyed once.
    unsafe {
        let builder = kafka_producer_MockProducerOptionsBuilder_new();
        kafka_producer_MockProducerOptionsBuilder_set_auto_complete(builder, 1);
        let cluster = one_partition_cluster();
        kafka_producer_MockProducerOptionsBuilder_set_cluster(builder, cluster);
        kafka_common_Cluster_destroy(cluster);
        if !partitioner.is_null() {
            kafka_producer_MockProducerOptionsBuilder_set_partitioner(builder, partitioner);
        }
        if !value_serializer.is_null() {
            kafka_producer_MockProducerOptionsBuilder_set_value_serializer(builder, value_serializer);
        }
        let mut err = std::ptr::null_mut();
        let options = kafka_producer_MockProducerOptionsBuilder_build(builder, &raw mut err);
        assert!(err.is_null());
        kafka_producer_MockProducerOptionsBuilder_destroy(builder);
        let mock = kafka_producer_MockProducer_with_options(options);
        kafka_producer_MockProducerOptions_destroy(options);
        mock
    }
}

/// Counts the `send_cb` completions.
unsafe extern "C" fn count_sent(
    value: *mut kafka_common_KafkaFuture_t,
    error: *mut kafka_common_Error_t,
    opaque: *mut c_void,
) {
    // SAFETY: Test code: the completion owns `value` and `error`; `opaque` is the counter the test
    // keeps alive until the completion ran.
    unsafe {
        if !value.is_null() {
            kafka_common_KafkaFuture_destroy(value);
        }
        if !error.is_null() {
            kafka_common_Error_destroy(error);
        }
        (*(opaque as *const AtomicUsize)).fetch_add(1, Ordering::SeqCst);
    }
}

/// Sends one record to `t` with `send_cb` on a new thread, counting the
/// completion in `sent`.
fn send_on_a_thread(view: *const kafka_producer_Producer_t, sent: &AtomicUsize) -> std::thread::JoinHandle<()> {
    let (view, sent) = (Ptr(view), Ptr(sent as *const AtomicUsize));
    std::thread::spawn(move || {
        let topic = CString::new("t").unwrap();
        let value = kafka_Bytes_t::from_slice(b"v");
        // SAFETY: Test code: the producer is not destroyed before this thread is joined; the
        // record is destroyed once, after the call that borrows it.
        unsafe {
            let record =
                kafka_producer_ProducerRecord_new(topic.as_ptr(), &value as *const kafka_Bytes_t as *const c_void);
            kafka_producer_Producer_send_cb(
                view.get(),
                record,
                std::ptr::null(),
                Some(count_sent),
                sent.get() as *mut c_void,
            );
            kafka_producer_ProducerRecord_destroy(record);
        }
    })
}

/// Runs the queued callbacks until `sent` reaches `count`.
///
/// # Safety
///
/// Test code: `view` is live.
unsafe fn pump_until(view: *const kafka_producer_Producer_t, sent: &AtomicUsize, count: usize) {
    let deadline = Instant::now() + Duration::from_secs(10);
    while sent.load(Ordering::SeqCst) < count {
        assert!(Instant::now() < deadline, "the completion fired");
        // SAFETY: Per this function's `# Safety`.
        unsafe { kafka_producer_Producer__execute_callbacks(view) };
        std::thread::sleep(Duration::from_millis(1));
    }
}

/// Asserts `err` is the precondition failure of `export` naming `running`,
/// and frees it.
///
/// # Safety
///
/// Test code: `err` is NULL or an owned error.
unsafe fn assert_destroy_refused(err: *mut kafka_common_Error_t, export: &str, running: &str) {
    assert!(!err.is_null(), "{export} reported the precondition failure");
    // SAFETY: Per this function's `# Safety`: `err` is owned, read, then destroyed once.
    unsafe {
        assert_eq!(kafka_common_Error_is_local_illegal_state_error(err), 1);
        let message = CStr::from_ptr(kafka_common_Error_message(err)).to_string_lossy().into_owned();
        assert_eq!(
            message,
            format!(
                "{export} called while a function of the caller's runs on one of the client's threads \
                 ({running}): a client may be destroyed only when none of its functions runs, so destroy it once that \
                 function returned"
            )
        );
        kafka_common_Error_destroy(err);
    }
}

/// `_destroy` while a C partitioner runs on another thread fails at once
/// through the `_err` twin; the producer stays usable, and once the
/// partitioner returned it is destroyed.
#[test]
fn destroy_while_a_c_partitioner_runs_is_refused_at_once() {
    let blocking = Blocking::default();
    let sent = AtomicUsize::new(0);
    // SAFETY: Test code: `blocking` and `sent` outlive the producer and the sending thread; every
    // handle is destroyed once.
    unsafe {
        let partitioner = kafka_producer_Partitioner_new(
            &blocking as *const Blocking as *mut c_void,
            None,
            Some(blocking_partition),
            None,
        );
        let producer = mock(partitioner, std::ptr::null_mut());
        let view = kafka_producer_MockProducer__as_Producer(producer);
        let sender = send_on_a_thread(view, &sent);
        blocking.wait_calls(1);

        let mut err = std::ptr::null_mut();
        let started = Instant::now();
        kafka_producer_MockProducer_destroy_err(producer, &raw mut err);
        assert!(
            started.elapsed() < Duration::from_millis(500),
            "it did not wait: {:?}",
            started.elapsed()
        );
        assert_destroy_refused(err, "kafka_producer_MockProducer_destroy", "partitioner");

        blocking.open();
        sender.join().unwrap();
        pump_until(view, &sent, 1);
        let mut err = std::ptr::null_mut();
        kafka_producer_MockProducer_destroy_err(producer, &raw mut err);
        assert!(err.is_null(), "destroyed once the partitioner returned");
    }
}

/// What the serializer of the tests does.
#[derive(Default)]
struct SerializerState {
    handle: AtomicUsize,
    blocking: Blocking,
    /// When set, `serialize` blocks, then reports at once; otherwise it keeps
    /// the callback id for the test to report later.
    blocks: std::sync::atomic::AtomicBool,
    id: AtomicI64,
}

unsafe extern "C" fn test_serialize(
    self_: *mut c_void,
    _topic: *const c_char,
    _data: *const c_void,
    _cancellation_token: *const kafka_CancellationToken_t,
    callback_id: i64,
) {
    // SAFETY: Test code: `self_` is the `SerializerState` the test registered, alive until every
    // call reported; `handle` is the serializer handle, valid for the report.
    unsafe {
        let state = &*(self_ as *const SerializerState);
        if state.blocks.load(Ordering::SeqCst) {
            state.blocking.enter();
            let bytes = kafka_Bytes_t::from_slice(b"v");
            kafka_common_serialization_Serializer__set_callback_result(
                state.handle.load(Ordering::SeqCst) as *const kafka_common_serialization_Serializer_t,
                callback_id,
                &bytes as *const kafka_Bytes_t as *mut c_void,
                std::ptr::null_mut(),
            );
        } else {
            state.blocking.calls.fetch_add(1, Ordering::SeqCst);
            state.id.store(callback_id, Ordering::SeqCst);
        }
    }
}

/// `_destroy` while a C serializer runs on one of the producer's threads
/// (`send_cb` hands a record with a C serializer to the submission task)
/// fails at once; once the serializer returned, the producer is destroyed.
#[test]
fn destroy_while_a_c_serializer_runs_is_refused_at_once() {
    let state = SerializerState::default();
    state.blocks.store(true, Ordering::SeqCst);
    let sent = AtomicUsize::new(0);
    // SAFETY: Test code: `state` and `sent` outlive the producer's runtime; every handle is
    // destroyed once.
    unsafe {
        let serializer = kafka_common_serialization_Serializer_new_async(
            &state as *const SerializerState as *mut c_void,
            Some(test_serialize),
            None,
            None,
            None,
        );
        state.handle.store(serializer as usize, Ordering::SeqCst);
        let producer = mock(std::ptr::null_mut(), serializer);
        let view = kafka_producer_MockProducer__as_Producer(producer);
        let stopped = crate::ffi::producer::client_ref(view, "view").runtime.own_threads_for_test();
        send_on_a_thread(view, &sent).join().unwrap();
        state.blocking.wait_calls(1);

        let mut err = std::ptr::null_mut();
        let started = Instant::now();
        kafka_producer_MockProducer_destroy_err(producer, &raw mut err);
        assert!(
            started.elapsed() < Duration::from_millis(500),
            "it did not wait: {:?}",
            started.elapsed()
        );
        assert_destroy_refused(err, "kafka_producer_MockProducer_destroy", "serializer");

        state.blocking.open();
        pump_until(view, &sent, 1);
        let mut err = std::ptr::null_mut();
        kafka_producer_MockProducer_destroy_err(producer, &raw mut err);
        assert!(err.is_null(), "destroyed once the serializer returned");
        wait_stopped(stopped);
    }
}

/// No C function starts after a successful `_destroy`: a record whose C
/// serializer reports after the destroy is not partitioned by the C
/// partitioner (the call that would follow the report), which the caller
/// may free once `_destroy` returned.
#[test]
fn no_c_partitioner_call_starts_after_the_destroy() {
    let state = SerializerState::default();
    state.id.store(-1, Ordering::SeqCst);
    let partitions = Blocking::default();
    partitions.open();
    let sent = AtomicUsize::new(0);
    // SAFETY: Test code: `state`, `partitions` and `sent` outlive the producer's runtime; every
    // handle is destroyed once; the serializer handle stays valid for the report after the destroy,
    // as `kafka_common_serialization_Serializer_new_async` documents.
    unsafe {
        let serializer = kafka_common_serialization_Serializer_new_async(
            &state as *const SerializerState as *mut c_void,
            Some(test_serialize),
            None,
            None,
            None,
        );
        let partitioner = kafka_producer_Partitioner_new(
            &partitions as *const Blocking as *mut c_void,
            None,
            Some(blocking_partition),
            None,
        );
        let producer = mock(partitioner, serializer);
        let view = kafka_producer_MockProducer__as_Producer(producer);
        let stopped = crate::ffi::producer::client_ref(view, "view").runtime.own_threads_for_test();
        send_on_a_thread(view, &sent).join().unwrap();
        state.blocking.wait_calls(1);

        // Nothing of the caller's runs: the serializer only awaits its report. The entry point
        // drops the completion the send still owes, which the `_err` twin would refuse to.
        kafka_producer_MockProducer_destroy(producer);

        let bytes = kafka_Bytes_t::from_slice(b"v");
        kafka_common_serialization_Serializer__set_callback_result(
            serializer,
            state.id.load(Ordering::SeqCst),
            &bytes as *const kafka_Bytes_t as *mut c_void,
            std::ptr::null_mut(),
        );
        wait_stopped(stopped);
        assert_eq!(
            partitions.calls.load(Ordering::SeqCst),
            0,
            "no partitioner call after the destroy"
        );
        assert_eq!(sent.load(Ordering::SeqCst), 0, "no completion fires after the destroy");
    }
}

/// The state of the notify hook of the tests: it takes `lock`, the mutex a
/// condition-variable hook signals under.
struct Hook {
    lock: Mutex<()>,
    calls: AtomicUsize,
}

unsafe extern "C" fn locking_notify(opaque: *mut c_void) {
    // SAFETY: Test code: `opaque` is the `Hook` the test registered, alive until the producer is
    // destroyed.
    let hook = unsafe { &*(opaque as *const Hook) };
    hook.calls.fetch_add(1, Ordering::SeqCst);
    drop(hook.lock.lock().unwrap());
}

/// A `KafkaProducer` with no broker to reach, whose records fail on its
/// runtime after `max.block.ms` (100 ms): their completions are queued there.
///
/// # Safety
///
/// Test code: the caller destroys the producer once.
unsafe fn unreachable_producer() -> *mut kafka_producer_KafkaProducer_t {
    let props = box_string_map([("bootstrap.servers", "127.0.0.1:1"), ("max.block.ms", "100")]);
    // SAFETY: Per this function's `# Safety`; the map and the config are destroyed once.
    unsafe {
        let mut err = std::ptr::null_mut();
        let config = kafka_producer_ProducerConfig_new(props, &raw mut err);
        assert!(err.is_null());
        kafka_Map_destroy(props);
        let producer =
            kafka_producer_KafkaProducer_new(config, std::ptr::null_mut(), std::ptr::null_mut(), &raw mut err);
        assert!(err.is_null());
        kafka_producer_ProducerConfig_destroy(config);
        producer
    }
}

/// The deadlock of a hook that signals a condition variable whose mutex the
/// destroying thread holds: the hook runs on the producer's runtime (the
/// record's metadata wait fails there) and waits for the mutex; `_destroy`,
/// called with the mutex held, no longer waits for the hook, it fails at
/// once. The hook then runs to its end once the mutex is released, and the
/// producer is destroyed.
#[test]
fn destroy_while_the_notify_hook_runs_is_refused_and_does_not_deadlock() {
    let hook = Hook { lock: Mutex::new(()), calls: AtomicUsize::new(0) };
    let sent = AtomicUsize::new(0);
    // SAFETY: Test code: `hook` and `sent` outlive the producer's runtime; every handle is
    // destroyed once.
    unsafe {
        let producer = unreachable_producer();
        let view = kafka_producer_KafkaProducer__as_Producer(producer);
        let stopped = crate::ffi::producer::client_ref(view, "view").runtime.own_threads_for_test();
        kafka_producer_Producer__set_callbacks_notify(view, Some(locking_notify), &hook as *const Hook as *mut c_void);
        let held = hook.lock.lock().unwrap();
        send_on_a_thread(view, &sent).join().unwrap();
        let deadline = Instant::now() + Duration::from_secs(10);
        while hook.calls.load(Ordering::SeqCst) == 0 {
            assert!(Instant::now() < deadline, "the hook was called");
            std::thread::sleep(Duration::from_millis(1));
        }

        let mut err = std::ptr::null_mut();
        let started = Instant::now();
        kafka_producer_KafkaProducer_destroy_err(producer, &raw mut err);
        assert!(
            started.elapsed() < Duration::from_millis(500),
            "it did not wait: {:?}",
            started.elapsed()
        );
        assert_destroy_refused(err, "kafka_producer_KafkaProducer_destroy", "notify hook");

        drop(held);
        pump_until(view, &sent, 1);
        let mut err = std::ptr::null_mut();
        kafka_producer_KafkaProducer_destroy_err(producer, &raw mut err);
        assert!(err.is_null(), "destroyed once the hook returned");
        wait_stopped(stopped);
    }
}

/// The producer a notify hook destroys from inside itself, and what the
/// destroy reported.
struct SelfDestroy {
    producer: AtomicUsize,
    refusal: Mutex<Option<String>>,
}

unsafe extern "C" fn destroying_notify(opaque: *mut c_void) {
    // SAFETY: Test code: `opaque` is the `SelfDestroy` the test registered, alive until the
    // producer's runtime stopped; the destroy is tried once, here, and its error freed once.
    unsafe {
        let state = &*(opaque as *const SelfDestroy);
        let producer = state.producer.swap(0, Ordering::SeqCst);
        if producer != 0 {
            let mut err = std::ptr::null_mut();
            kafka_producer_KafkaProducer_destroy_err(producer as *mut kafka_producer_KafkaProducer_t, &raw mut err);
            *state.refusal.lock().unwrap() = Some(refusal_of(err));
        }
    }
}

/// The message of `err`, a `LocalIllegalState` error, which it frees; empty
/// for NULL.
///
/// # Safety
///
/// Test code: `err` is NULL or an owned error.
unsafe fn refusal_of(err: *mut kafka_common_Error_t) -> String {
    if err.is_null() {
        return String::new();
    }
    // SAFETY: Per this function's `# Safety`: `err` is owned, read, then destroyed once.
    unsafe {
        assert_eq!(kafka_common_Error_is_local_illegal_state_error(err), 1);
        let message = CStr::from_ptr(kafka_common_Error_message(err)).to_string_lossy().into_owned();
        kafka_common_Error_destroy(err);
        message
    }
}

/// The refusal of `export` called from inside one of the client's own
/// functions (`running`: its notify hook, a C serializer, ...).
fn own_function_refusal(export: &str, running: &str) -> String {
    format!(
        "{export} called from inside the client's {running}: a client may not be destroyed from inside one of \
         its own calls, callbacks or functions: destroy it once that call returned"
    )
}

/// The refusal of `export` called from inside one of the client's callbacks
/// that no call on the client runs (a blocking get of one of its futures).
fn own_callback_refusal(export: &str) -> String {
    format!(
        "{export} called from inside one of the client's callbacks: a client may not be destroyed from inside \
         one of its own calls, callbacks or functions: destroy it once that call returned"
    )
}

/// The refusal of `export` called from inside `call`, a call on the same
/// client.
fn own_call_refusal(export: &str, call: &str) -> String {
    format!(
        "{export} called from inside {call} on the same client: a client may not be destroyed from inside one \
         of its own calls, callbacks or functions: destroy it once that call returned"
    )
}

/// A notify hook may not destroy its own client, even called on one of the
/// client's own threads (the record's metadata wait times out there): the
/// destroy is refused, the producer stays usable, and it is destroyed once the
/// hook returned.
#[test]
fn the_notify_hook_may_not_destroy_its_own_producer() {
    let state = SelfDestroy { producer: AtomicUsize::new(0), refusal: Mutex::new(None) };
    let sent = AtomicUsize::new(0);
    // SAFETY: Test code: `state` and `sent` outlive the producer's runtime; every handle is
    // destroyed once.
    unsafe {
        let producer = unreachable_producer();
        let view = kafka_producer_KafkaProducer__as_Producer(producer);
        let stopped = crate::ffi::producer::client_ref(view, "view").runtime.own_threads_for_test();
        state.producer.store(producer as usize, Ordering::SeqCst);
        kafka_producer_Producer__set_callbacks_notify(
            view,
            Some(destroying_notify),
            &state as *const SelfDestroy as *mut c_void,
        );
        // The record waits for its metadata on the runtime; its failure after `max.block.ms`
        // queues the completion there, which fires the hook on a runtime thread.
        send_on_a_thread(view, &sent).join().unwrap();
        let deadline = Instant::now() + Duration::from_secs(10);
        let refusal = loop {
            if let Some(refusal) = state.refusal.lock().unwrap().take() {
                break refusal;
            }
            assert!(Instant::now() < deadline, "the hook tried to destroy the producer");
            std::thread::sleep(Duration::from_millis(1));
        };
        assert_eq!(
            refusal,
            own_function_refusal("kafka_producer_KafkaProducer_destroy", "notify hook")
        );
        // The handle stays valid: the queued completion still fires.
        pump_until(view, &sent, 1);
        // The destroy is refused while the hook call still runs or a callback is owed: run what is
        // queued and try again.
        let deadline = Instant::now() + Duration::from_secs(30);
        loop {
            kafka_producer_Producer__execute_callbacks(view);
            let mut err = std::ptr::null_mut();
            kafka_producer_KafkaProducer_destroy_err(producer, &raw mut err);
            if err.is_null() {
                break;
            }
            kafka_common_Error_destroy(err);
            assert!(Instant::now() < deadline, "destroyed once the hook returned");
            std::thread::yield_now();
        }
        wait_stopped(stopped);
    }
}

/// What a function of the caller's that destroys its mock from inside itself
/// saw: the mock to destroy, and the error its `_destroy_err` reported.
struct InlineDestroy {
    producer: AtomicUsize,
    /// The error's message, or empty for a destroy that went through.
    refusal: Mutex<Option<String>>,
}

impl InlineDestroy {
    /// Destroys the mock, once, recording the refusal.
    ///
    /// # Safety
    ///
    /// Test code: `producer` holds a live mock or 0.
    unsafe fn destroy(&self) {
        let producer = self.producer.swap(0, Ordering::SeqCst);
        if producer == 0 {
            return;
        }
        let mut err = std::ptr::null_mut();
        // SAFETY: Per this function's `# Safety`; the error is owned, read, then destroyed once.
        let refusal = unsafe {
            kafka_producer_MockProducer_destroy_err(producer as *mut kafka_producer_MockProducer_t, &raw mut err);
            if err.is_null() {
                String::new()
            } else {
                assert_eq!(kafka_common_Error_is_local_illegal_state_error(err), 1);
                let message = CStr::from_ptr(kafka_common_Error_message(err)).to_string_lossy().into_owned();
                kafka_common_Error_destroy(err);
                message
            }
        };
        *self.refusal.lock().unwrap() = Some(refusal);
    }

    fn refusal(&self) -> String {
        self.refusal
            .lock()
            .unwrap()
            .clone()
            .expect("the function tried to destroy the mock")
    }
}

/// The refusal of a destroy from inside a function a call into the mock runs inline.
fn inline_refusal(running: &str) -> String {
    own_function_refusal("kafka_producer_MockProducer_destroy", running)
}

unsafe extern "C" fn destroying_inline_notify(opaque: *mut c_void) {
    // SAFETY: Test code: `opaque` is the `InlineDestroy` the test registered, alive until the mock
    // is destroyed.
    unsafe { (*(opaque as *const InlineDestroy)).destroy() };
}

unsafe extern "C" fn ignore_completion(
    _self: *mut c_void,
    _metadata: *const crate::ffi::producer::record_metadata::kafka_producer_RecordMetadata_t,
    _error: *const kafka_common_Error_t,
    _callback_id: i64,
) {
}

/// Sends one record to `t` with the blocking `send_with_callback`, a callback
/// that is never pumped, and asserts the send succeeded.
///
/// # Safety
///
/// Test code: `view` is live.
unsafe fn blocking_send(view: *const kafka_producer_Producer_t, with_callback: bool) {
    let topic = CString::new("t").unwrap();
    let value = kafka_Bytes_t::from_slice(b"v");
    // SAFETY: Per this function's `# Safety`; the record is destroyed once, the future returned.
    unsafe {
        let record = kafka_producer_ProducerRecord_new(topic.as_ptr(), &value as *const kafka_Bytes_t as *const c_void);
        let callback = if with_callback {
            crate::ffi::producer::callback::kafka_producer_Callback_new_async(
                std::ptr::null_mut(),
                Some(ignore_completion),
            )
        } else {
            std::ptr::null_mut()
        };
        let mut err = std::ptr::null_mut();
        let future = crate::ffi::producer::kafka_producer_Producer_send_with_callback(
            view,
            record,
            callback,
            std::ptr::null(),
            &raw mut err,
        );
        assert!(err.is_null(), "the send went on with a live handle");
        kafka_common_KafkaFuture_destroy(future);
        kafka_producer_ProducerRecord_destroy(record);
    }
}

/// A notify hook a mock's blocking send fires inline (the auto-completed
/// record queues its callback on the calling thread) may not destroy the mock
/// from there: the send would go on with the freed handle. The destroy is a
/// precondition failure, the send completes, and the mock is destroyed after.
#[test]
fn the_notify_hook_fired_inside_a_call_may_not_destroy_its_client() {
    let state = InlineDestroy { producer: AtomicUsize::new(0), refusal: Mutex::new(None) };
    // SAFETY: Test code: `state` outlives the mock; every handle is destroyed once.
    unsafe {
        let producer = mock(std::ptr::null_mut(), std::ptr::null_mut());
        let view = kafka_producer_MockProducer__as_Producer(producer);
        let stopped = crate::ffi::producer::client_ref(view, "view").runtime.own_threads_for_test();
        state.producer.store(producer as usize, Ordering::SeqCst);
        kafka_producer_Producer__set_callbacks_notify(
            view,
            Some(destroying_inline_notify),
            &state as *const InlineDestroy as *mut c_void,
        );
        blocking_send(view, true);
        assert_eq!(state.refusal(), inline_refusal("notify hook"));

        // Destroyed once the send returned: the entry point drops the callback never pumped,
        // which the `_err` twin would refuse to.
        kafka_producer_MockProducer_destroy(producer);
        wait_stopped(stopped);
    }
}

unsafe extern "C" fn destroying_serialize(
    self_: *mut c_void,
    _topic: *const c_char,
    _data: *const c_void,
    _cancellation_token: *const kafka_CancellationToken_t,
    callback_id: i64,
) {
    // SAFETY: Test code: `self_` is the `(InlineDestroy, serializer handle)` the test registered,
    // alive until the mock is destroyed; the report goes to the live serializer handle.
    unsafe {
        let (state, handle) = &*(self_ as *const (InlineDestroy, AtomicUsize));
        state.destroy();
        let bytes = kafka_Bytes_t::from_slice(b"v");
        kafka_common_serialization_Serializer__set_callback_result(
            handle.load(Ordering::SeqCst) as *const kafka_common_serialization_Serializer_t,
            callback_id,
            &bytes as *const kafka_Bytes_t as *mut c_void,
            std::ptr::null_mut(),
        );
    }
}

/// A C serializer that a blocking `send` runs on the calling thread may not
/// destroy its mock from there either.
#[test]
fn a_c_serializer_inside_a_blocking_send_may_not_destroy_its_client() {
    let state = (
        InlineDestroy { producer: AtomicUsize::new(0), refusal: Mutex::new(None) },
        AtomicUsize::new(0),
    );
    // SAFETY: Test code: `state` outlives the mock; every handle is destroyed once.
    unsafe {
        let serializer = kafka_common_serialization_Serializer_new_async(
            &state as *const _ as *mut c_void,
            Some(destroying_serialize),
            None,
            None,
            None,
        );
        state.1.store(serializer as usize, Ordering::SeqCst);
        let producer = mock(std::ptr::null_mut(), serializer);
        let view = kafka_producer_MockProducer__as_Producer(producer);
        let stopped = crate::ffi::producer::client_ref(view, "view").runtime.own_threads_for_test();
        state.0.producer.store(producer as usize, Ordering::SeqCst);
        blocking_send(view, false);
        assert_eq!(state.0.refusal(), inline_refusal("serializer"));

        let mut err = std::ptr::null_mut();
        kafka_producer_MockProducer_destroy_err(producer, &raw mut err);
        assert!(err.is_null(), "destroyed once the send returned");
        wait_stopped(stopped);
    }
}

/// A C `ConsumerGroupMetadata` counting the calls of its functions and
/// whether any ran on another thread than the test's.
struct GroupMetadata {
    test_thread: std::thread::ThreadId,
    calls: AtomicUsize,
    elsewhere: AtomicUsize,
}

impl GroupMetadata {
    /// Counts a call.
    ///
    /// # Safety
    ///
    /// Test code: `self_` is the live `GroupMetadata` the test registered.
    unsafe fn call<'a>(self_: *mut c_void) -> &'a Self {
        // SAFETY: Per this function's `# Safety`.
        let state = unsafe { &*(self_ as *const Self) };
        state.calls.fetch_add(1, Ordering::SeqCst);
        if std::thread::current().id() != state.test_thread {
            state.elsewhere.fetch_add(1, Ordering::SeqCst);
        }
        state
    }
}

unsafe extern "C" fn group_id(self_: *mut c_void) -> *const c_char {
    // SAFETY: Test code: `self_` is the registered state.
    unsafe { GroupMetadata::call(self_) };
    c"g".as_ptr()
}

unsafe extern "C" fn generation_id(self_: *mut c_void) -> i32 {
    // SAFETY: Test code: `self_` is the registered state.
    unsafe { GroupMetadata::call(self_) };
    1
}

unsafe extern "C" fn member_id(self_: *mut c_void) -> *const c_char {
    // SAFETY: Test code: `self_` is the registered state.
    unsafe { GroupMetadata::call(self_) };
    c"m".as_ptr()
}

unsafe extern "C" fn group_instance_id(self_: *mut c_void) -> *const c_char {
    // SAFETY: Test code: `self_` is the registered state.
    unsafe { GroupMetadata::call(self_) };
    std::ptr::null()
}

/// Counts a `void` completion.
unsafe extern "C" fn count_void(error: *mut kafka_common_Error_t, opaque: *mut c_void) {
    // SAFETY: Test code: the completion owns `error`; `opaque` is the counter the test keeps alive.
    unsafe {
        assert!(
            error.is_null(),
            "{}",
            CStr::from_ptr(kafka_common_Error_message(error)).to_string_lossy()
        );
        (*(opaque as *const AtomicUsize)).fetch_add(1, Ordering::SeqCst);
    }
}

/// A C `ConsumerGroupMetadata` handed to `send_offsets_to_transaction_cb`
/// is read on the calling thread, before the call returns: the producer never
/// calls it on one of its own threads, so after `_destroy` (which the gate
/// does not cover it for) none of its functions runs.
#[test]
fn a_c_group_metadata_is_called_only_on_the_calling_thread() {
    use crate::ffi::common::topic_partition::{kafka_common_TopicPartition_destroy, kafka_common_TopicPartition_new};
    use crate::ffi::consumer::consumer_group_metadata::{
        kafka_consumer_ConsumerGroupMetadata_destroy, kafka_consumer_ConsumerGroupMetadata_new,
    };
    use crate::ffi::consumer::offset_and_metadata::{
        kafka_consumer_OffsetAndMetadata_destroy, kafka_consumer_OffsetAndMetadata_new,
    };
    use crate::ffi::producer::{
        kafka_producer_Producer_begin_transaction, kafka_producer_Producer_init_transactions,
        kafka_producer_Producer_send_offsets_to_transaction_cb,
    };
    use crate::ffi::util::{kafka_Map_new, kafka_Map_put};

    let state = GroupMetadata {
        test_thread: std::thread::current().id(),
        calls: AtomicUsize::new(0),
        elsewhere: AtomicUsize::new(0),
    };
    let done = AtomicUsize::new(0);
    // SAFETY: Test code: `state` and `done` outlive the producer's runtime; every handle is
    // destroyed once.
    unsafe {
        let producer = mock(std::ptr::null_mut(), std::ptr::null_mut());
        let view = kafka_producer_MockProducer__as_Producer(producer);
        let stopped = crate::ffi::producer::client_ref(view, "view").runtime.own_threads_for_test();
        let mut err = std::ptr::null_mut();
        kafka_producer_Producer_init_transactions(view, std::ptr::null(), &raw mut err);
        assert!(err.is_null());
        kafka_producer_Producer_begin_transaction(view, std::ptr::null(), &raw mut err);
        assert!(err.is_null());
        let meta = kafka_consumer_ConsumerGroupMetadata_new(
            &state as *const GroupMetadata as *mut c_void,
            Some(group_id),
            Some(generation_id),
            Some(member_id),
            Some(group_instance_id),
        );
        let tp = kafka_common_TopicPartition_new(c"t".as_ptr(), 0);
        let oam = kafka_consumer_OffsetAndMetadata_new(1, &raw mut err);
        assert!(err.is_null());
        let offsets = kafka_Map_new();
        kafka_Map_put(offsets, tp as *mut c_void, oam as *mut c_void);
        kafka_producer_Producer_send_offsets_to_transaction_cb(
            view,
            offsets,
            meta,
            std::ptr::null(),
            Some(count_void),
            &done as *const AtomicUsize as *mut c_void,
        );
        let read = state.calls.load(Ordering::SeqCst);
        assert!(read >= 4, "every value was read during the call: {read}");
        let deadline = Instant::now() + Duration::from_secs(10);
        while done.load(Ordering::SeqCst) == 0 {
            assert!(Instant::now() < deadline, "the completion fired");
            kafka_producer_Producer__execute_callbacks(view);
            std::thread::sleep(Duration::from_millis(1));
        }
        kafka_producer_MockProducer_destroy_err(producer, &raw mut err);
        assert!(err.is_null());
        wait_stopped(stopped);
        assert_eq!(
            state.calls.load(Ordering::SeqCst),
            read,
            "nothing was called after the call returned"
        );
        assert_eq!(state.elsewhere.load(Ordering::SeqCst), 0, "nothing ran on a producer thread");
        kafka_Map_destroy(offsets);
        kafka_common_TopicPartition_destroy(tp);
        kafka_consumer_OffsetAndMetadata_destroy(oam);
        kafka_consumer_ConsumerGroupMetadata_destroy(meta);
    }
}

/// Which class a [`DestroyingCallback`] destroys.
#[derive(Clone, Copy)]
enum Class {
    Kafka,
    Mock,
}

/// A delivery callback that tries to destroy a producer from inside itself,
/// once, recording what the destroy reported, then reports to `view`.
struct DestroyingCallback {
    producer: AtomicUsize,
    /// The view of the producer that runs the callback, set by the send.
    view: AtomicUsize,
    class: Class,
    fired: AtomicUsize,
    /// The destroy's error message, empty for a destroy that went through.
    refusal: Mutex<Option<String>>,
}

impl DestroyingCallback {
    fn new(producer: usize, class: Class) -> Self {
        Self {
            producer: AtomicUsize::new(producer),
            view: AtomicUsize::new(0),
            class,
            fired: AtomicUsize::new(0),
            refusal: Mutex::new(None),
        }
    }

    fn refusal(&self) -> String {
        self.refusal.lock().unwrap().clone().expect("the callback tried the destroy")
    }
}

unsafe extern "C" fn destroying_completion(
    self_: *mut c_void,
    _metadata: *const crate::ffi::producer::record_metadata::kafka_producer_RecordMetadata_t,
    _error: *const kafka_common_Error_t,
    callback_id: i64,
) {
    // SAFETY: Test code: `self_` is the `DestroyingCallback` the test registered, alive until the
    // producer's runtime stopped; the destroy is tried once, here; the report goes to the live
    // view that runs the callback.
    unsafe {
        let state = &*(self_ as *const DestroyingCallback);
        state.fired.fetch_add(1, Ordering::SeqCst);
        let producer = state.producer.swap(0, Ordering::SeqCst);
        if producer != 0 {
            destroy_once(state, producer);
        }
        crate::ffi::producer::kafka_producer_Producer__set_callback_result(
            state.view.load(Ordering::SeqCst) as *const kafka_producer_Producer_t,
            callback_id,
            std::ptr::null_mut(),
            std::ptr::null_mut(),
        );
    }
}

/// Tries the destroy of `producer`, of `state`'s class, recording its error.
///
/// # Safety
///
/// Test code: `producer` is a live handle of that class.
unsafe fn destroy_once(state: &DestroyingCallback, producer: usize) {
    // SAFETY: Per this function's `# Safety`; the error is freed once.
    unsafe {
        let mut err = std::ptr::null_mut();
        match state.class {
            Class::Kafka => {
                kafka_producer_KafkaProducer_destroy_err(producer as *mut kafka_producer_KafkaProducer_t, &raw mut err)
            },
            Class::Mock => {
                kafka_producer_MockProducer_destroy_err(producer as *mut kafka_producer_MockProducer_t, &raw mut err)
            },
        }
        *state.refusal.lock().unwrap() = Some(refusal_of(err));
    }
}

/// Sends one record to `t` with the blocking `send_with_callback` and the
/// destroying callback of `state`; the send itself succeeds (a record whose
/// metadata wait fails gets a failed future, its callback queued).
///
/// # Safety
///
/// Test code: `view` is live and `state` outlives the producer's runtime.
unsafe fn blocking_send_destroying(view: *const kafka_producer_Producer_t, state: &DestroyingCallback) {
    // SAFETY: Per this function's `# Safety`; the future is destroyed once.
    unsafe { kafka_common_KafkaFuture_destroy(blocking_send_destroying_keeping_the_future(view, state)) }
}

/// [`blocking_send_destroying`], returning the record's future.
///
/// # Safety
///
/// As [`blocking_send_destroying`]; the caller destroys the future once.
unsafe fn blocking_send_destroying_keeping_the_future(
    view: *const kafka_producer_Producer_t,
    state: &DestroyingCallback,
) -> *mut kafka_common_KafkaFuture_t {
    state.view.store(view as usize, Ordering::SeqCst);
    let topic = CString::new("t").unwrap();
    let value = kafka_Bytes_t::from_slice(b"v");
    // SAFETY: Per this function's `# Safety`; the record is destroyed once, the future returned.
    unsafe {
        let record = kafka_producer_ProducerRecord_new(topic.as_ptr(), &value as *const kafka_Bytes_t as *const c_void);
        let callback = crate::ffi::producer::callback::kafka_producer_Callback_new_async(
            state as *const DestroyingCallback as *mut c_void,
            Some(destroying_completion),
        );
        let mut err = std::ptr::null_mut();
        let future = crate::ffi::producer::kafka_producer_Producer_send_with_callback(
            view,
            record,
            callback,
            std::ptr::null(),
            &raw mut err,
        );
        assert!(err.is_null(), "the send returned its future");
        kafka_producer_ProducerRecord_destroy(record);
        future
    }
}

/// Destroys `producer`, which must go through now that the call returned, and
/// waits for its runtime to stop.
///
/// # Safety
///
/// Test code: `producer` is a live handle of `class`, not used afterwards.
unsafe fn destroy_after_the_call(
    producer: usize,
    class: Class,
    stopped: std::sync::Weak<crate::ffi::common::RuntimeThreads>,
) {
    let mut err = std::ptr::null_mut();
    // SAFETY: Per this function's `# Safety`; `err` is a valid slot pointing at null.
    unsafe {
        match class {
            Class::Kafka => {
                kafka_producer_KafkaProducer_destroy_err(producer as *mut kafka_producer_KafkaProducer_t, &raw mut err)
            },
            Class::Mock => {
                kafka_producer_MockProducer_destroy_err(producer as *mut kafka_producer_MockProducer_t, &raw mut err)
            },
        }
        assert_eq!(refusal_of(err), "", "destroyed once the call returned");
    }
    wait_stopped(stopped);
}

/// A blocking call into a producer.
type BlockingCall = unsafe fn(*const kafka_producer_Producer_t, *mut *mut kafka_common_Error_t);

unsafe fn blocking_flush(view: *const kafka_producer_Producer_t, err: *mut *mut kafka_common_Error_t) {
    // SAFETY: Test code: `view` is live for the call and `err` a valid slot pointing at null.
    unsafe { crate::ffi::producer::kafka_producer_Producer_flush(view, std::ptr::null(), err) }
}

unsafe fn blocking_close(view: *const kafka_producer_Producer_t, err: *mut *mut kafka_common_Error_t) {
    // SAFETY: as `blocking_flush`.
    unsafe { crate::ffi::producer::kafka_producer_Producer_close(view, std::ptr::null(), err) }
}

unsafe fn blocking_close_with_timeout(view: *const kafka_producer_Producer_t, err: *mut *mut kafka_common_Error_t) {
    // SAFETY: as `blocking_flush`.
    unsafe { crate::ffi::producer::kafka_producer_Producer_close_with_timeout(view, 5_000, std::ptr::null(), err) }
}

/// A delivery callback that a `KafkaProducer`'s blocking `call` (the export
/// `name`) runs on the calling thread may not destroy the producer: the
/// destroy is refused, the call returns its own outcome with the handle still
/// valid, and the producer is destroyed once the call returned.
fn kafka_producer_destroy_refused_in_a_callback_of(call: BlockingCall, name: &str) {
    // SAFETY: Test code: the producer is destroyed once, after the call; `state` outlives its
    // runtime.
    unsafe {
        let producer = unreachable_producer();
        let view = kafka_producer_KafkaProducer__as_Producer(producer);
        let stopped = crate::ffi::producer::client_ref(view, "view").runtime.own_threads_for_test();
        let state = DestroyingCallback::new(producer as usize, Class::Kafka);
        // The record's metadata wait fails after `max.block.ms`: its callback is queued.
        blocking_send_destroying(view, &state);
        let mut err = std::ptr::null_mut();
        call(view, &raw mut err);
        assert_eq!(state.fired.load(Ordering::SeqCst), 1, "the call ran the callback");
        assert_eq!(state.refusal(), own_call_refusal("kafka_producer_KafkaProducer_destroy", name));
        assert_eq!(refusal_of(err), "", "the call returns its own outcome");
        destroy_after_the_call(producer as usize, Class::Kafka, stopped);
    }
}

#[test]
fn a_delivery_callback_run_by_a_blocking_flush_may_not_destroy_its_producer() {
    kafka_producer_destroy_refused_in_a_callback_of(blocking_flush, "kafka_producer_Producer_flush");
}

#[test]
fn a_delivery_callback_run_by_a_blocking_close_may_not_destroy_its_producer() {
    kafka_producer_destroy_refused_in_a_callback_of(blocking_close, "kafka_producer_Producer_close");
}

#[test]
fn a_delivery_callback_run_by_a_blocking_timed_close_may_not_destroy_its_producer() {
    kafka_producer_destroy_refused_in_a_callback_of(
        blocking_close_with_timeout,
        "kafka_producer_Producer_close_with_timeout",
    );
}

/// The same for a `MockProducer`'s blocking flush, which waits for the
/// report of the auto-completed record's callback, running it there.
#[test]
fn a_delivery_callback_run_by_a_mock_flush_may_not_destroy_its_producer() {
    // SAFETY: Test code: the mock is destroyed once, after the call; `state` outlives its runtime.
    unsafe {
        let producer = mock(std::ptr::null_mut(), std::ptr::null_mut());
        let view = kafka_producer_MockProducer__as_Producer(producer);
        let stopped = crate::ffi::producer::client_ref(view, "view").runtime.own_threads_for_test();
        let state = DestroyingCallback::new(producer as usize, Class::Mock);
        blocking_send_destroying(view, &state);
        let mut err = std::ptr::null_mut();
        blocking_flush(view, &raw mut err);
        assert_eq!(state.fired.load(Ordering::SeqCst), 1);
        assert_eq!(
            state.refusal(),
            own_call_refusal("kafka_producer_MockProducer_destroy", "kafka_producer_Producer_flush")
        );
        assert_eq!(refusal_of(err), "");
        destroy_after_the_call(producer as usize, Class::Mock, stopped);
    }
}

/// A callback run by `__execute_callbacks` may not destroy its producer
/// either: the drain is a call on the producer.
#[test]
fn a_delivery_callback_run_by_execute_callbacks_may_not_destroy_its_producer() {
    // SAFETY: Test code: the mock is destroyed once, after the drain; `state` outlives its runtime.
    unsafe {
        let producer = mock(std::ptr::null_mut(), std::ptr::null_mut());
        let view = kafka_producer_MockProducer__as_Producer(producer);
        let stopped = crate::ffi::producer::client_ref(view, "view").runtime.own_threads_for_test();
        let state = DestroyingCallback::new(producer as usize, Class::Mock);
        blocking_send_destroying(view, &state);
        assert_eq!(kafka_producer_Producer__execute_callbacks(view), 1);
        assert_eq!(state.fired.load(Ordering::SeqCst), 1);
        assert_eq!(
            state.refusal(),
            own_call_refusal(
                "kafka_producer_MockProducer_destroy",
                "kafka_producer_Producer__execute_callbacks"
            )
        );
        destroy_after_the_call(producer as usize, Class::Mock, stopped);
    }
}

/// A callback may destroy another client: only its own is refused.
#[test]
fn a_delivery_callback_may_destroy_another_producer() {
    // SAFETY: Test code: each mock is destroyed once, `other` by the callback; `state` outlives
    // both runtimes.
    unsafe {
        let producer = mock(std::ptr::null_mut(), std::ptr::null_mut());
        let view = kafka_producer_MockProducer__as_Producer(producer);
        let stopped = crate::ffi::producer::client_ref(view, "view").runtime.own_threads_for_test();
        let other = mock(std::ptr::null_mut(), std::ptr::null_mut());
        let other_stopped = crate::ffi::producer::client_ref(kafka_producer_MockProducer__as_Producer(other), "other")
            .runtime
            .own_threads_for_test();
        let state = DestroyingCallback::new(other as usize, Class::Mock);
        blocking_send_destroying(view, &state);
        assert_eq!(kafka_producer_Producer__execute_callbacks(view), 1);
        assert_eq!(state.refusal(), "", "the other producer was destroyed");
        wait_stopped(other_stopped);
        destroy_after_the_call(producer as usize, Class::Mock, stopped);
    }
}

/// A transaction's end waits for its records' callbacks, running them on the
/// calling thread: one of them may not destroy the producer either. The call
/// returns the transaction's outcome and the mock holds it as ended.
fn mock_transaction_end_destroy_refused_in_a_callback(committed: bool) {
    use crate::ffi::producer::mock_producer::mock_arc;
    use crate::ffi::producer::{
        kafka_producer_Producer_abort_transaction, kafka_producer_Producer_begin_transaction,
        kafka_producer_Producer_commit_transaction, kafka_producer_Producer_init_transactions,
    };
    // SAFETY: Test code: the mock is destroyed once, after the call; `state` outlives its runtime;
    // each `err` is a valid slot pointing at null.
    unsafe {
        let producer = mock(std::ptr::null_mut(), std::ptr::null_mut());
        let core = mock_arc(producer);
        let view = kafka_producer_MockProducer__as_Producer(producer);
        let stopped = crate::ffi::producer::client_ref(view, "view").runtime.own_threads_for_test();
        let mut err = std::ptr::null_mut();
        kafka_producer_Producer_init_transactions(view, std::ptr::null(), &raw mut err);
        assert!(err.is_null());
        kafka_producer_Producer_begin_transaction(view, std::ptr::null(), &raw mut err);
        assert!(err.is_null());
        let state = DestroyingCallback::new(producer as usize, Class::Mock);
        blocking_send_destroying(view, &state);
        let name = if committed {
            kafka_producer_Producer_commit_transaction(view, std::ptr::null(), &raw mut err);
            "kafka_producer_Producer_commit_transaction"
        } else {
            kafka_producer_Producer_abort_transaction(view, std::ptr::null(), &raw mut err);
            "kafka_producer_Producer_abort_transaction"
        };
        assert_eq!(state.fired.load(Ordering::SeqCst), 1);
        assert_eq!(state.refusal(), own_call_refusal("kafka_producer_MockProducer_destroy", name));
        assert_eq!(refusal_of(err), "", "the call returns the transaction's outcome ({committed})");
        assert_eq!(core.transaction_committed(), committed);
        assert_eq!(core.transaction_aborted(), !committed);
        assert_eq!(
            core.history().len(),
            usize::from(committed),
            "the committed record ({committed})"
        );
        drop(core);
        destroy_after_the_call(producer as usize, Class::Mock, stopped);
    }
}

#[test]
fn a_delivery_callback_run_by_a_blocking_commit_may_not_destroy_its_producer() {
    mock_transaction_end_destroy_refused_in_a_callback(true);
}

#[test]
fn a_delivery_callback_run_by_a_blocking_abort_may_not_destroy_its_producer() {
    mock_transaction_end_destroy_refused_in_a_callback(false);
}

/// A `KafkaProducer`'s blocking `commit_transaction` / `abort_transaction`
/// runs the delivery callbacks of the transaction's records after its EndTxn
/// completed; one of them may not destroy the producer: the destroy is
/// refused, the call returns the transaction's outcome, and the producer is
/// destroyed once the call returned.
fn kafka_transaction_end_destroy_refused_in_a_callback(committed: bool) {
    use crate::ffi::producer::cancellation_tests::{await_queued_report, outcome, transactional_producer};
    use crate::ffi::producer::{kafka_producer_Producer_abort_transaction, kafka_producer_Producer_commit_transaction};
    use crate::test_fake_broker::FakeBroker;
    let broker_runtime = tokio::runtime::Runtime::new().unwrap();
    let broker = broker_runtime.block_on(FakeBroker::start_transactional("fake-cluster", "t"));
    // SAFETY: Test code: the producer is destroyed once, after the call; `state` outlives its
    // runtime; `err` is a valid slot pointing at null.
    unsafe {
        let producer = transactional_producer(&broker);
        let view = kafka_producer_KafkaProducer__as_Producer(producer);
        let stopped = crate::ffi::producer::client_ref(view, "view").runtime.own_threads_for_test();
        let state = DestroyingCallback::new(producer as usize, Class::Kafka);
        blocking_send_destroying(view, &state);
        // The record is written and its callback queued before the transaction ends: the call's
        // wait runs it after the EndTxn completed.
        await_queued_report(view);
        let mut err = std::ptr::null_mut();
        let name = if committed {
            kafka_producer_Producer_commit_transaction(view, std::ptr::null(), &raw mut err);
            "kafka_producer_Producer_commit_transaction"
        } else {
            kafka_producer_Producer_abort_transaction(view, std::ptr::null(), &raw mut err);
            "kafka_producer_Producer_abort_transaction"
        };
        assert_eq!(state.fired.load(Ordering::SeqCst), 1, "the call ran the callback");
        assert_eq!(state.refusal(), own_call_refusal("kafka_producer_KafkaProducer_destroy", name));
        assert_eq!(outcome(err), None, "the call returns the transaction's outcome ({committed})");
        assert_eq!(broker.end_txns(), [committed], "the broker ended the transaction as asked");
        assert_eq!(broker.produced_records(), 1);
        destroy_after_the_call(producer as usize, Class::Kafka, stopped);
    }
    drop(broker);
}

#[test]
fn a_delivery_callback_run_by_a_kafka_producer_commit_may_not_destroy_it() {
    kafka_transaction_end_destroy_refused_in_a_callback(true);
}

#[test]
fn a_delivery_callback_run_by_a_kafka_producer_abort_may_not_destroy_it() {
    kafka_transaction_end_destroy_refused_in_a_callback(false);
}

/// A delivery callback that a blocking `kafka_common_KafkaFuture_get` of the
/// record's future runs on the calling thread may not destroy its producer:
/// no call on the producer is on the thread (the get's `self_` is the
/// future), so only the callback the queue runs refuses it. The callback
/// still reports, the get returns the record's outcome with the handle still
/// valid, and the producer is destroyed once the get returned.
fn destroy_refused_in_a_callback_run_by_a_get(class: Class) {
    use crate::ffi::kafka_future::kafka_common_KafkaFuture_get;
    // SAFETY: Test code: the producer is destroyed once, after the get; `state` outlives its
    // runtime; the future is destroyed once, after the get; `err` is a valid slot pointing at
    // null, its error freed once.
    unsafe {
        let (producer, view, export) = match class {
            Class::Kafka => {
                let producer = unreachable_producer();
                (
                    producer as usize,
                    kafka_producer_KafkaProducer__as_Producer(producer),
                    "kafka_producer_KafkaProducer_destroy",
                )
            },
            Class::Mock => {
                let producer = mock(std::ptr::null_mut(), std::ptr::null_mut());
                (
                    producer as usize,
                    kafka_producer_MockProducer__as_Producer(producer),
                    "kafka_producer_MockProducer_destroy",
                )
            },
        };
        let stopped = crate::ffi::producer::client_ref(view, "view").runtime.own_threads_for_test();
        let state = DestroyingCallback::new(producer, class);
        let future = blocking_send_destroying_keeping_the_future(view, &state);
        assert_eq!(state.fired.load(Ordering::SeqCst), 0, "the callback is queued");
        let mut err = std::ptr::null_mut();
        let value = kafka_common_KafkaFuture_get(future, std::ptr::null(), &raw mut err);
        assert_eq!(state.fired.load(Ordering::SeqCst), 1, "the get ran the callback");
        assert_eq!(state.refusal(), own_callback_refusal(export));
        match class {
            Class::Kafka => {
                assert!(value.is_null());
                assert_eq!(
                    crate::ffi::error_predicates::kafka_common_Error_is_timeout_error(err),
                    1,
                    "the record's metadata wait failed"
                );
                kafka_common_Error_destroy(err);
            },
            Class::Mock => {
                assert!(err.is_null(), "the record was written");
                assert!(!value.is_null(), "the get returns the record's metadata");
            },
        }
        kafka_common_KafkaFuture_destroy(future);
        destroy_after_the_call(producer, class, stopped);
    }
}

#[test]
fn a_delivery_callback_run_by_a_get_may_not_destroy_its_mock_producer() {
    destroy_refused_in_a_callback_run_by_a_get(Class::Mock);
}

#[test]
fn a_delivery_callback_run_by_a_get_may_not_destroy_its_kafka_producer() {
    destroy_refused_in_a_callback_run_by_a_get(Class::Kafka);
}
