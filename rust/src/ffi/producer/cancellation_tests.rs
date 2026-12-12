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

//! The producer's cancellation-token tests: a cancellation acts only at an
//! interrupt point, never while a C serializer or delivery callback runs, a
//! `MockProducer`'s commit or abort that went through reports success, a
//! `KafkaProducer`'s commit or abort cancelled before its callbacks reported
//! is interrupted and retryable, its close goes on after its interrupt point
//! and reports the interrupt, a `MockProducer`'s flush and close have none,
//! and each serializer method receives the token of the call that runs it
//! (see `ffi::cancellation_token`).

use std::ffi::{CString, c_void};
use std::sync::Mutex;
use std::sync::atomic::{AtomicBool, AtomicI32, AtomicPtr, Ordering};
use std::time::{Duration, Instant};

use super::*;
use crate::ffi::cancellation_token::{
    INTERRUPTED, kafka_CancellationToken_cancel, kafka_CancellationToken_destroy, kafka_CancellationToken_new,
    kafka_CancellationToken_t,
};
use crate::ffi::common::serialization::serializer::{
    kafka_common_serialization_Serializer__set_callback_result, kafka_common_serialization_Serializer_new_async,
    kafka_common_serialization_Serializer_t,
};
use crate::ffi::common::{kafka_common_Error_destroy, kafka_common_Error_message};
use crate::ffi::error_predicates::{
    kafka_common_Error_is_interrupt_error, kafka_common_Error_is_local_illegal_state_error,
};
use crate::ffi::kafka_future::{
    kafka_common_KafkaFuture_destroy, kafka_common_KafkaFuture_get_cb, kafka_common_KafkaFuture_t,
};
use crate::ffi::producer::callback::kafka_producer_Callback_new_async;
use crate::ffi::producer::mock_producer::{
    kafka_producer_MockProducer__as_Producer, kafka_producer_MockProducer_closed, kafka_producer_MockProducer_destroy,
    kafka_producer_MockProducer_history, kafka_producer_MockProducer_t,
    kafka_producer_MockProducer_transaction_aborted, kafka_producer_MockProducer_transaction_committed,
    kafka_producer_MockProducer_with_auto_complete, kafka_producer_MockProducer_with_options,
    kafka_producer_MockProducerOptions_destroy, kafka_producer_MockProducerOptionsBuilder_build,
    kafka_producer_MockProducerOptionsBuilder_destroy, kafka_producer_MockProducerOptionsBuilder_new,
    kafka_producer_MockProducerOptionsBuilder_set_auto_complete,
    kafka_producer_MockProducerOptionsBuilder_set_key_serializer,
    kafka_producer_MockProducerOptionsBuilder_set_value_serializer,
};
use crate::ffi::producer::producer_record::{
    kafka_producer_ProducerRecord_destroy, kafka_producer_ProducerRecord_new, kafka_producer_ProducerRecord_with_key,
    producer_record_ref,
};
use crate::ffi::producer::record_metadata::kafka_producer_RecordMetadata_t;
use crate::ffi::util::{c_str_to_string, kafka_Bytes_t, kafka_List_destroy, kafka_List_size};

/// The outcomes a completion records ([`outcome`]).
type Seen = Mutex<Vec<Option<(i8, i8, String)>>>;

/// How long the C implementations below take to report.
const REPORT_AFTER: Duration = Duration::from_millis(400);
/// When the tests cancel, well before the report.
const CANCEL_AFTER: Duration = Duration::from_millis(50);

/// The outcome of an owned error, which it frees: `(is_interrupt_error,
/// is_local_illegal_state_error, message)`, or `None` for no error.
///
/// # Safety
///
/// `error` must be null or an owned error handle.
pub(super) unsafe fn outcome(error: *mut kafka_common_Error_t) -> Option<(i8, i8, String)> {
    if error.is_null() {
        return None;
    }
    // SAFETY: Per this function's `# Safety`, `error` is an owned error handle, freed once here.
    unsafe {
        let classified = (
            kafka_common_Error_is_interrupt_error(error),
            kafka_common_Error_is_local_illegal_state_error(error),
            c_str_to_string(kafka_common_Error_message(error)),
        );
        kafka_common_Error_destroy(error);
        Some(classified)
    }
}

/// Cancels `token` after `after`, from another thread.
fn cancel_after(token: *mut kafka_CancellationToken_t, after: Duration) -> std::thread::JoinHandle<()> {
    let token = SendPtr(token.cast());
    std::thread::spawn(move || {
        let token = token;
        std::thread::sleep(after);
        // SAFETY: Test code: the token outlives this thread, joined before it is destroyed.
        unsafe { kafka_CancellationToken_cancel(token.get() as *const _) };
    })
}

/// An asynchronous C serializer reporting [`REPORT_AFTER`] after each call,
/// from a thread of its own, after reading the value it was handed.
#[derive(Default)]
struct LateSerializer {
    handle: AtomicPtr<kafka_common_serialization_Serializer_t>,
    calls: AtomicI32,
    /// Set by the test once the call that handed the value over returned.
    released: AtomicBool,
    read_after_release: AtomicBool,
    reported: AtomicBool,
}

unsafe extern "C" fn serialize_late(
    self_: *mut c_void,
    _topic: *const c_char,
    _data: *const c_void,
    _cancellation_token: *const crate::ffi::cancellation_token::kafka_CancellationToken_t,
    id: i64,
) {
    // SAFETY: `self_` is the test's `LateSerializer`, alive until every call reported.
    let serializer = unsafe { &*(self_ as *const LateSerializer) };
    serializer.calls.fetch_add(1, Ordering::SeqCst);
    let state = SendPtr(self_);
    std::thread::spawn(move || {
        let state = state;
        std::thread::sleep(REPORT_AFTER);
        // SAFETY: as above.
        let serializer = unsafe { &*(state.get() as *const LateSerializer) };
        // The serializer reads the caller's value until it reports, as its contract allows.
        if serializer.released.load(Ordering::SeqCst) {
            serializer.read_after_release.store(true, Ordering::SeqCst);
        }
        static BYTES: [u8; 3] = [1, 2, 3];
        let mut output = kafka_Bytes_t { data: BYTES.as_ptr(), len: 3 };
        serializer.reported.store(true, Ordering::SeqCst);
        // SAFETY: the handle is the one the producer consumed, live while the producer is, and `id`
        // the pending call's; `output` is valid for the call.
        unsafe {
            kafka_common_serialization_Serializer__set_callback_result(
                serializer.handle.load(Ordering::SeqCst),
                id,
                (&raw mut output).cast(),
                std::ptr::null_mut(),
            )
        };
    });
}

impl LateSerializer {
    /// A new handle on this implementation, consumed by the producer.
    fn new_handle(&self) -> *mut kafka_common_serialization_Serializer_t {
        let handle = kafka_common_serialization_Serializer_new_async(
            self as *const Self as *mut c_void,
            Some(serialize_late),
            None,
            None,
            None,
        );
        self.handle.store(handle, Ordering::SeqCst);
        handle
    }
}

/// An auto-completing mock whose value serializer is `serializer`, and whose
/// key serializer is `key`, when set.
///
/// # Safety
///
/// `serializer` and `key` must outlive the mock and every call it starts.
unsafe fn mock_with_serializer(
    serializer: &LateSerializer,
    key: Option<&LateSerializer>,
) -> *mut kafka_producer_MockProducer_t {
    // SAFETY: Per this function's `# Safety`; every handle is live until destroyed here, the
    // serializer handles being consumed by the builder.
    unsafe {
        let builder = kafka_producer_MockProducerOptionsBuilder_new();
        kafka_producer_MockProducerOptionsBuilder_set_auto_complete(builder, 1);
        if let Some(key) = key {
            kafka_producer_MockProducerOptionsBuilder_set_key_serializer(builder, key.new_handle());
        }
        kafka_producer_MockProducerOptionsBuilder_set_value_serializer(builder, serializer.new_handle());
        let mut err = std::ptr::null_mut();
        let options = kafka_producer_MockProducerOptionsBuilder_build(builder, &raw mut err);
        assert!(err.is_null());
        let mock = kafka_producer_MockProducer_with_options(options);
        kafka_producer_MockProducerOptions_destroy(options);
        kafka_producer_MockProducerOptionsBuilder_destroy(builder);
        mock
    }
}

/// A `send_cb` completion: frees the future and records the outcome.
unsafe extern "C" fn record_send(
    value: *mut kafka_common_KafkaFuture_t,
    error: *mut kafka_common_Error_t,
    opaque: *mut c_void,
) {
    // SAFETY: the completion owns `value` and `error`; `opaque` is the test's slot.
    unsafe {
        if !value.is_null() {
            kafka_common_KafkaFuture_destroy(value);
        }
        (*(opaque as *const Seen)).lock().unwrap().push(outcome(error));
    }
}

/// A `void` completion recording the outcome.
unsafe extern "C" fn record_void(error: *mut kafka_common_Error_t, opaque: *mut c_void) {
    // SAFETY: the completion owns `error`; `opaque` is the test's slot.
    unsafe { (*(opaque as *const Seen)).lock().unwrap().push(outcome(error)) };
}

/// Pumps `view`'s callbacks until `seen` holds `n` outcomes, or 10 s passed.
///
/// # Safety
///
/// `view` must be a live producer view.
unsafe fn pump_until(view: *const kafka_producer_Producer_t, seen: &Seen, n: usize) {
    let deadline = Instant::now() + Duration::from_secs(10);
    while seen.lock().unwrap().len() < n && Instant::now() < deadline {
        // SAFETY: Per this function's `# Safety`.
        unsafe { kafka_producer_Producer__execute_callbacks(view) };
        std::thread::sleep(Duration::from_millis(5));
    }
}

/// A blocking `send` cancelled while its C serializer has not reported is not
/// interrupted by it: the serializer finishes and reports, so the value the
/// application frees once `send` returned is never read afterwards, and the
/// mock, which has no interrupt point, takes the record.
#[test]
fn a_cancelled_send_waits_for_its_pending_serializer() {
    let serializer = LateSerializer::default();
    let topic = CString::new("t").unwrap();
    let value = 7_i32;
    // SAFETY: Test code: every handle is live until destroyed below; `serializer` and `value`
    // outlive every call.
    unsafe {
        let mock = mock_with_serializer(&serializer, None);
        let view = kafka_producer_MockProducer__as_Producer(mock);
        let record = kafka_producer_ProducerRecord_new(topic.as_ptr(), (&raw const value).cast());
        let token = kafka_CancellationToken_new();
        let canceller = cancel_after(token, CANCEL_AFTER);
        let mut err = std::ptr::null_mut();
        let future = kafka_producer_Producer_send(view, record, token, &raw mut err);
        serializer.released.store(true, Ordering::SeqCst);
        assert!(
            serializer.reported.load(Ordering::SeqCst),
            "send returned before the serializer reported"
        );
        canceller.join().unwrap();
        assert_eq!(
            outcome(std::mem::replace(&mut err, std::ptr::null_mut())),
            None,
            "the record was handed over once the serializer reported"
        );
        kafka_common_KafkaFuture_destroy(future);
        std::thread::sleep(REPORT_AFTER);
        assert!(!serializer.read_after_release.load(Ordering::SeqCst));
        let history = kafka_producer_MockProducer_history(mock);
        assert_eq!(kafka_List_size(history), 1);
        kafka_List_destroy(history);
        kafka_CancellationToken_destroy(token);
        kafka_producer_ProducerRecord_destroy(record);
        kafka_producer_MockProducer_destroy(mock);
    }
}

/// A `send_cb` cancelled while its key's C serializer runs goes on, as Java's
/// `doSend` runs its serializers and stops only at its next interrupt point:
/// the value serializer runs too and the mock, which has none, takes the record.
#[test]
fn a_send_cb_cancelled_during_its_serializer_goes_on() {
    let (key_serializer, serializer) = (LateSerializer::default(), LateSerializer::default());
    let topic = CString::new("t").unwrap();
    let (key, value) = (1_i32, 2_i32);
    let seen = Mutex::new(Vec::new());
    // SAFETY: Test code: every handle is live until destroyed below; `serializer`, `key`, `value`
    // and `seen` outlive every call.
    unsafe {
        let mock = mock_with_serializer(&serializer, Some(&key_serializer));
        let view = kafka_producer_MockProducer__as_Producer(mock);
        let record =
            kafka_producer_ProducerRecord_with_key(topic.as_ptr(), (&raw const key).cast(), (&raw const value).cast());
        let token = kafka_CancellationToken_new();
        let canceller = cancel_after(token, CANCEL_AFTER);
        kafka_producer_Producer_send_cb(view, record, token, Some(record_send), (&raw const seen) as *mut c_void);
        pump_until(view, &seen, 1);
        let reported = key_serializer.reported.load(Ordering::SeqCst);
        key_serializer.released.store(true, Ordering::SeqCst);
        canceller.join().unwrap();
        assert!(reported, "the completion fired before the key's serializer reported");
        assert_eq!(*seen.lock().unwrap(), [None], "no interrupt point was reached");
        assert_eq!(key_serializer.calls.load(Ordering::SeqCst), 1);
        assert_eq!(serializer.calls.load(Ordering::SeqCst), 1, "the value's serializer ran too");
        let history = kafka_producer_MockProducer_history(mock);
        assert_eq!(kafka_List_size(history), 1);
        kafka_List_destroy(history);
        kafka_CancellationToken_destroy(token);
        kafka_producer_ProducerRecord_destroy(record);
        kafka_producer_MockProducer_destroy(mock);
        assert!(!key_serializer.read_after_release.load(Ordering::SeqCst));
    }
}

/// A queued `send_cb` whose token is cancelled before its turn is sent all the
/// same, as a Java `send` on an interrupted thread that never waits.
#[test]
fn a_queued_send_cancelled_before_its_turn_is_sent() {
    let serializer = LateSerializer::default();
    let topic = CString::new("t").unwrap();
    let value = 7_i32;
    let seen = Mutex::new(Vec::new());
    // SAFETY: Test code: every handle is live until destroyed below; `serializer`, `value` and
    // `seen` outlive every call, and the gate guard is dropped before the mock is destroyed.
    unsafe {
        let mock = mock_with_serializer(&serializer, None);
        let view = kafka_producer_MockProducer__as_Producer(mock);
        let client = client_ref(view, "view");
        let record = kafka_producer_ProducerRecord_new(topic.as_ptr(), (&raw const value).cast());
        let token = kafka_CancellationToken_new();
        let gate = client.submission_gate.try_lock().expect("the gate is free");
        kafka_producer_Producer_send_cb(view, record, token, Some(record_send), (&raw const seen) as *mut c_void);
        kafka_CancellationToken_cancel(token);
        drop(gate);
        pump_until(view, &seen, 1);
        serializer.released.store(true, Ordering::SeqCst);
        assert_eq!(*seen.lock().unwrap(), [None]);
        assert_eq!(serializer.calls.load(Ordering::SeqCst), 1, "the serializer was invoked");
        kafka_CancellationToken_destroy(token);
        kafka_producer_ProducerRecord_destroy(record);
        kafka_producer_MockProducer_destroy(mock);
    }
}

/// A delivery callback reporting [`REPORT_AFTER`] after it is invoked.
unsafe extern "C" fn complete_late(
    self_: *mut c_void,
    _metadata: *const kafka_producer_RecordMetadata_t,
    _error: *const kafka_common_Error_t,
    callback_id: i64,
) {
    let producer = SendPtr(self_);
    std::thread::spawn(move || {
        let producer = producer;
        std::thread::sleep(REPORT_AFTER);
        // SAFETY: `self_` is the producer view, live until the test destroys it after the report.
        unsafe {
            kafka_producer_Producer__set_callback_result(
                producer.get() as *const kafka_producer_Producer_t,
                callback_id,
                std::ptr::null_mut(),
                std::ptr::null_mut(),
            )
        };
    });
}

/// Sends a record on `view` whose delivery callback reports late.
///
/// # Safety
///
/// `view` must be a live producer view, `record` a live record.
unsafe fn send_reporting_late(view: *const kafka_producer_Producer_t, record: *const kafka_producer_ProducerRecord_t) {
    // SAFETY: Per this function's `# Safety`; the callback handle is consumed by the send.
    unsafe {
        let callback = kafka_producer_Callback_new_async(view as *mut c_void, Some(complete_late));
        let mut err = std::ptr::null_mut();
        let future = kafka_producer_Producer_send_with_callback(view, record, callback, std::ptr::null(), &raw mut err);
        assert_eq!(outcome(std::mem::replace(&mut err, std::ptr::null_mut())), None);
        kafka_common_KafkaFuture_destroy(future);
    }
}

/// A `MockProducer`'s transaction-ending call cancelled after its operation
/// went through, while it waits for the delivery callbacks' reports, reports
/// success, and a retry fails as Java's does once no transaction is open: the
/// mock's commit and abort have no interrupt point. `commit` selects the call.
fn a_cancel_after_the_ack_reports_success(commit: bool) {
    let topic = CString::new("t").unwrap();
    let value = 7_i32;
    // SAFETY: Test code: every handle is live until destroyed below; `value` outlives every call.
    unsafe {
        let mock = kafka_producer_MockProducer_with_auto_complete(1);
        let view = kafka_producer_MockProducer__as_Producer(mock);
        let mut err = std::ptr::null_mut();
        kafka_producer_Producer_init_transactions(view, std::ptr::null(), &raw mut err);
        assert_eq!(outcome(std::mem::replace(&mut err, std::ptr::null_mut())), None);
        kafka_producer_Producer_begin_transaction(view, std::ptr::null(), &raw mut err);
        assert_eq!(outcome(std::mem::replace(&mut err, std::ptr::null_mut())), None);
        let record = kafka_producer_ProducerRecord_new(topic.as_ptr(), (&raw const value).cast());
        send_reporting_late(view, record);
        let end = if commit {
            kafka_producer_Producer_commit_transaction
        } else {
            kafka_producer_Producer_abort_transaction
        };

        let token = kafka_CancellationToken_new();
        let canceller = cancel_after(token, CANCEL_AFTER);
        let started = Instant::now();
        end(view, token, &raw mut err);
        canceller.join().unwrap();
        assert_eq!(
            outcome(std::mem::replace(&mut err, std::ptr::null_mut())),
            None,
            "the transaction ended, so the call reports success"
        );
        assert!(
            started.elapsed() >= REPORT_AFTER - CANCEL_AFTER,
            "it waited for the delivery callback"
        );
        if commit {
            assert_eq!(kafka_producer_MockProducer_transaction_committed(mock), 1);
        } else {
            assert_eq!(kafka_producer_MockProducer_transaction_aborted(mock), 1);
        }
        end(view, std::ptr::null(), &raw mut err);
        assert_eq!(
            outcome(std::mem::replace(&mut err, std::ptr::null_mut())).map(|(_, _, message)| message),
            Some("There is no open transaction.".to_string())
        );

        kafka_CancellationToken_destroy(token);
        kafka_producer_ProducerRecord_destroy(record);
        kafka_producer_MockProducer_destroy(mock);
    }
}

#[test]
fn a_commit_cancelled_after_the_ack_reports_success() {
    a_cancel_after_the_ack_reports_success(true);
}

#[test]
fn an_abort_cancelled_after_the_ack_reports_success() {
    a_cancel_after_the_ack_reports_success(false);
}

/// A `MockProducer`'s `flush` cancelled while its delivery callbacks report
/// succeeds: `MockProducer#flush` runs them inline, with no interrupt point.
/// The `_cb` twin's completion carries the same outcome, once.
#[test]
fn a_mock_flush_cancelled_while_its_callbacks_report_succeeds() {
    let topic = CString::new("t").unwrap();
    let value = 7_i32;
    for blocking in [true, false] {
        let seen = Mutex::new(Vec::new());
        // SAFETY: Test code: every handle is live until destroyed below; `value` and `seen`
        // outlive every call.
        unsafe {
            let mock = kafka_producer_MockProducer_with_auto_complete(1);
            let view = kafka_producer_MockProducer__as_Producer(mock);
            let record = kafka_producer_ProducerRecord_new(topic.as_ptr(), (&raw const value).cast());
            send_reporting_late(view, record);
            let token = kafka_CancellationToken_new();
            let canceller = cancel_after(token, CANCEL_AFTER);
            let started = Instant::now();
            run_flush(view, token, blocking, &seen);
            canceller.join().unwrap();
            assert!(
                started.elapsed() >= REPORT_AFTER - CANCEL_AFTER,
                "the flush waited for the callback ({blocking})"
            );
            assert_eq!(*seen.lock().unwrap(), [None], "{blocking}");
            kafka_producer_Producer__execute_callbacks(view);
            assert_eq!(seen.lock().unwrap().len(), 1, "exactly once");
            kafka_CancellationToken_destroy(token);
            kafka_producer_ProducerRecord_destroy(record);
            kafka_producer_MockProducer_destroy(mock);
        }
    }
}

/// Runs a `flush` (`blocking`) or `flush_cb` on `view` with `token`, its
/// outcome pushed to `seen`.
///
/// # Safety
///
/// `view` must be a live producer view, `token` a live token.
unsafe fn run_flush(
    view: *const kafka_producer_Producer_t,
    token: *const kafka_CancellationToken_t,
    blocking: bool,
    seen: &Seen,
) {
    // SAFETY: Per this function's `# Safety`; `seen` outlives the completion, awaited here.
    unsafe {
        if blocking {
            let mut err = std::ptr::null_mut();
            kafka_producer_Producer_flush(view, token, &raw mut err);
            seen.lock().unwrap().push(outcome(err));
        } else {
            kafka_producer_Producer_flush_cb(view, token, Some(record_void), (seen as *const Seen) as *mut c_void);
            pump_until(view, seen, 1);
        }
    }
}

/// Runs a `close` (`blocking`) or `close_cb` on `view` with `token`, its
/// outcome pushed to `seen`.
///
/// # Safety
///
/// `view` must be a live producer view, `token` a live token.
unsafe fn run_close(
    view: *const kafka_producer_Producer_t,
    token: *const kafka_CancellationToken_t,
    blocking: bool,
    seen: &Seen,
) {
    // SAFETY: Per this function's `# Safety`; `seen` outlives the completion, awaited here.
    unsafe {
        if blocking {
            let mut err = std::ptr::null_mut();
            kafka_producer_Producer_close(view, token, &raw mut err);
            seen.lock().unwrap().push(outcome(err));
        } else {
            kafka_producer_Producer_close_cb(view, token, Some(record_void), (seen as *const Seen) as *mut c_void);
            pump_until(view, seen, 1);
        }
    }
}

/// The producer view and the token a [`cancel_then_report_late`] delivery
/// callback acts on.
struct CancelThenReport {
    view: *const kafka_producer_Producer_t,
    token: *const kafka_CancellationToken_t,
}

/// A delivery callback that cancels its token at once, so while the call that
/// runs it waits for its report, and reports [`REPORT_AFTER`] later.
unsafe extern "C" fn cancel_then_report_late(
    self_: *mut c_void,
    _metadata: *const kafka_producer_RecordMetadata_t,
    _error: *const kafka_common_Error_t,
    callback_id: i64,
) {
    // SAFETY: `self_` is the test's `CancelThenReport`, alive until the report; its token and view
    // are live until the test destroys them after the report.
    let (view, token) = unsafe {
        let target = &*(self_ as *const CancelThenReport);
        (target.view, target.token)
    };
    // SAFETY: As above.
    unsafe { kafka_CancellationToken_cancel(token) };
    let view = SendPtr(view as *mut c_void);
    std::thread::spawn(move || {
        let view = view;
        std::thread::sleep(REPORT_AFTER);
        // SAFETY: As above.
        unsafe {
            kafka_producer_Producer__set_callback_result(
                view.get() as *const kafka_producer_Producer_t,
                callback_id,
                std::ptr::null_mut(),
                std::ptr::null_mut(),
            )
        };
    });
}

/// Sends a record on `view` whose delivery callback cancels `target.token`
/// and reports late ([`cancel_then_report_late`]).
///
/// # Safety
///
/// `view` must be a live producer view, `record` a live record, and `target`
/// outlive the callback's report.
unsafe fn send_cancelling(
    view: *const kafka_producer_Producer_t,
    record: *const kafka_producer_ProducerRecord_t,
    target: &CancelThenReport,
) {
    // SAFETY: Per this function's `# Safety`; the callback handle is consumed by the send.
    unsafe {
        let callback = kafka_producer_Callback_new_async(
            (target as *const CancelThenReport) as *mut c_void,
            Some(cancel_then_report_late),
        );
        let mut err = std::ptr::null_mut();
        let future = kafka_producer_Producer_send_with_callback(view, record, callback, std::ptr::null(), &raw mut err);
        assert_eq!(outcome(std::mem::replace(&mut err, std::ptr::null_mut())), None);
        kafka_common_KafkaFuture_destroy(future);
    }
}

/// [`send_cancelling`] through `send_with_callback_cb`, its completion's
/// outcome pushed to `sent`.
///
/// # Safety
///
/// As [`send_cancelling`]; `sent` outlives the completion.
unsafe fn send_cb_cancelling(
    view: *const kafka_producer_Producer_t,
    record: *const kafka_producer_ProducerRecord_t,
    target: &CancelThenReport,
    sent: &Seen,
) {
    // SAFETY: Per this function's `# Safety`; the callback handle is consumed by the send.
    unsafe {
        let callback = kafka_producer_Callback_new_async(
            (target as *const CancelThenReport) as *mut c_void,
            Some(cancel_then_report_late),
        );
        kafka_producer_Producer_send_with_callback_cb(
            view,
            record,
            callback,
            std::ptr::null(),
            Some(record_send),
            (sent as *const Seen) as *mut c_void,
        );
    }
}

/// A `KafkaProducer` bootstrapping from `bootstrap`, its metadata wait
/// bounded at 100 ms, non-idempotent (the fake broker answers no
/// `InitProducerId`).
///
/// # Safety
///
/// Test code: the caller destroys the returned handle.
unsafe fn kafka_producer_at(
    bootstrap: &str,
) -> *mut crate::ffi::producer::kafka_producer::kafka_producer_KafkaProducer_t {
    // SAFETY: Test code: the caller destroys the handle.
    unsafe { kafka_producer_with(bootstrap, &[], std::ptr::null_mut()) }
}

/// A [`kafka_producer_at`] with the configuration `extra` added and the value
/// serializer `value_serializer` (`NULL` for the built-in one, consumed
/// otherwise).
///
/// # Safety
///
/// Test code: the caller destroys the returned handle; `value_serializer` is
/// null or a live handle.
unsafe fn kafka_producer_with(
    bootstrap: &str,
    extra: &[(&str, &str)],
    value_serializer: *mut kafka_common_serialization_Serializer_t,
) -> *mut crate::ffi::producer::kafka_producer::kafka_producer_KafkaProducer_t {
    use crate::ffi::producer::kafka_producer::kafka_producer_KafkaProducer_new;
    use crate::ffi::producer::producer_config::{
        kafka_producer_ProducerConfig_destroy, kafka_producer_ProducerConfig_new,
    };
    use crate::ffi::util::{box_string_map, kafka_Map_destroy};
    // SAFETY: Test code: every handle is live until destroyed below.
    unsafe {
        // A key of `extra` replaces the default of the same name.
        let props = box_string_map(
            [
                ("bootstrap.servers", bootstrap),
                ("max.block.ms", "100"),
                ("enable.idempotence", "false"),
            ]
            .into_iter()
            .filter(|(key, _)| extra.iter().all(|(extra_key, _)| extra_key != key))
            .chain(extra.iter().copied()),
        );
        let mut err = std::ptr::null_mut();
        let config = kafka_producer_ProducerConfig_new(props, &raw mut err);
        assert!(err.is_null());
        kafka_Map_destroy(props);
        let producer = kafka_producer_KafkaProducer_new(config, std::ptr::null_mut(), value_serializer, &raw mut err);
        assert!(err.is_null(), "{:?}", outcome(err));
        kafka_producer_ProducerConfig_destroy(config);
        producer
    }
}

/// A `KafkaProducer` that cannot reach its broker, its metadata wait bounded
/// at 100 ms, so a `send` fails at once through its delivery callback.
///
/// # Safety
///
/// Test code: the caller destroys the returned handle.
unsafe fn unreachable_kafka_producer() -> *mut crate::ffi::producer::kafka_producer::kafka_producer_KafkaProducer_t {
    // SAFETY: Test code: the caller destroys the handle.
    unsafe { kafka_producer_at("127.0.0.1:1") }
}

/// Waits until a delivery callback of `view` was queued and awaits its
/// report: its record completed.
pub(super) fn await_queued_report(view: *const kafka_producer_Producer_t) {
    // SAFETY: Test code: `view` is a live view for the call.
    let results = &unsafe { client_ref(view, "view") }.results;
    let started = Instant::now();
    while results.reported_before_in(results.mark(), Scope::All) {
        assert!(started.elapsed() < Duration::from_secs(10), "the record completed");
        std::thread::sleep(Duration::from_millis(5));
    }
}

/// Waits until every delivery callback of `view` registered so far was
/// reported and accepted: a report the registry did not take would leave its
/// callback pending.
fn await_all_reported(view: *const kafka_producer_Producer_t) {
    // SAFETY: Test code: `view` is a live view for the call.
    let results = &unsafe { client_ref(view, "view") }.results;
    let mark = results.mark();
    let started = Instant::now();
    while !results.reported_before_in(mark, Scope::All) {
        assert!(started.elapsed() < Duration::from_secs(10), "the report was accepted");
        std::thread::sleep(Duration::from_millis(5));
    }
}

/// A `KafkaProducer`'s `flush` cancelled while a batch's delivery callback
/// has not reported fails at once with Java's "Flush interrupted.": Java runs
/// it on the I/O thread before the batch's `ProduceRequestResult` completes,
/// so inside the flush's interrupt point, and its `latch.await()` throws while
/// the callback still runs. The callback's later report is accepted. The `_cb`
/// twin's completion carries the same error, once.
#[test]
fn a_kafka_producer_flush_cancelled_while_a_batch_callback_reports_is_interrupted() {
    use crate::ffi::producer::kafka_producer::{
        kafka_producer_KafkaProducer__as_Producer, kafka_producer_KafkaProducer_destroy,
    };
    use crate::test_fake_broker::FakeBroker;
    // The fake broker runs on a runtime of its own.
    let broker_runtime = tokio::runtime::Runtime::new().unwrap();
    let broker = broker_runtime.block_on(FakeBroker::start_acknowledging_produce("fake-cluster", "t"));
    let topic = CString::new("t").unwrap();
    let value = kafka_Bytes_t::from_slice(b"v");
    for blocking in [true, false] {
        let seen = Mutex::new(Vec::new());
        // SAFETY: Test code: every handle is live until destroyed below; `value` and `seen`
        // outlive every call.
        unsafe {
            let producer = kafka_producer_at(&broker.bootstrap());
            let view = kafka_producer_KafkaProducer__as_Producer(producer);
            let record = kafka_producer_ProducerRecord_new(topic.as_ptr(), (&raw const value).cast());
            let token = kafka_CancellationToken_new();
            let target = CancelThenReport { view, token };
            send_cancelling(view, record, &target);
            // The batch completed: its callback is queued, to run inside the flush.
            await_queued_report(view);
            let started = Instant::now();
            run_flush(view, token, blocking, &seen);
            assert!(
                started.elapsed() < REPORT_AFTER,
                "the flush returned before the callback reported ({blocking})"
            );
            assert_eq!(
                *seen.lock().unwrap(),
                [Some((1, 0, "Flush interrupted.".to_string()))],
                "{blocking}"
            );
            await_all_reported(view);
            assert!(started.elapsed() >= REPORT_AFTER, "the report came after the flush returned");
            kafka_producer_Producer__execute_callbacks(view);
            assert_eq!(seen.lock().unwrap().len(), 1, "exactly once");
            // With nothing left to report, a cancelled flush has no wait to stop.
            let token2 = kafka_CancellationToken_new();
            let mut err = std::ptr::null_mut();
            kafka_producer_Producer_flush(view, token2, &raw mut err);
            assert_eq!(outcome(err), None);
            kafka_CancellationToken_destroy(token2);
            kafka_CancellationToken_destroy(token);
            kafka_producer_ProducerRecord_destroy(record);
            kafka_producer_KafkaProducer_destroy(producer);
        }
    }
    drop(broker);
}

/// A `KafkaProducer`'s `flush` cancelled while it waits for the report of a
/// record that failed inside `send` (on metadata) succeeds, as Java's: Java
/// ran that callback inside `send`, and with no batch incomplete its flush
/// meets no interrupt point. It still returns after the report.
#[test]
fn a_kafka_producer_flush_cancelled_while_a_failed_send_reports_succeeds() {
    use crate::ffi::producer::kafka_producer::{
        kafka_producer_KafkaProducer__as_Producer, kafka_producer_KafkaProducer_destroy,
    };
    let topic = CString::new("t").unwrap();
    let value = kafka_Bytes_t::from_slice(b"v");
    for blocking in [true, false] {
        let seen = Mutex::new(Vec::new());
        // SAFETY: Test code: every handle is live until destroyed below; `value` and `seen`
        // outlive every call.
        unsafe {
            let producer = unreachable_kafka_producer();
            let view = kafka_producer_KafkaProducer__as_Producer(producer);
            let record = kafka_producer_ProducerRecord_new(topic.as_ptr(), (&raw const value).cast());
            let token = kafka_CancellationToken_new();
            let target = CancelThenReport { view, token };
            send_cancelling(view, record, &target);
            let started = Instant::now();
            run_flush(view, token, blocking, &seen);
            assert!(
                started.elapsed() >= REPORT_AFTER,
                "the flush waited for the callback ({blocking})"
            );
            assert_eq!(*seen.lock().unwrap(), [None], "{blocking}");
            kafka_producer_Producer__execute_callbacks(view);
            assert_eq!(seen.lock().unwrap().len(), 1, "exactly once");
            kafka_CancellationToken_destroy(token);
            kafka_producer_ProducerRecord_destroy(record);
            kafka_producer_KafkaProducer_destroy(producer);
        }
    }
}

/// A C value serializer handing back, at once, the bytes of the `kafka_Bytes_t`
/// it is given, so a test picks a record's serialized size.
#[derive(Default)]
struct EchoSerializer {
    handle: AtomicPtr<kafka_common_serialization_Serializer_t>,
}

impl EchoSerializer {
    /// A new handle on this implementation, consumed by the producer.
    fn new_handle(&self) -> *mut kafka_common_serialization_Serializer_t {
        unsafe extern "C" fn serialize(
            self_: *mut c_void,
            _topic: *const c_char,
            data: *const c_void,
            _cancellation_token: *const kafka_CancellationToken_t,
            id: i64,
        ) {
            // SAFETY: `self_` is the test's `EchoSerializer`, whose handle is live while the
            // producer is; `data` is the test's `kafka_Bytes_t`, live for the call.
            unsafe {
                let serializer = &*(self_ as *const EchoSerializer);
                let mut output = *(data as *const kafka_Bytes_t);
                kafka_common_serialization_Serializer__set_callback_result(
                    serializer.handle.load(Ordering::SeqCst),
                    id,
                    (&raw mut output).cast(),
                    std::ptr::null_mut(),
                );
            }
        }
        let handle = kafka_common_serialization_Serializer_new_async(
            self as *const Self as *mut c_void,
            Some(serialize),
            None,
            None,
            None,
        );
        self.handle.store(handle, Ordering::SeqCst);
        handle
    }
}

/// Where a `send_with_callback_cb` that fails inside the send fails: each
/// one runs its send in `in_send`, so the record's callback is one the flush
/// waits for after its cancel check.
#[derive(Clone, Copy, Debug)]
enum FailedSendCb {
    /// On the calling thread: metadata is cached and the record is over
    /// `max.request.size`, refused by `send_with_callback_cb`'s own `try_send`.
    CallingThread,
    /// In the submission task's `try_send`: as `CallingThread`, but a C value
    /// serializer sends every record to the submission task.
    SubmissionTask,
    /// In `send_waiter`: the topic is unknown, so both `try_send`s would wait,
    /// and the waiter's metadata wait fails after `max.block.ms`.
    Waiter,
}

/// A `KafkaProducer`'s `flush` cancelled while it waits for the report of a
/// record that failed inside a `send_with_callback_cb` succeeds, on each path
/// of that send ([`FailedSendCb`]), as after the blocking send
/// (`a_kafka_producer_flush_cancelled_while_a_failed_send_reports_succeeds`).
#[test]
fn a_kafka_producer_flush_cancelled_while_a_failed_send_cb_reports_succeeds() {
    use crate::ffi::producer::kafka_producer::{
        kafka_producer_KafkaProducer__as_Producer, kafka_producer_KafkaProducer_destroy,
    };
    use crate::test_fake_broker::FakeBroker;
    // The fake broker runs on a runtime of its own.
    let broker_runtime = tokio::runtime::Runtime::new().unwrap();
    let broker = broker_runtime.block_on(FakeBroker::start_acknowledging_produce("fake-cluster", "t"));
    let topic = CString::new("t").unwrap();
    let unknown = CString::new("unknown").unwrap();
    let small = kafka_Bytes_t::from_slice(b"v");
    let big_bytes = vec![7_u8; 4096];
    let big = kafka_Bytes_t::from_slice(&big_bytes);
    for path in [
        FailedSendCb::CallingThread,
        FailedSendCb::SubmissionTask,
        FailedSendCb::Waiter,
    ] {
        for blocking in [true, false] {
            let seen = Mutex::new(Vec::new());
            let sent = Mutex::new(Vec::new());
            let serializer = EchoSerializer::default();
            // SAFETY: Test code: every handle is live until destroyed below; the values, the
            // serializer, `seen` and `sent` outlive every call.
            unsafe {
                let value_serializer = match path {
                    FailedSendCb::SubmissionTask => serializer.new_handle(),
                    FailedSendCb::CallingThread | FailedSendCb::Waiter => std::ptr::null_mut(),
                };
                let producer =
                    kafka_producer_with(&broker.bootstrap(), &[("max.request.size", "1000")], value_serializer);
                let view = kafka_producer_KafkaProducer__as_Producer(producer);
                // Metadata for `t`, cached by a record the fake broker acknowledges.
                let warm = kafka_producer_ProducerRecord_new(topic.as_ptr(), (&raw const small).cast());
                let mut err = std::ptr::null_mut();
                let future = kafka_producer_Producer_send(view, warm, std::ptr::null(), &raw mut err);
                assert_eq!(outcome(err), None, "{path:?}");
                kafka_common_KafkaFuture_destroy(future);
                let mut err = std::ptr::null_mut();
                kafka_producer_Producer_flush(view, std::ptr::null(), &raw mut err);
                assert_eq!(outcome(err), None, "{path:?}");
                kafka_producer_ProducerRecord_destroy(warm);

                let record = match path {
                    FailedSendCb::CallingThread | FailedSendCb::SubmissionTask => {
                        kafka_producer_ProducerRecord_new(topic.as_ptr(), (&raw const big).cast())
                    },
                    FailedSendCb::Waiter => {
                        kafka_producer_ProducerRecord_new(unknown.as_ptr(), (&raw const small).cast())
                    },
                };
                let token = kafka_CancellationToken_new();
                let target = CancelThenReport { view, token };
                send_cb_cancelling(view, record, &target, &sent);
                // The record failed: its callback is queued, to run inside the flush.
                await_queued_report(view);
                let started = Instant::now();
                run_flush(view, token, blocking, &seen);
                assert!(
                    started.elapsed() >= REPORT_AFTER,
                    "the flush waited for the callback ({path:?}, {blocking})"
                );
                assert_eq!(*seen.lock().unwrap(), [None], "{path:?}, {blocking}");
                pump_until(view, &sent, 1);
                kafka_producer_Producer__execute_callbacks(view);
                assert_eq!(seen.lock().unwrap().len(), 1, "exactly once");
                kafka_CancellationToken_destroy(token);
                kafka_producer_ProducerRecord_destroy(record);
                kafka_producer_KafkaProducer_destroy(producer);
            }
        }
    }
    drop(broker);
}

/// The view a [`close_from_callback`] delivery callback closes, how it closes
/// it, and what it saw.
struct CloseFromCallback {
    view: AtomicPtr<c_void>,
    /// Closes through `close_with_timeout_cb(0)`, as the bindings do, rather
    /// than the blocking `close`.
    with_cb: bool,
    /// The close's outcome.
    closed: Seen,
}

/// A delivery callback that closes its producer, then reports.
unsafe extern "C" fn close_from_callback(
    self_: *mut c_void,
    _metadata: *const kafka_producer_RecordMetadata_t,
    _error: *const kafka_common_Error_t,
    callback_id: i64,
) {
    // SAFETY: `self_` is the test's `CloseFromCallback`, alive until the producer is destroyed;
    // its view is live until then.
    unsafe {
        let target = &*(self_ as *const CloseFromCallback);
        let view = target.view.load(Ordering::SeqCst) as *const kafka_producer_Producer_t;
        if target.with_cb {
            kafka_producer_Producer_close_with_timeout_cb(
                view,
                0,
                std::ptr::null(),
                Some(record_void),
                (&raw const target.closed) as *mut c_void,
            );
        } else {
            let mut err = std::ptr::null_mut();
            kafka_producer_Producer_close(view, std::ptr::null(), &raw mut err);
            target.closed.lock().unwrap().push(outcome(err));
        }
        kafka_producer_Producer__set_callback_result(view, callback_id, std::ptr::null_mut(), std::ptr::null_mut());
    }
}

/// A delivery callback counting its invocations in `self_`, an `AtomicI32`.
unsafe extern "C" fn count_record(
    self_: *mut c_void,
    _metadata: *const kafka_producer_RecordMetadata_t,
    _error: *const kafka_common_Error_t,
    callback_id: i64,
) {
    // SAFETY: `self_` is the test's `Counted`, alive until the producer is destroyed.
    unsafe {
        let counted = &*(self_ as *const Counted);
        counted.fired.fetch_add(1, Ordering::SeqCst);
        kafka_producer_Producer__set_callback_result(
            counted.view.load(Ordering::SeqCst) as *const kafka_producer_Producer_t,
            callback_id,
            std::ptr::null_mut(),
            std::ptr::null_mut(),
        );
    }
}

/// What [`count_record`] counts in, and the view it reports through.
struct Counted {
    view: AtomicPtr<c_void>,
    fired: AtomicI32,
}

/// A `KafkaProducer` closed from a delivery callback, then closed again and
/// pumped before it is destroyed, invokes the delivery callback of every
/// record its sender still held, exactly once: the close from the callback
/// does not join the force-closed sender, as Java's `close` does not with
/// `invokedFromCallback`, and the later ordinary close joins it, running the
/// callbacks it fires meanwhile, as Java's I/O thread, never killed, always
/// aborts its batches. `_destroy` then fires none again. The sender is held in
/// a wait the force close does not end (`shutdown_hold`), as when it waits in
/// `await_ready` or a retry backoff. Both closes from the callback are
/// covered: the blocking one and the bindings' `close_with_timeout_cb(0)`.
#[test]
fn a_kafka_producer_closed_from_a_callback_then_closed_and_pumped_invokes_every_callback() {
    use crate::ffi::producer::kafka_producer::{
        kafka_producer_KafkaProducer__as_Producer, kafka_producer_KafkaProducer_destroy,
    };
    use crate::test_fake_broker::FakeBroker;
    const RECORDS: i32 = 5;
    const CLIENT_ID: &str = "closed-from-a-callback-then-destroyed";
    crate::producer::internals::shutdown_hold::register(CLIENT_ID, Duration::from_secs(1));
    // The fake broker runs on a runtime of its own and never answers a Produce: every record
    // stays in flight.
    let broker_runtime = tokio::runtime::Runtime::new().unwrap();
    let broker = broker_runtime.block_on(FakeBroker::start("fake-cluster", "t"));
    let topic = CString::new("t").unwrap();
    let small = kafka_Bytes_t::from_slice(b"v");
    let big_bytes = vec![7_u8; 4096];
    let big = kafka_Bytes_t::from_slice(&big_bytes);
    for with_cb in [false, true] {
        let counted = Counted { view: AtomicPtr::default(), fired: AtomicI32::new(0) };
        let target = CloseFromCallback { view: AtomicPtr::default(), with_cb, closed: Mutex::new(Vec::new()) };
        // SAFETY: Test code: every handle is live until destroyed below; the values, `counted`
        // and `target` outlive the producer.
        unsafe {
            let producer = kafka_producer_with(
                &broker.bootstrap(),
                &[
                    ("max.request.size", "1000"),
                    ("linger.ms", "0"),
                    ("client.id", CLIENT_ID),
                ],
                std::ptr::null_mut(),
            );
            let view = kafka_producer_KafkaProducer__as_Producer(producer);
            counted.view.store(view as *mut c_void, Ordering::SeqCst);
            target.view.store(view as *mut c_void, Ordering::SeqCst);
            let record = kafka_producer_ProducerRecord_new(topic.as_ptr(), (&raw const small).cast());
            for _ in 0..RECORDS {
                let callback =
                    kafka_producer_Callback_new_async((&raw const counted) as *mut c_void, Some(count_record));
                let mut err = std::ptr::null_mut();
                let future =
                    kafka_producer_Producer_send_with_callback(view, record, callback, std::ptr::null(), &raw mut err);
                assert_eq!(outcome(err), None);
                kafka_common_KafkaFuture_destroy(future);
            }
            // Refused inside `send`: its callback, which closes, runs at the next pump.
            let too_large = kafka_producer_ProducerRecord_new(topic.as_ptr(), (&raw const big).cast());
            let callback =
                kafka_producer_Callback_new_async((&raw const target) as *mut c_void, Some(close_from_callback));
            let mut err = std::ptr::null_mut();
            let future =
                kafka_producer_Producer_send_with_callback(view, too_large, callback, std::ptr::null(), &raw mut err);
            assert_eq!(outcome(err), None);
            kafka_common_KafkaFuture_destroy(future);
            pump_until(view, &target.closed, 1);
            assert_eq!(*target.closed.lock().unwrap(), [None], "{with_cb}");
            assert_eq!(counted.fired.load(Ordering::SeqCst), 0, "the close did not join ({with_cb})");
            kafka_producer_ProducerRecord_destroy(too_large);
            kafka_producer_ProducerRecord_destroy(record);
            let mut err = std::ptr::null_mut();
            kafka_producer_Producer_close(view, std::ptr::null(), &raw mut err);
            assert_eq!(outcome(err), None, "the second close joins the sender ({with_cb})");
            kafka_producer_Producer__execute_callbacks(view);
            assert_eq!(
                counted.fired.load(Ordering::SeqCst),
                RECORDS,
                "every callback, once ({with_cb})"
            );
            kafka_producer_KafkaProducer_destroy(producer);
            assert_eq!(counted.fired.load(Ordering::SeqCst), RECORDS, "none again ({with_cb})");
        }
    }
    drop(broker);
}

/// `with_drain` and `with_drain_cb`, which run every close, tell the
/// producer whether it is invoked from a delivery callback, so a
/// `KafkaProducer`'s close skips the join Java skips there
/// (`KafkaProducer#close`).
#[test]
fn a_drained_operation_knows_whether_it_is_invoked_from_a_callback() {
    // SAFETY: Test code: the mock is live until destroyed below; `seen` outlives the completions,
    // awaited here.
    unsafe {
        let mock = kafka_producer_MockProducer_with_auto_complete(1);
        let view = kafka_producer_MockProducer__as_Producer(mock);
        let client = client_ref(view, "view");
        for in_callback in [true, false] {
            let probe = move |_, _| async move {
                assert_eq!(crate::producer::is_invoked_from_callback(), in_callback);
                Ok(())
            };
            let result = with_drain(
                client,
                DrainBound::Unbounded,
                ReportWait::No,
                in_callback,
                Cancellation::none(),
                OnCancel::Close,
                probe,
            );
            assert!(result.is_ok(), "{in_callback}");
            let seen = Mutex::new(Vec::new());
            with_drain_cb(
                "probe",
                client,
                DrainBound::Unbounded,
                ReportWait::No,
                in_callback,
                Cancellation::none(),
                OnCancel::Close,
                record_void,
                (&raw const seen) as *mut c_void,
                probe,
            );
            pump_until(view, &seen, 1);
            assert_eq!(*seen.lock().unwrap(), [None], "{in_callback}");
        }
        kafka_producer_MockProducer_destroy(mock);
    }
}

/// A transaction-ending call cancelled while it drains a queued `send_cb`
/// goes on: the drain hands over what Java's sends did before the call, no
/// interrupt point, and the mock's `commitTransaction` has none either, so the
/// call ends the transaction. `commit` selects the call.
fn a_cancel_during_the_drain_does_not_stop_the_call(commit: bool) {
    let topic = CString::new("t").unwrap();
    let value = 7_i32;
    let sent = Mutex::new(Vec::new());
    // SAFETY: Test code: every handle is live until destroyed below; `value` and `sent` outlive
    // every call, and the gate guard is dropped before the mock is destroyed.
    unsafe {
        let mock = kafka_producer_MockProducer_with_auto_complete(1);
        let view = kafka_producer_MockProducer__as_Producer(mock);
        let client = client_ref(view, "view");
        let mut err = std::ptr::null_mut();
        kafka_producer_Producer_init_transactions(view, std::ptr::null(), &raw mut err);
        assert_eq!(outcome(std::mem::replace(&mut err, std::ptr::null_mut())), None);
        kafka_producer_Producer_begin_transaction(view, std::ptr::null(), &raw mut err);
        assert_eq!(outcome(std::mem::replace(&mut err, std::ptr::null_mut())), None);
        let record = kafka_producer_ProducerRecord_new(topic.as_ptr(), (&raw const value).cast());
        let end = if commit {
            kafka_producer_Producer_commit_transaction
        } else {
            kafka_producer_Producer_abort_transaction
        };

        // A queued send the drain waits for, parked by the gate.
        let gate = client.submission_gate.try_lock().expect("the gate is free");
        queue_send(
            client,
            producer_record_ref(record, "record").clone(),
            None,
            None,
            Cancellation::none(),
            record_send,
            (&raw const sent) as *mut c_void,
            0,
        );
        let token = kafka_CancellationToken_new();
        let canceller = cancel_after(token, CANCEL_AFTER);
        let releaser = std::thread::spawn(move || {
            std::thread::sleep(CANCEL_AFTER * 3);
            drop(gate);
        });
        end(view, token, &raw mut err);
        canceller.join().unwrap();
        releaser.join().unwrap();
        assert_eq!(
            outcome(std::mem::replace(&mut err, std::ptr::null_mut())),
            None,
            "the call ends the transaction"
        );
        if commit {
            assert_eq!(kafka_producer_MockProducer_transaction_committed(mock), 1);
        } else {
            assert_eq!(kafka_producer_MockProducer_transaction_aborted(mock), 1);
        }
        pump_until(view, &sent, 1);
        kafka_CancellationToken_destroy(token);
        kafka_producer_ProducerRecord_destroy(record);
        kafka_producer_MockProducer_destroy(mock);
    }
}

#[test]
fn a_commit_cancelled_during_the_drain_ends_the_transaction() {
    a_cancel_during_the_drain_does_not_stop_the_call(true);
}

#[test]
fn an_abort_cancelled_during_the_drain_ends_the_transaction() {
    a_cancel_during_the_drain_does_not_stop_the_call(false);
}

/// A `MockProducer`'s cancelled `close` runs to its end, the wait for a late
/// delivery callback included, and succeeds: `MockProducer#close` has no
/// interrupt point. The `_cb` twin fires its completion once.
#[test]
fn a_cancelled_mock_close_runs_to_its_end_and_succeeds() {
    let topic = CString::new("t").unwrap();
    let value = 7_i32;
    for blocking in [true, false] {
        let seen = Mutex::new(Vec::new());
        // SAFETY: Test code: every handle is live until destroyed below; `value` and `seen`
        // outlive every call.
        unsafe {
            let mock = kafka_producer_MockProducer_with_auto_complete(1);
            let view = kafka_producer_MockProducer__as_Producer(mock);
            let record = kafka_producer_ProducerRecord_new(topic.as_ptr(), (&raw const value).cast());
            send_reporting_late(view, record);
            let token = kafka_CancellationToken_new();
            let canceller = cancel_after(token, CANCEL_AFTER);
            let started = Instant::now();
            run_close(view, token, blocking, &seen);
            canceller.join().unwrap();
            assert!(
                started.elapsed() >= REPORT_AFTER - CANCEL_AFTER,
                "the close waited for the callback ({blocking})"
            );
            assert_eq!(*seen.lock().unwrap(), [None], "{blocking}");
            assert_eq!(kafka_producer_MockProducer_closed(mock), 1, "the producer is closed");
            kafka_producer_Producer__execute_callbacks(view);
            assert_eq!(seen.lock().unwrap().len(), 1, "exactly once");
            kafka_CancellationToken_destroy(token);
            kafka_producer_ProducerRecord_destroy(record);
            kafka_producer_MockProducer_destroy(mock);
        }
    }
}

/// A `KafkaProducer`'s `close` cancelled by the delivery callback of a record
/// that failed inside `send` (on metadata), while that callback has not
/// reported, returns the interrupt at once. Java runs that callback inside
/// `send`, so the interrupt it raises is still set when the close's first
/// `ioThread.join()` runs, which throws at once. The callback's later report
/// is accepted. The `_cb` twin fires its completion once. (A batch's
/// callback: `a_kafka_producer_close_cancelled_while_a_batch_callback_reports_returns_at_once`.)
#[test]
fn a_kafka_producer_close_cancelled_while_a_failed_send_callback_reports_returns_at_once() {
    use crate::ffi::producer::kafka_producer::{
        kafka_producer_KafkaProducer__as_Producer, kafka_producer_KafkaProducer_destroy,
    };
    let topic = CString::new("t").unwrap();
    let value = 7_i32;
    for blocking in [true, false] {
        let seen = Mutex::new(Vec::new());
        // SAFETY: Test code: every handle is live until destroyed below; `value` and `seen`
        // outlive every call.
        unsafe {
            let producer = unreachable_kafka_producer();
            let view = kafka_producer_KafkaProducer__as_Producer(producer);
            let record = kafka_producer_ProducerRecord_new(topic.as_ptr(), (&raw const value).cast());
            let token = kafka_CancellationToken_new();
            let target = CancelThenReport { view, token };
            send_cancelling(view, record, &target);
            let started = Instant::now();
            run_close(view, token, blocking, &seen);
            assert!(
                started.elapsed() < REPORT_AFTER,
                "the close returned before the callback reported ({blocking})"
            );
            assert_eq!(*seen.lock().unwrap(), [Some((1, 0, INTERRUPTED.to_string()))], "{blocking}");
            await_all_reported(view);
            assert!(started.elapsed() >= REPORT_AFTER, "the report came after the close returned");
            kafka_producer_Producer__execute_callbacks(view);
            assert_eq!(seen.lock().unwrap().len(), 1, "exactly once");
            kafka_CancellationToken_destroy(token);
            kafka_producer_ProducerRecord_destroy(record);
            kafka_producer_KafkaProducer_destroy(producer);
        }
    }
}

/// The client id whose sender [`held_sender_producer`] holds, and for how
/// long (`shutdown_hold`).
const HELD_CLIENT_ID: &str = "cancelled-close-held-sender";
const HOLD: Duration = Duration::from_secs(2);

/// A `KafkaProducer` on `broker`, whose sender a close holds for [`HOLD`] in a
/// wait the force close does not end (`shutdown_hold`), with `RECORDS`
/// records in flight whose delivery callbacks count in `counted`.
///
/// # Safety
///
/// Test code: the caller destroys the returned handle; `counted`, `topic` and
/// `value` outlive it.
unsafe fn held_sender_producer(
    broker: &crate::test_fake_broker::FakeBroker,
    topic: &CString,
    value: &kafka_Bytes_t,
    counted: &Counted,
) -> *mut crate::ffi::producer::kafka_producer::kafka_producer_KafkaProducer_t {
    use crate::ffi::producer::kafka_producer::kafka_producer_KafkaProducer__as_Producer;
    crate::producer::internals::shutdown_hold::register(HELD_CLIENT_ID, HOLD);
    // SAFETY: Per this function's `# Safety`; the record is destroyed below.
    unsafe {
        let producer = kafka_producer_with(
            &broker.bootstrap(),
            &[("linger.ms", "0"), ("client.id", HELD_CLIENT_ID)],
            std::ptr::null_mut(),
        );
        let view = kafka_producer_KafkaProducer__as_Producer(producer);
        counted.view.store(view as *mut c_void, Ordering::SeqCst);
        let record = kafka_producer_ProducerRecord_new(topic.as_ptr(), (value as *const kafka_Bytes_t).cast());
        for _ in 0..HELD_RECORDS {
            let callback =
                kafka_producer_Callback_new_async((counted as *const Counted) as *mut c_void, Some(count_record));
            let mut err = std::ptr::null_mut();
            let future =
                kafka_producer_Producer_send_with_callback(view, record, callback, std::ptr::null(), &raw mut err);
            assert_eq!(outcome(err), None);
            kafka_common_KafkaFuture_destroy(future);
        }
        kafka_producer_ProducerRecord_destroy(record);
        producer
    }
}

/// The records a [`held_sender_producer`] holds.
const HELD_RECORDS: i32 = 3;

/// Closes `view` (`blocking` or through `close_with_timeout_cb`) with a token
/// cancelled [`CANCEL_AFTER`] in, and checks it returned the interrupt
/// without waiting for the held sender or firing a delivery callback.
///
/// # Safety
///
/// `view` must be a live view of a [`held_sender_producer`]; `seen` and
/// `counted` outlive the completion.
unsafe fn close_cancelled(view: *const kafka_producer_Producer_t, blocking: bool, seen: &Seen, counted: &Counted) {
    // SAFETY: Per this function's `# Safety`; the token outlives the close and its canceller.
    unsafe {
        let token = kafka_CancellationToken_new();
        let canceller = cancel_after(token, CANCEL_AFTER);
        let started = Instant::now();
        if blocking {
            run_close(view, token, true, seen);
        } else {
            kafka_producer_Producer_close_with_timeout_cb(
                view,
                60_000,
                token,
                Some(record_void),
                (seen as *const Seen) as *mut c_void,
            );
            pump_until(view, seen, 1);
        }
        let took = started.elapsed();
        canceller.join().unwrap();
        kafka_CancellationToken_destroy(token);
        assert!(
            took < HOLD / 2,
            "the close did not wait for the held sender ({blocking}): {took:?}"
        );
        assert_eq!(*seen.lock().unwrap(), [Some((1, 0, INTERRUPTED.to_string()))], "{blocking}");
        assert_eq!(counted.fired.load(Ordering::SeqCst), 0, "no callback fired yet ({blocking})");
    }
}

/// A `KafkaProducer`'s cancelled `close` returns the interrupt without
/// waiting for its sender, held in a wait the force close does not end
/// (`shutdown_hold`), nor for the delivery callbacks of the records it holds:
/// Java's second `ioThread.join()` throws at once on the interrupted thread,
/// and the I/O thread aborts the records on its own. A second, ordinary close
/// joins the sender and succeeds, and every callback fires exactly once,
/// through the queue it pumps (`close_with_timeout_cb`'s through
/// `__execute_callbacks`). Both the blocking `close` and
/// `close_with_timeout_cb` are covered.
#[test]
fn a_cancelled_kafka_producer_close_does_not_wait_for_the_held_sender() {
    use crate::ffi::producer::kafka_producer::{
        kafka_producer_KafkaProducer__as_Producer, kafka_producer_KafkaProducer_destroy,
    };
    use crate::test_fake_broker::FakeBroker;
    // The fake broker runs on a runtime of its own and never answers a Produce: every record
    // stays in flight.
    let broker_runtime = tokio::runtime::Runtime::new().unwrap();
    let broker = broker_runtime.block_on(FakeBroker::start("fake-cluster", "t"));
    let topic = CString::new("t").unwrap();
    let value = kafka_Bytes_t::from_slice(b"v");
    for blocking in [true, false] {
        let counted = Counted { view: AtomicPtr::default(), fired: AtomicI32::new(0) };
        let seen = Mutex::new(Vec::new());
        // SAFETY: Test code: every handle is live until destroyed below; `value`, `counted` and
        // `seen` outlive the producer.
        unsafe {
            let producer = held_sender_producer(&broker, &topic, &value, &counted);
            let view = kafka_producer_KafkaProducer__as_Producer(producer);
            let started = Instant::now();
            close_cancelled(view, blocking, &seen, &counted);
            if blocking {
                let mut err = std::ptr::null_mut();
                kafka_producer_Producer_close(view, std::ptr::null(), &raw mut err);
                assert_eq!(outcome(err), None, "the second close joins the sender");
            } else {
                kafka_producer_Producer_close_with_timeout_cb(
                    view,
                    60_000,
                    std::ptr::null(),
                    Some(record_void),
                    (&raw const seen) as *mut c_void,
                );
                pump_until(view, &seen, 2);
                assert_eq!(seen.lock().unwrap()[1], None, "the second close joins the sender");
            }
            assert!(started.elapsed() >= HOLD, "the second close waited for the held sender");
            let pumped = Instant::now();
            while counted.fired.load(Ordering::SeqCst) < HELD_RECORDS {
                assert!(pumped.elapsed() < Duration::from_secs(10), "every callback fired ({blocking})");
                kafka_producer_Producer__execute_callbacks(view);
                std::thread::sleep(Duration::from_millis(5));
            }
            kafka_producer_Producer__execute_callbacks(view);
            assert_eq!(counted.fired.load(Ordering::SeqCst), HELD_RECORDS, "exactly once ({blocking})");
            kafka_producer_KafkaProducer_destroy(producer);
            assert_eq!(counted.fired.load(Ordering::SeqCst), HELD_RECORDS, "exactly once ({blocking})");
            let completions = seen.lock().unwrap().len();
            assert_eq!(completions, if blocking { 1 } else { 2 }, "each completion fired once");
        }
    }
    drop(broker);
}

/// `_destroy` after a cancelled `close`, whose force-closed sender is still
/// held, returns at once and fires no delivery callback: the callbacks are
/// dropped, and the runtime stops once the sender let go.
#[test]
fn destroy_after_a_cancelled_kafka_producer_close_returns_at_once_and_fires_nothing() {
    use crate::ffi::common::release_probe::wait_stopped;
    use crate::ffi::producer::kafka_producer::{
        kafka_producer_KafkaProducer__as_Producer, kafka_producer_KafkaProducer_destroy,
    };
    use crate::test_fake_broker::FakeBroker;
    let broker_runtime = tokio::runtime::Runtime::new().unwrap();
    let broker = broker_runtime.block_on(FakeBroker::start("fake-cluster", "t"));
    let topic = CString::new("t").unwrap();
    let value = kafka_Bytes_t::from_slice(b"v");
    let counted = Counted { view: AtomicPtr::default(), fired: AtomicI32::new(0) };
    let seen = Mutex::new(Vec::new());
    // SAFETY: Test code: every handle is live until destroyed below; `value`, `counted` and `seen`
    // outlive the client's runtime.
    unsafe {
        let producer = held_sender_producer(&broker, &topic, &value, &counted);
        let view = kafka_producer_KafkaProducer__as_Producer(producer);
        let stopped = client_ref(view, "view").runtime.own_threads_for_test();
        close_cancelled(view, true, &seen, &counted);
        let start = Instant::now();
        kafka_producer_KafkaProducer_destroy(producer);
        assert!(start.elapsed() < Duration::from_secs(1), "destroy took {:?}", start.elapsed());
        wait_stopped(stopped);
        assert_eq!(counted.fired.load(Ordering::SeqCst), 0, "no callback fires after the destroy");
    }
    drop(broker);
}

/// After a cancelled `close`, whose force-closed sender is still held, a
/// record's future carries the record's own outcome once the producer is
/// destroyed: what the destroy leaves running joins the sender, which aborts
/// the record ("Producer is closed forcefully."), before it reports the client
/// stopped, so a blocking `get` made right after the destroy does not answer
/// that the client was destroyed.
#[test]
fn a_get_after_destroying_a_producer_whose_cancelled_close_left_its_sender_answers_the_record_outcome() {
    use crate::ffi::producer::kafka_producer::{
        kafka_producer_KafkaProducer__as_Producer, kafka_producer_KafkaProducer_destroy,
    };
    use crate::test_fake_broker::FakeBroker;
    let broker_runtime = tokio::runtime::Runtime::new().unwrap();
    let broker = broker_runtime.block_on(FakeBroker::start("fake-cluster", "t"));
    let topic = CString::new("t").unwrap();
    let value = kafka_Bytes_t::from_slice(b"v");
    let counted = Counted { view: AtomicPtr::default(), fired: AtomicI32::new(0) };
    let seen = Mutex::new(Vec::new());
    // SAFETY: Test code: every handle is live until destroyed below; `value`, `counted` and `seen`
    // outlive the client's runtime, and `err` slots point at null.
    unsafe {
        let producer = held_sender_producer(&broker, &topic, &value, &counted);
        let view = kafka_producer_KafkaProducer__as_Producer(producer);
        let record = kafka_producer_ProducerRecord_new(topic.as_ptr(), (&raw const value).cast());
        let mut err = std::ptr::null_mut();
        let future = kafka_producer_Producer_send(view, record, std::ptr::null(), &raw mut err);
        assert_eq!(outcome(err), None);
        close_cancelled(view, true, &seen, &counted);
        kafka_producer_KafkaProducer_destroy(producer);
        let mut err = std::ptr::null_mut();
        let got = crate::ffi::kafka_future::kafka_common_KafkaFuture_get(future, std::ptr::null(), &raw mut err);
        assert!(got.is_null());
        assert_eq!(
            outcome(err).map(|(_, _, message)| message).as_deref(),
            Some("Producer is closed forcefully.")
        );
        kafka_common_KafkaFuture_destroy(future);
        kafka_producer_ProducerRecord_destroy(record);
    }
    drop(broker);
}

/// A `close` given a token that is already cancelled is refused, and the
/// producer stays open.
#[test]
fn a_close_with_an_already_cancelled_token_is_refused() {
    let refused = "cancellation_token is already cancelled: an operation cannot be registered on it".to_string();
    let seen = Mutex::new(Vec::new());
    // SAFETY: Test code: every handle is live until destroyed below; `seen` outlives every call.
    unsafe {
        let mock = kafka_producer_MockProducer_with_auto_complete(1);
        let view = kafka_producer_MockProducer__as_Producer(mock);
        let token = kafka_CancellationToken_new();
        kafka_CancellationToken_cancel(token);
        let mut err = std::ptr::null_mut();
        kafka_producer_Producer_close(view, token, &raw mut err);
        assert_eq!(
            outcome(std::mem::replace(&mut err, std::ptr::null_mut())),
            Some((0, 1, refused.clone()))
        );
        kafka_producer_Producer_close_cb(view, token, Some(record_void), (&raw const seen) as *mut c_void);
        pump_until(view, &seen, 1);
        assert_eq!(*seen.lock().unwrap(), [Some((0, 1, refused))]);
        assert_eq!(kafka_producer_MockProducer_closed(mock), 0, "nothing ran");
        kafka_CancellationToken_destroy(token);
        kafka_producer_MockProducer_destroy(mock);
    }
}

/// A C serializer recording the token each of its methods received, and
/// reporting at once.
#[derive(Default)]
struct TokenSerializer {
    handle: AtomicPtr<kafka_common_serialization_Serializer_t>,
    seen: Mutex<Vec<(&'static str, usize)>>,
}

impl TokenSerializer {
    /// Records `token` for `method` and reports `result` for `id`.
    ///
    /// # Safety
    ///
    /// `self_` must be a live `TokenSerializer` whose handle is live.
    unsafe fn record(
        self_: *mut c_void,
        method: &'static str,
        token: *const kafka_CancellationToken_t,
        id: i64,
        result: *mut c_void,
    ) {
        // SAFETY: Per this function's `# Safety`.
        unsafe {
            let serializer = &*(self_ as *const TokenSerializer);
            serializer.seen.lock().unwrap().push((method, token as usize));
            kafka_common_serialization_Serializer__set_callback_result(
                serializer.handle.load(Ordering::SeqCst),
                id,
                result,
                std::ptr::null_mut(),
            );
        }
    }

    fn new_handle(&self) -> *mut kafka_common_serialization_Serializer_t {
        unsafe extern "C" fn serialize(
            self_: *mut c_void,
            _topic: *const c_char,
            _data: *const c_void,
            token: *const kafka_CancellationToken_t,
            id: i64,
        ) {
            static BYTES: [u8; 1] = [1];
            let mut output = kafka_Bytes_t { data: BYTES.as_ptr(), len: 1 };
            // SAFETY: `self_` is the test's `TokenSerializer`; `output` is valid for the call.
            unsafe { TokenSerializer::record(self_, "serialize", token, id, (&raw mut output).cast()) };
        }
        unsafe extern "C" fn configure(
            self_: *mut c_void,
            _configs: *const crate::ffi::util::kafka_Map_t,
            _is_key: i8,
            token: *const kafka_CancellationToken_t,
            id: i64,
        ) {
            // SAFETY: `self_` is the test's `TokenSerializer`.
            unsafe { TokenSerializer::record(self_, "configure", token, id, std::ptr::null_mut()) };
        }
        unsafe extern "C" fn close(self_: *mut c_void, token: *const kafka_CancellationToken_t, id: i64) {
            // SAFETY: `self_` is the test's `TokenSerializer`.
            unsafe { TokenSerializer::record(self_, "close", token, id, std::ptr::null_mut()) };
        }
        let handle = kafka_common_serialization_Serializer_new_async(
            self as *const Self as *mut c_void,
            Some(serialize),
            None,
            Some(configure),
            Some(close),
        );
        self.handle.store(handle, Ordering::SeqCst);
        handle
    }
}

/// The token a C serializer's method receives: the `send`'s for `serialize`,
/// the client `close`'s for `close`, and `NULL` for `configure` and for every
/// method run through its invoker, even from inside a call that has a token.
#[test]
fn the_serializer_methods_receive_the_token_of_the_call_that_runs_them() {
    use crate::ffi::common::serialization::serializer::{
        kafka_common_serialization_Serializer_close, kafka_common_serialization_Serializer_configure,
        kafka_common_serialization_Serializer_destroy,
    };
    use crate::ffi::producer::kafka_producer::{
        kafka_producer_KafkaProducer__as_Producer, kafka_producer_KafkaProducer_destroy,
        kafka_producer_KafkaProducer_new,
    };
    use crate::ffi::producer::producer_config::{
        kafka_producer_ProducerConfig_destroy, kafka_producer_ProducerConfig_new,
    };
    use crate::ffi::util::{box_string_map, kafka_Map_destroy, kafka_Map_new};

    let topic = CString::new("t").unwrap();
    let value = 7_i32;
    // SAFETY: Test code: every handle is live until destroyed below; the serializers and `value`
    // outlive every call.
    unsafe {
        // The invokers: NULL.
        let invoked = TokenSerializer::default();
        let handle = invoked.new_handle();
        let mut err = std::ptr::null_mut();
        let configs = kafka_Map_new();
        kafka_common_serialization_Serializer_configure(handle, configs, 0, &raw mut err);
        assert!(err.is_null());
        kafka_Map_destroy(configs);
        kafka_common_serialization_Serializer_close(handle, &raw mut err);
        assert!(err.is_null());
        assert_eq!(*invoked.seen.lock().unwrap(), [("configure", 0), ("close", 0)]);
        kafka_common_serialization_Serializer_destroy(handle);

        // A send: its token.
        let serializer = TokenSerializer::default();
        let builder = kafka_producer_MockProducerOptionsBuilder_new();
        kafka_producer_MockProducerOptionsBuilder_set_auto_complete(builder, 1);
        kafka_producer_MockProducerOptionsBuilder_set_value_serializer(builder, serializer.new_handle());
        let options = kafka_producer_MockProducerOptionsBuilder_build(builder, &raw mut err);
        assert!(err.is_null());
        let mock = kafka_producer_MockProducer_with_options(options);
        kafka_producer_MockProducerOptions_destroy(options);
        kafka_producer_MockProducerOptionsBuilder_destroy(builder);
        let view = kafka_producer_MockProducer__as_Producer(mock);
        let record = kafka_producer_ProducerRecord_new(topic.as_ptr(), (&raw const value).cast());
        let token = kafka_CancellationToken_new();
        let future = kafka_producer_Producer_send(view, record, token, &raw mut err);
        assert!(err.is_null());
        kafka_common_KafkaFuture_destroy(future);
        assert_eq!(*serializer.seen.lock().unwrap(), [("serialize", token as usize)]);
        kafka_producer_MockProducer_destroy(mock);

        // A producer's close: its token.
        let closed = TokenSerializer::default();
        let props = box_string_map([("bootstrap.servers", "127.0.0.1:1")]);
        let config = kafka_producer_ProducerConfig_new(props, &raw mut err);
        assert!(err.is_null());
        kafka_Map_destroy(props);
        let producer =
            kafka_producer_KafkaProducer_new(config, std::ptr::null_mut(), closed.new_handle(), &raw mut err);
        assert!(err.is_null());
        kafka_producer_ProducerConfig_destroy(config);
        let view = kafka_producer_KafkaProducer__as_Producer(producer);
        kafka_producer_Producer_close_with_timeout(view, 0, token, &raw mut err);
        assert!(err.is_null(), "{:?}", outcome(err));
        assert_eq!(*closed.seen.lock().unwrap(), [("close", token as usize)]);
        kafka_producer_KafkaProducer_destroy(producer);
        kafka_CancellationToken_destroy(token);
        kafka_producer_ProducerRecord_destroy(record);
    }
}

/// A `send` with a token allocates exactly what one without allocates: the
/// token costs nothing per record (CLAUDE.md §13, DoD #10).
#[test]
fn a_send_with_a_token_allocates_nothing_more() {
    let topic = CString::new("t").unwrap();
    let value = 7_i32;
    // SAFETY: Test code: every handle is live until destroyed below; `value` outlives every call.
    unsafe {
        let mock = kafka_producer_MockProducer_with_auto_complete(1);
        let view = kafka_producer_MockProducer__as_Producer(mock);
        let record = kafka_producer_ProducerRecord_new(topic.as_ptr(), (&raw const value).cast());
        let token = kafka_CancellationToken_new();
        let send = |token: *const kafka_CancellationToken_t| {
            let mut err = std::ptr::null_mut();
            let future = kafka_producer_Producer_send(view, record, token, &raw mut err);
            assert!(err.is_null());
            kafka_common_KafkaFuture_destroy(future);
        };
        for _ in 0..8 {
            send(std::ptr::null());
            send(token);
        }
        let count = |token: *const kafka_CancellationToken_t| {
            let _guard = crate::AllocTrackingGuard::new();
            for _ in 0..16 {
                send(token);
            }
            crate::AllocTrackingGuard::count()
        };
        let (without, with) = (count(std::ptr::null()), count(token));
        assert_eq!(with, without, "a token adds no allocation per send");
        kafka_CancellationToken_destroy(token);
        kafka_producer_ProducerRecord_destroy(record);
        kafka_producer_MockProducer_destroy(mock);
    }
}

/// A delivery callback state for [`sync_report`]: the callback runs
/// [`Self::takes`] on the thread that runs it and then reports from inside
/// itself, the shape of `c/examples/producer_callback.c`; the first one to run
/// starts cancelling `token` (when set) [`SYNC_CANCEL_AFTER`] later, so while
/// it still runs.
struct SyncReport {
    view: AtomicPtr<c_void>,
    token: AtomicPtr<kafka_CancellationToken_t>,
    takes: Duration,
    started: AtomicI32,
    reported: AtomicI32,
    canceller: Mutex<Option<std::thread::JoinHandle<()>>>,
}

/// When the first [`sync_report`] callback cancels, after it started.
const SYNC_CANCEL_AFTER: Duration = Duration::from_millis(100);

impl SyncReport {
    fn new(takes: Duration) -> Self {
        Self {
            view: AtomicPtr::default(),
            token: AtomicPtr::default(),
            takes,
            started: AtomicI32::new(0),
            reported: AtomicI32::new(0),
            canceller: Mutex::new(None),
        }
    }

    /// Joins the canceller the first callback started, if any.
    fn join_canceller(&self) {
        if let Some(canceller) = self.canceller.lock().unwrap().take() {
            canceller.join().unwrap();
        }
    }
}

/// See [`SyncReport`].
unsafe extern "C" fn sync_report(
    self_: *mut c_void,
    _metadata: *const kafka_producer_RecordMetadata_t,
    _error: *const kafka_common_Error_t,
    callback_id: i64,
) {
    // SAFETY: `self_` is the test's `SyncReport`, alive until the producer is destroyed; its view
    // and token are live until then.
    unsafe {
        let target = &*(self_ as *const SyncReport);
        let token = target.token.load(Ordering::SeqCst);
        if target.started.fetch_add(1, Ordering::SeqCst) == 0 && !token.is_null() {
            *target.canceller.lock().unwrap() = Some(cancel_after(token, SYNC_CANCEL_AFTER));
        }
        std::thread::sleep(target.takes);
        kafka_producer_Producer__set_callback_result(
            target.view.load(Ordering::SeqCst) as *const kafka_producer_Producer_t,
            callback_id,
            std::ptr::null_mut(),
            std::ptr::null_mut(),
        );
        target.reported.fetch_add(1, Ordering::SeqCst);
    }
}

/// Sends `records` records on `view` with a [`sync_report`] callback on
/// `target`, and waits until the batches completed, every callback queued.
/// Returns the records' futures.
///
/// # Safety
///
/// `view` must be a live producer view, `record` a live record; `target`
/// outlives the producer.
unsafe fn send_reporting_inside(
    view: *const kafka_producer_Producer_t,
    record: *const kafka_producer_ProducerRecord_t,
    target: &SyncReport,
    records: i32,
) -> Vec<*mut kafka_common_KafkaFuture_t> {
    // SAFETY: Per this function's `# Safety`; each callback handle is consumed by its send.
    unsafe {
        target.view.store(view as *mut c_void, Ordering::SeqCst);
        let futures = (0..records)
            .map(|_| {
                let callback =
                    kafka_producer_Callback_new_async((target as *const SyncReport) as *mut c_void, Some(sync_report));
                let mut err = std::ptr::null_mut();
                let future =
                    kafka_producer_Producer_send_with_callback(view, record, callback, std::ptr::null(), &raw mut err);
                assert_eq!(outcome(err), None);
                future
            })
            .collect();
        let queue = &client_ref(view, "view").queue;
        let started = Instant::now();
        while queue.len() < records as usize {
            assert!(started.elapsed() < Duration::from_secs(10), "every batch completed");
            std::thread::sleep(Duration::from_millis(5));
        }
        futures
    }
}

/// Pumps `view`'s callbacks until `target` saw `records` reports, or 10 s passed.
///
/// # Safety
///
/// `view` must be a live producer view.
unsafe fn pump_until_reported(view: *const kafka_producer_Producer_t, target: &SyncReport, records: i32) {
    let deadline = Instant::now() + Duration::from_secs(10);
    while target.reported.load(Ordering::SeqCst) < records && Instant::now() < deadline {
        // SAFETY: Per this function's `# Safety`.
        unsafe { kafka_producer_Producer__execute_callbacks(view) };
        std::thread::sleep(Duration::from_millis(5));
    }
}

/// A blocking wait the callbacks report into, cancelled while the calling
/// thread runs one of them.
#[derive(Clone, Copy, Debug)]
enum ReportingWait {
    Flush,
    Close,
    /// `kafka_common_KafkaFuture_get` on the first record's future.
    Get,
}

/// A `KafkaProducer`'s blocking `flush`, `close` and `KafkaFuture_get` on a
/// send's future, cancelled while the calling thread runs a delivery callback
/// that reports from inside itself (`c/examples/producer_callback.c`), return
/// the interrupt once that callback returned: they start no further callback,
/// and the reports made after the cancel do not turn it into success. Java's
/// `awaitFlushCompletion`, `ioThread.join()` and `FutureRecordMetadata#get`
/// throw at the interrupt, while the I/O thread still runs the callback. The
/// callbacks not run fire later through `__execute_callbacks`, each once; the
/// future then answers. With one record and with several.
#[test]
fn a_cancel_while_the_calling_thread_runs_a_callback_reporting_inside_itself_interrupts() {
    use crate::ffi::kafka_future::kafka_common_KafkaFuture_get;
    use crate::ffi::producer::kafka_producer::{
        kafka_producer_KafkaProducer__as_Producer, kafka_producer_KafkaProducer_destroy,
    };
    use crate::test_fake_broker::FakeBroker;
    const TAKES: Duration = Duration::from_millis(400);
    let broker_runtime = tokio::runtime::Runtime::new().unwrap();
    let broker = broker_runtime.block_on(FakeBroker::start_acknowledging_produce("fake-cluster", "t"));
    let topic = CString::new("t").unwrap();
    let value = kafka_Bytes_t::from_slice(b"v");
    for wait in [ReportingWait::Flush, ReportingWait::Close, ReportingWait::Get] {
        for records in [1, 3] {
            let target = SyncReport::new(TAKES);
            // SAFETY: Test code: every handle is live until destroyed below; `value` and `target`
            // outlive the producer.
            unsafe {
                let producer = kafka_producer_at(&broker.bootstrap());
                let view = kafka_producer_KafkaProducer__as_Producer(producer);
                let record = kafka_producer_ProducerRecord_new(topic.as_ptr(), (&raw const value).cast());
                let futures = send_reporting_inside(view, record, &target, records);
                let token = kafka_CancellationToken_new();
                target.token.store(token, Ordering::SeqCst);
                let started = Instant::now();
                let mut err = std::ptr::null_mut();
                let expected = match wait {
                    ReportingWait::Flush => {
                        kafka_producer_Producer_flush(view, token, &raw mut err);
                        "Flush interrupted."
                    },
                    ReportingWait::Close => {
                        kafka_producer_Producer_close(view, token, &raw mut err);
                        INTERRUPTED
                    },
                    ReportingWait::Get => {
                        let metadata = kafka_common_KafkaFuture_get(futures[0], token, &raw mut err);
                        assert!(metadata.is_null(), "{wait:?} {records}");
                        INTERRUPTED
                    },
                };
                let took = started.elapsed();
                target.join_canceller();
                assert_eq!(outcome(err), Some((1, 0, expected.to_string())), "{wait:?} {records}");
                assert_eq!(
                    target.started.load(Ordering::SeqCst),
                    1,
                    "no callback started after the cancel ({wait:?} {records})"
                );
                assert!(
                    took < TAKES + TAKES / 2,
                    "it returned once the running callback returned ({wait:?} {records}): {took:?}"
                );
                pump_until_reported(view, &target, records);
                assert_eq!(target.started.load(Ordering::SeqCst), records, "each fired once ({wait:?})");
                assert_eq!(target.reported.load(Ordering::SeqCst), records, "each reported ({wait:?})");
                let mut err = std::ptr::null_mut();
                assert!(!kafka_common_KafkaFuture_get(futures[0], std::ptr::null(), &raw mut err).is_null());
                assert_eq!(outcome(err), None, "the future answers later ({wait:?} {records})");
                for future in futures {
                    kafka_common_KafkaFuture_destroy(future);
                }
                kafka_CancellationToken_destroy(token);
                kafka_producer_ProducerRecord_destroy(record);
                kafka_producer_KafkaProducer_destroy(producer);
                assert_eq!(target.started.load(Ordering::SeqCst), records, "once ({wait:?} {records})");
            }
        }
    }
    drop(broker);
}

/// A `KafkaProducer`'s blocking `flush` and `close`, cancelled while the
/// application's pump thread runs a delivery callback, return the interrupt
/// at the cancel, without waiting for that thread's callback: Java's wait is
/// interrupted while the I/O thread runs it. The callback then reports, and
/// its report is accepted.
#[test]
fn a_cancel_while_another_thread_runs_the_callbacks_stops_the_wait_at_once() {
    use crate::ffi::producer::kafka_producer::{
        kafka_producer_KafkaProducer__as_Producer, kafka_producer_KafkaProducer_destroy,
    };
    use crate::test_fake_broker::FakeBroker;
    const TAKES: Duration = Duration::from_secs(1);
    let broker_runtime = tokio::runtime::Runtime::new().unwrap();
    let broker = broker_runtime.block_on(FakeBroker::start_acknowledging_produce("fake-cluster", "t"));
    let topic = CString::new("t").unwrap();
    let value = kafka_Bytes_t::from_slice(b"v");
    for wait in [ReportingWait::Flush, ReportingWait::Close] {
        let target = SyncReport::new(TAKES);
        // SAFETY: Test code: every handle is live until destroyed below; `value` and `target`
        // outlive the producer and the pump thread, joined before them.
        unsafe {
            let producer = kafka_producer_at(&broker.bootstrap());
            let view = kafka_producer_KafkaProducer__as_Producer(producer);
            let record = kafka_producer_ProducerRecord_new(topic.as_ptr(), (&raw const value).cast());
            let futures = send_reporting_inside(view, record, &target, 1);
            let pumped_view = SendPtr(view as *mut c_void);
            let pumped_target = SendPtr((&raw const target) as *mut c_void);
            let pump = std::thread::spawn(move || {
                let (view, target) = (pumped_view, pumped_target);
                pump_until_reported(
                    view.get() as *const kafka_producer_Producer_t,
                    &*(target.get() as *const SyncReport),
                    1,
                );
            });
            while target.started.load(Ordering::SeqCst) == 0 {
                std::thread::sleep(Duration::from_millis(1));
            }
            let token = kafka_CancellationToken_new();
            let canceller = cancel_after(token, CANCEL_AFTER);
            let started = Instant::now();
            let mut err = std::ptr::null_mut();
            let expected = match wait {
                ReportingWait::Flush => {
                    kafka_producer_Producer_flush(view, token, &raw mut err);
                    "Flush interrupted."
                },
                _ => {
                    kafka_producer_Producer_close(view, token, &raw mut err);
                    INTERRUPTED
                },
            };
            let took = started.elapsed();
            canceller.join().unwrap();
            assert_eq!(outcome(err), Some((1, 0, expected.to_string())), "{wait:?}");
            assert!(took < TAKES / 2, "it did not wait for the pump thread ({wait:?}): {took:?}");
            assert_eq!(target.reported.load(Ordering::SeqCst), 0, "the callback still ran ({wait:?})");
            pump.join().unwrap();
            assert_eq!(target.reported.load(Ordering::SeqCst), 1, "{wait:?}");
            await_all_reported(view);
            for future in futures {
                kafka_common_KafkaFuture_destroy(future);
            }
            kafka_CancellationToken_destroy(token);
            kafka_producer_ProducerRecord_destroy(record);
            kafka_producer_KafkaProducer_destroy(producer);
        }
    }
    drop(broker);
}

/// A `KafkaProducer`'s `close` cancelled while the delivery callback of a
/// batch has not reported returns the interrupt at once: the callback runs
/// on Java's I/O thread before it ends, so Java's close is still in its join,
/// which throws at the interrupt. The callback's later report is accepted.
/// The `_cb` twin fires its completion once.
#[test]
fn a_kafka_producer_close_cancelled_while_a_batch_callback_reports_returns_at_once() {
    use crate::ffi::producer::kafka_producer::{
        kafka_producer_KafkaProducer__as_Producer, kafka_producer_KafkaProducer_destroy,
    };
    use crate::test_fake_broker::FakeBroker;
    let broker_runtime = tokio::runtime::Runtime::new().unwrap();
    let broker = broker_runtime.block_on(FakeBroker::start_acknowledging_produce("fake-cluster", "t"));
    let topic = CString::new("t").unwrap();
    let value = kafka_Bytes_t::from_slice(b"v");
    for blocking in [true, false] {
        let seen = Mutex::new(Vec::new());
        // SAFETY: Test code: every handle is live until destroyed below; `value` and `seen`
        // outlive every call.
        unsafe {
            let producer = kafka_producer_at(&broker.bootstrap());
            let view = kafka_producer_KafkaProducer__as_Producer(producer);
            let record = kafka_producer_ProducerRecord_new(topic.as_ptr(), (&raw const value).cast());
            let token = kafka_CancellationToken_new();
            let target = CancelThenReport { view, token };
            send_cancelling(view, record, &target);
            // The batch completed: its callback is queued, to run inside the close.
            await_queued_report(view);
            let started = Instant::now();
            run_close(view, token, blocking, &seen);
            assert!(
                started.elapsed() < REPORT_AFTER,
                "the close returned before the callback reported ({blocking})"
            );
            assert_eq!(*seen.lock().unwrap(), [Some((1, 0, INTERRUPTED.to_string()))], "{blocking}");
            await_all_reported(view);
            kafka_producer_Producer__execute_callbacks(view);
            assert_eq!(seen.lock().unwrap().len(), 1, "exactly once");
            kafka_CancellationToken_destroy(token);
            kafka_producer_ProducerRecord_destroy(record);
            kafka_producer_KafkaProducer_destroy(producer);
        }
    }
    drop(broker);
}

/// A C value serializer echoing its value at once, whose `close` takes
/// [`SLOW_CLOSE_TAKES`] and then reports, with an error when `fails`.
struct SlowCloseSerializer {
    handle: AtomicPtr<kafka_common_serialization_Serializer_t>,
    fails: bool,
}

/// How long a [`SlowCloseSerializer`]'s close takes.
const SLOW_CLOSE_TAKES: Duration = Duration::from_millis(300);

impl SlowCloseSerializer {
    /// A new handle on this implementation, consumed by the producer.
    fn new_handle(&self) -> *mut kafka_common_serialization_Serializer_t {
        unsafe extern "C" fn serialize(
            self_: *mut c_void,
            _topic: *const c_char,
            data: *const c_void,
            _cancellation_token: *const kafka_CancellationToken_t,
            id: i64,
        ) {
            // SAFETY: `self_` is the test's `SlowCloseSerializer`, whose handle is live while the
            // producer is; `data` is the test's `kafka_Bytes_t`, live for the call.
            unsafe {
                let serializer = &*(self_ as *const SlowCloseSerializer);
                let mut output = *(data as *const kafka_Bytes_t);
                kafka_common_serialization_Serializer__set_callback_result(
                    serializer.handle.load(Ordering::SeqCst),
                    id,
                    (&raw mut output).cast(),
                    std::ptr::null_mut(),
                );
            }
        }
        unsafe extern "C" fn close(self_: *mut c_void, _cancellation_token: *const kafka_CancellationToken_t, id: i64) {
            // SAFETY: as `serialize`.
            unsafe {
                let serializer = &*(self_ as *const SlowCloseSerializer);
                std::thread::sleep(SLOW_CLOSE_TAKES);
                let error = match serializer.fails {
                    true => crate::ffi::common::box_error(Error::kafka_message("the serializer's close failed")),
                    false => std::ptr::null_mut(),
                };
                kafka_common_serialization_Serializer__set_callback_result(
                    serializer.handle.load(Ordering::SeqCst),
                    id,
                    std::ptr::null_mut(),
                    error,
                );
            }
        }
        let handle = kafka_common_serialization_Serializer_new_async(
            self as *const Self as *mut c_void,
            Some(serialize),
            None,
            None,
            Some(close),
        );
        self.handle.store(handle, Ordering::SeqCst);
        handle
    }
}

/// A `KafkaProducer`'s `close` cancelled after its joins, while its value
/// serializer closes, with a batch's delivery callback not reported yet,
/// returns the interrupt once the serializer closed, without waiting for the
/// report, and in place of the serializer's close error: Java closes the
/// serializers after its joins, and while a report is pending its close is
/// still in the join, which throws at the interrupt and records it first. The
/// callback fires later, once, and its report is accepted.
#[test]
fn a_kafka_producer_close_cancelled_before_its_report_wait_returns_the_interrupt() {
    use crate::ffi::producer::kafka_producer::{
        kafka_producer_KafkaProducer__as_Producer, kafka_producer_KafkaProducer_destroy,
    };
    use crate::test_fake_broker::FakeBroker;
    let broker_runtime = tokio::runtime::Runtime::new().unwrap();
    let broker = broker_runtime.block_on(FakeBroker::start_acknowledging_produce("fake-cluster", "t"));
    let topic = CString::new("t").unwrap();
    let value = kafka_Bytes_t::from_slice(b"v");
    for fails in [false, true] {
        let serializer = SlowCloseSerializer { handle: AtomicPtr::default(), fails };
        // SAFETY: Test code: every handle is live until destroyed below; `value` and `serializer`
        // outlive the producer.
        unsafe {
            let producer = kafka_producer_with(&broker.bootstrap(), &[], serializer.new_handle());
            let view = kafka_producer_KafkaProducer__as_Producer(producer);
            let record = kafka_producer_ProducerRecord_new(topic.as_ptr(), (&raw const value).cast());
            send_reporting_late(view, record);
            await_queued_report(view);
            let token = kafka_CancellationToken_new();
            let canceller = cancel_after(token, CANCEL_AFTER);
            let started = Instant::now();
            let mut err = std::ptr::null_mut();
            kafka_producer_Producer_close(view, token, &raw mut err);
            let took = started.elapsed();
            canceller.join().unwrap();
            assert_eq!(outcome(err), Some((1, 0, INTERRUPTED.to_string())), "{fails}");
            assert!(took >= SLOW_CLOSE_TAKES, "the serializer's close ran to its end ({fails})");
            assert!(
                took < SLOW_CLOSE_TAKES + REPORT_AFTER / 2,
                "the close did not wait for the report ({fails}): {took:?}"
            );
            kafka_producer_Producer__execute_callbacks(view);
            await_all_reported(view);
            kafka_CancellationToken_destroy(token);
            kafka_producer_ProducerRecord_destroy(record);
            kafka_producer_KafkaProducer_destroy(producer);
        }
    }
    drop(broker);
}

/// A transactional `KafkaProducer` on a [`FakeBroker::start_transactional`],
/// its transaction begun.
///
/// # Safety
///
/// Test code: the caller destroys the returned handle.
pub(super) unsafe fn transactional_producer(
    broker: &crate::test_fake_broker::FakeBroker,
) -> *mut crate::ffi::producer::kafka_producer::kafka_producer_KafkaProducer_t {
    use crate::ffi::producer::kafka_producer::kafka_producer_KafkaProducer__as_Producer;
    // SAFETY: Test code: the caller destroys the handle.
    unsafe {
        let producer = kafka_producer_with(
            &broker.bootstrap(),
            &[
                ("transactional.id", "cancelled-end-transaction"),
                ("enable.idempotence", "true"),
                ("max.block.ms", "10000"),
                ("linger.ms", "0"),
            ],
            std::ptr::null_mut(),
        );
        let view = kafka_producer_KafkaProducer__as_Producer(producer);
        let mut err = std::ptr::null_mut();
        kafka_producer_Producer_init_transactions(view, std::ptr::null(), &raw mut err);
        assert_eq!(outcome(std::mem::replace(&mut err, std::ptr::null_mut())), None);
        kafka_producer_Producer_begin_transaction(view, std::ptr::null(), &raw mut err);
        assert_eq!(outcome(err), None);
        producer
    }
}

/// A `KafkaProducer`'s `commit_transaction` / `abort_transaction` cancelled
/// while the delivery callback of the transaction's batch has not reported
/// returns Java's `InterruptException` at once, with the result left
/// unacknowledged: Java's EndTxn waits for the batch, which completes after
/// its callback ran, so its `TransactionalRequestResult#await` spans the
/// callback and throws at the interrupt. The other operation is then refused,
/// as `handleCachedTransactionRequestResult` refuses it, and a retry of the
/// same operation picks up the result and succeeds once the callback
/// reported. The `_cb` twin's completion carries the same error, once.
#[test]
fn an_end_transaction_cancelled_while_a_batch_callback_reports_is_interrupted_and_retryable() {
    use crate::ffi::producer::kafka_producer::{
        kafka_producer_KafkaProducer__as_Producer, kafka_producer_KafkaProducer_destroy,
    };
    use crate::test_fake_broker::FakeBroker;
    let broker_runtime = tokio::runtime::Runtime::new().unwrap();
    let broker = broker_runtime.block_on(FakeBroker::start_transactional("fake-cluster", "t"));
    let topic = CString::new("t").unwrap();
    let value = kafka_Bytes_t::from_slice(b"v");
    for committed in [true, false] {
        for blocking in [true, false] {
            let seen = Mutex::new(Vec::new());
            // SAFETY: Test code: every handle is live until destroyed below; `value` and `seen`
            // outlive every call.
            unsafe {
                let producer = transactional_producer(&broker);
                let view = kafka_producer_KafkaProducer__as_Producer(producer);
                let record = kafka_producer_ProducerRecord_new(topic.as_ptr(), (&raw const value).cast());
                let token = kafka_CancellationToken_new();
                let target = CancelThenReport { view, token };
                send_cancelling(view, record, &target);
                let (end, end_cb, other): (
                    unsafe extern "C" fn(_, _, _),
                    unsafe extern "C" fn(_, _, _, _),
                    unsafe extern "C" fn(_, _, _),
                ) = if committed {
                    (
                        kafka_producer_Producer_commit_transaction,
                        kafka_producer_Producer_commit_transaction_cb,
                        kafka_producer_Producer_abort_transaction,
                    )
                } else {
                    (
                        kafka_producer_Producer_abort_transaction,
                        kafka_producer_Producer_abort_transaction_cb,
                        kafka_producer_Producer_commit_transaction,
                    )
                };
                let started = Instant::now();
                if blocking {
                    let mut err = std::ptr::null_mut();
                    end(view, token, &raw mut err);
                    seen.lock().unwrap().push(outcome(err));
                } else {
                    end_cb(view, token, Some(record_void), (&raw const seen) as *mut c_void);
                    pump_until(view, &seen, 1);
                }
                assert!(
                    started.elapsed() < REPORT_AFTER,
                    "it returned before the callback reported ({committed} {blocking})"
                );
                let operation = format!("EndTxn({committed})");
                assert_eq!(
                    *seen.lock().unwrap(),
                    [Some((1, 0, format!("Received interrupt while awaiting {operation}")))],
                    "{committed} {blocking}"
                );
                let (this_name, other_name) = match committed {
                    true => ("commitTransaction", "abortTransaction"),
                    false => ("abortTransaction", "commitTransaction"),
                };
                let mut err = std::ptr::null_mut();
                other(view, std::ptr::null(), &raw mut err);
                assert_eq!(
                    outcome(err),
                    Some((
                        0,
                        1,
                        format!(
                            "Cannot attempt operation `{other_name}` because the previous call to `{this_name}` \
                             timed out and must be retried"
                        )
                    )),
                    "{committed} {blocking}"
                );
                let mut err = std::ptr::null_mut();
                end(view, std::ptr::null(), &raw mut err);
                assert_eq!(outcome(err), None, "the retry succeeds ({committed} {blocking})");
                assert!(started.elapsed() >= REPORT_AFTER, "after the report ({committed} {blocking})");
                kafka_producer_Producer__execute_callbacks(view);
                assert_eq!(seen.lock().unwrap().len(), 1, "exactly once");
                kafka_CancellationToken_destroy(token);
                kafka_producer_ProducerRecord_destroy(record);
                kafka_producer_KafkaProducer_destroy(producer);
            }
        }
    }
    drop(broker);
}

/// Checks a producer whose own runtime stopped before its `_destroy` still
/// answers: a `send` and a `send_cb` are refused as on a closed producer, a
/// second `close` returns, and `_destroy_err` succeeds.
///
/// # Safety
///
/// Test code: `producer` is a live `KafkaProducer` handle, destroyed here.
unsafe fn answers_after_its_runtime_stopped(
    producer: *mut crate::ffi::producer::kafka_producer::kafka_producer_KafkaProducer_t,
) {
    use crate::ffi::producer::kafka_producer::{
        kafka_producer_KafkaProducer__as_Producer, kafka_producer_KafkaProducer_destroy_err,
    };
    const CLOSED: &str = "Cannot perform operation after producer has been closed";
    // SAFETY: Per this function's `# Safety`; every other handle is destroyed once below, and
    // `sends` outlives the completion it receives, pumped here.
    unsafe {
        let view = kafka_producer_KafkaProducer__as_Producer(producer);
        assert!(client_ref(view, "view").runtime.is_retired());
        let topic = CString::new("t").unwrap();
        let record = kafka_producer_ProducerRecord_new(topic.as_ptr(), std::ptr::null());
        let mut err = std::ptr::null_mut();
        let future = kafka_producer_Producer_send(view, record, std::ptr::null(), &raw mut err);
        assert!(future.is_null());
        let refused = outcome(err).expect("refused").2;
        assert!(refused.contains(CLOSED), "{refused}");
        let sends: Seen = Mutex::new(Vec::new());
        kafka_producer_Producer_send_cb(
            view,
            record,
            std::ptr::null(),
            Some(record_send),
            (&raw const sends) as *mut c_void,
        );
        pump_until(view, &sends, 1);
        let queued = sends.lock().unwrap()[0].clone().expect("refused").2;
        assert!(queued.contains(CLOSED), "{queued}");
        let mut err = std::ptr::null_mut();
        kafka_producer_Producer_close(view, std::ptr::null(), &raw mut err);
        assert_eq!(outcome(err), None, "a second close");
        kafka_producer_ProducerRecord_destroy(record);
        let mut err = std::ptr::null_mut();
        kafka_producer_KafkaProducer_destroy_err(producer, &raw mut err);
        assert_eq!(outcome(err), None, "the destroy");
    }
}

/// A `KafkaProducer` closed from inside a delivery callback, and not closed
/// again: the close does not join its sender, and once the sender ended,
/// aborting the records it held, the producer's own runtime stops without a
/// `_destroy`; the aborted records' callbacks are queued and fire at the next
/// pump. Both closes from the callback are covered: the blocking one and
/// `close_with_timeout_cb(0)`.
#[test]
fn a_kafka_producer_closed_from_a_callback_stops_its_own_runtime_once_its_sender_ended() {
    use crate::ffi::common::release_probe::wait_stopped;
    use crate::ffi::producer::kafka_producer::kafka_producer_KafkaProducer__as_Producer;
    use crate::test_fake_broker::FakeBroker;
    const RECORDS: i32 = 3;
    const CLIENT_ID: &str = "closed-from-a-callback-then-retired";
    crate::producer::internals::shutdown_hold::register(CLIENT_ID, Duration::from_millis(500));
    // The fake broker runs on a runtime of its own and never answers a Produce: every record
    // stays in flight.
    let broker_runtime = tokio::runtime::Runtime::new().unwrap();
    let broker = broker_runtime.block_on(FakeBroker::start("fake-cluster", "t"));
    let topic = CString::new("t").unwrap();
    let small = kafka_Bytes_t::from_slice(b"v");
    let big_bytes = vec![7_u8; 4096];
    let big = kafka_Bytes_t::from_slice(&big_bytes);
    for with_cb in [false, true] {
        let counted = Counted { view: AtomicPtr::default(), fired: AtomicI32::new(0) };
        let target = CloseFromCallback { view: AtomicPtr::default(), with_cb, closed: Mutex::new(Vec::new()) };
        // SAFETY: Test code: every handle is live until destroyed; the values, `counted` and
        // `target` outlive the producer.
        unsafe {
            let producer = kafka_producer_with(
                &broker.bootstrap(),
                &[
                    ("max.request.size", "1000"),
                    ("linger.ms", "0"),
                    ("client.id", CLIENT_ID),
                ],
                std::ptr::null_mut(),
            );
            let view = kafka_producer_KafkaProducer__as_Producer(producer);
            let own = client_ref(view, "view").runtime.own_threads_for_test();
            counted.view.store(view as *mut c_void, Ordering::SeqCst);
            target.view.store(view as *mut c_void, Ordering::SeqCst);
            let record = kafka_producer_ProducerRecord_new(topic.as_ptr(), (&raw const small).cast());
            for _ in 0..RECORDS {
                let callback =
                    kafka_producer_Callback_new_async((&raw const counted) as *mut c_void, Some(count_record));
                let mut err = std::ptr::null_mut();
                let future =
                    kafka_producer_Producer_send_with_callback(view, record, callback, std::ptr::null(), &raw mut err);
                assert_eq!(outcome(err), None);
                kafka_common_KafkaFuture_destroy(future);
            }
            // Refused inside `send`: its callback, which closes, runs at the next pump.
            let too_large = kafka_producer_ProducerRecord_new(topic.as_ptr(), (&raw const big).cast());
            let callback =
                kafka_producer_Callback_new_async((&raw const target) as *mut c_void, Some(close_from_callback));
            let mut err = std::ptr::null_mut();
            let future =
                kafka_producer_Producer_send_with_callback(view, too_large, callback, std::ptr::null(), &raw mut err);
            assert_eq!(outcome(err), None);
            kafka_common_KafkaFuture_destroy(future);
            pump_until(view, &target.closed, 1);
            assert_eq!(*target.closed.lock().unwrap(), [None], "{with_cb}");
            assert_eq!(counted.fired.load(Ordering::SeqCst), 0, "the close did not join ({with_cb})");
            wait_stopped(own);
            kafka_producer_Producer__execute_callbacks(view);
            assert_eq!(
                counted.fired.load(Ordering::SeqCst),
                RECORDS,
                "the aborted records' callbacks ({with_cb})"
            );
            kafka_producer_ProducerRecord_destroy(too_large);
            kafka_producer_ProducerRecord_destroy(record);
            answers_after_its_runtime_stopped(producer);
            assert_eq!(counted.fired.load(Ordering::SeqCst), RECORDS, "none again ({with_cb})");
        }
    }
    drop(broker);
}

/// A cancelled `close`, whose force-closed sender is still held: the
/// producer's own runtime stops once the sender let go, before any
/// `_destroy`, and the records the sender aborted have their callbacks
/// queued. Both the blocking `close` and `close_with_timeout_cb` are covered.
#[test]
fn a_cancelled_kafka_producer_close_stops_its_own_runtime_once_its_sender_ended() {
    use crate::ffi::common::release_probe::wait_stopped;
    use crate::ffi::producer::kafka_producer::kafka_producer_KafkaProducer__as_Producer;
    use crate::test_fake_broker::FakeBroker;
    let broker_runtime = tokio::runtime::Runtime::new().unwrap();
    let broker = broker_runtime.block_on(FakeBroker::start("fake-cluster", "t"));
    let topic = CString::new("t").unwrap();
    let value = kafka_Bytes_t::from_slice(b"v");
    for blocking in [true, false] {
        let counted = Counted { view: AtomicPtr::default(), fired: AtomicI32::new(0) };
        let seen = Mutex::new(Vec::new());
        // SAFETY: Test code: every handle is live until destroyed; `value`, `counted` and `seen`
        // outlive the producer.
        unsafe {
            let producer = held_sender_producer(&broker, &topic, &value, &counted);
            let view = kafka_producer_KafkaProducer__as_Producer(producer);
            let own = client_ref(view, "view").runtime.own_threads_for_test();
            close_cancelled(view, blocking, &seen, &counted);
            assert!(
                !client_ref(view, "view").runtime.is_retired(),
                "the sender is still held ({blocking})"
            );
            wait_stopped(own);
            kafka_producer_Producer__execute_callbacks(view);
            assert_eq!(counted.fired.load(Ordering::SeqCst), HELD_RECORDS, "{blocking}");
            answers_after_its_runtime_stopped(producer);
        }
    }
    drop(broker);
}

/// A `get_cb` completion recording the outcome; the value, when there is
/// one, is the record's metadata, which the test does not read.
unsafe extern "C" fn record_got(_value: *mut c_void, error: *mut kafka_common_Error_t, opaque: *mut c_void) {
    // SAFETY: the completion owns `error`; `opaque` is the test's slot.
    unsafe { (*(opaque as *const Seen)).lock().unwrap().push(outcome(error)) };
}

/// Closes `view` (`blocking`, or through `close_cb` pumped until it reports)
/// and checks the close returned without an error.
///
/// # Safety
///
/// `view` must be a live producer view.
unsafe fn close_producer(view: *const kafka_producer_Producer_t, blocking: bool) {
    // SAFETY: Per this function's `# Safety`; `seen` outlives the completion, pumped here.
    unsafe {
        if blocking {
            let mut err = std::ptr::null_mut();
            kafka_producer_Producer_close(view, std::ptr::null(), &raw mut err);
            assert_eq!(outcome(err), None, "the close");
        } else {
            let seen: Seen = Mutex::new(Vec::new());
            kafka_producer_Producer_close_cb(
                view,
                std::ptr::null(),
                Some(record_void),
                (&raw const seen) as *mut c_void,
            );
            pump_until(view, &seen, 1);
            assert_eq!(*seen.lock().unwrap(), [None], "the close");
        }
    }
}

/// A `KafkaProducer` whose close joined its sender has moved to the runtime
/// of closed clients when the close returns, and its own runtime stops
/// without a `_destroy`; later calls still answer. Both the blocking `close`
/// and `close_cb` are covered.
#[test]
fn a_closed_kafka_producer_stops_its_own_runtime_before_its_destroy() {
    use crate::ffi::common::release_probe::wait_stopped;
    use crate::ffi::producer::kafka_producer::kafka_producer_KafkaProducer__as_Producer;
    for blocking in [true, false] {
        // SAFETY: Test code: the producer is live until `answers_after_its_runtime_stopped`
        // destroys it.
        unsafe {
            let producer = kafka_producer_with("127.0.0.1:1", &[], std::ptr::null_mut());
            let view = kafka_producer_KafkaProducer__as_Producer(producer);
            let own = client_ref(view, "view").runtime.own_threads_for_test();
            close_producer(view, blocking);
            assert!(
                client_ref(view, "view").runtime.is_retired(),
                "retired by the close ({blocking})"
            );
            wait_stopped(own);
            answers_after_its_runtime_stopped(producer);
        }
    }
}

/// A `MockProducer`, which has no background task, moves to the runtime of
/// closed clients when its close returns, and its own runtime stops without
/// a `_destroy`. A future it completed before the close still answers a
/// `get_cb`, a `send_cb` is refused as on a closed mock, and `_destroy_err`
/// succeeds. Both the blocking `close` and `close_cb` are covered.
#[test]
fn a_closed_mock_producer_stops_its_own_runtime_before_its_destroy() {
    use crate::ffi::common::release_probe::wait_stopped;
    use crate::ffi::producer::mock_producer::kafka_producer_MockProducer_destroy_err;
    let topic = CString::new("t").unwrap();
    for blocking in [true, false] {
        // SAFETY: Test code: every handle is live until destroyed below; `seen` and `sends`
        // outlive the completions, pumped here.
        unsafe {
            let mock = kafka_producer_MockProducer_with_auto_complete(1);
            let view = kafka_producer_MockProducer__as_Producer(mock);
            let own = client_ref(view, "view").runtime.own_threads_for_test();
            let record = kafka_producer_ProducerRecord_new(topic.as_ptr(), std::ptr::null());
            let mut err = std::ptr::null_mut();
            let future = kafka_producer_Producer_send(view, record, std::ptr::null(), &raw mut err);
            assert_eq!(outcome(err), None);
            close_producer(view, blocking);
            assert!(
                client_ref(view, "view").runtime.is_retired(),
                "retired by the close ({blocking})"
            );
            wait_stopped(own);
            let seen: Seen = Mutex::new(Vec::new());
            kafka_common_KafkaFuture_get_cb(
                future,
                std::ptr::null(),
                Some(record_got),
                (&raw const seen) as *mut c_void,
            );
            pump_until(view, &seen, 1);
            assert_eq!(*seen.lock().unwrap(), [None], "the completed record ({blocking})");
            kafka_common_KafkaFuture_destroy(future);
            let sends: Seen = Mutex::new(Vec::new());
            kafka_producer_Producer_send_cb(
                view,
                record,
                std::ptr::null(),
                Some(record_send),
                (&raw const sends) as *mut c_void,
            );
            pump_until(view, &sends, 1);
            assert_eq!(sends.lock().unwrap().len(), 1, "the send_cb answered ({blocking})");
            assert!(sends.lock().unwrap()[0].is_some(), "refused by the closed mock ({blocking})");
            kafka_producer_ProducerRecord_destroy(record);
            let mut err = std::ptr::null_mut();
            kafka_producer_MockProducer_destroy_err(mock, &raw mut err);
            assert_eq!(outcome(err), None, "the destroy ({blocking})");
        }
    }
}
