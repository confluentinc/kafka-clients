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

//! The gate between a client's `_destroy` and what runs inside the client:
//! the C functions of the caller's that the client calls by itself (the notify
//! hook, a C partitioner, a C serializer or deserializer, a synchronous
//! delivery callback), and the calls of the caller's into the C API on the
//! client's handle.
//!
//! A C function enters the gate only while the client is not released,
//! counting itself as in flight in the same atomic step, and leaves it when it
//! returns. `_destroy` releases the client only when nothing is in flight, also
//! in one atomic step; otherwise it fails as a type precondition
//! (`ffi::precondition::fail`) and the client stays as it was. So it never
//! waits, and once it returned no C function of the caller's runs on a client
//! thread and none starts.
//!
//! `_destroy` also fails, the same way, on a thread that is inside the client:
//! inside one of its C functions, inside a callback it runs (from a blocking
//! call, from `__execute_callbacks` or from a blocking get of one of its
//! futures), or inside any other call into the C API on the same handle. Java
//! never collects a client while one of its calls or callbacks runs, and the
//! call around the destroy would go on with the freed handle. Each export
//! records, for the gate, the handle it was called on ([`in_call`]), so the
//! destroy can tell; destroying another client from there, or this one once
//! the call returned, is allowed.
//!
//! Each call is one atomic add in and one atomic subtract out, with no
//! allocation; a client with no C implementation there never reaches the gate.
//! Each export pushes one frame on a thread-local list, on its own stack.
//!
//! No Java counterpart (DoD #7): Java's collector frees a client only when no
//! thread uses it.

use std::cell::Cell;
use std::future::Future;
use std::ops::Range;
use std::pin::Pin;
use std::sync::atomic::{AtomicU64, Ordering};
use std::task::{Context, Poll};

use crate::common::Error;

/// The kinds of C function a client calls by itself.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum CFunction {
    /// The hook registered with `__set_callbacks_notify`.
    NotifyHook = 0,
    /// A C `Partitioner`.
    Partitioner = 1,
    /// A C `Serializer`.
    Serializer = 2,
    /// A C `Deserializer`.
    Deserializer = 3,
    /// A synchronous C delivery `Callback`, which the producer calls where
    /// the record completes (`ffi::producer::callback`).
    DeliveryCallback = 4,
    /// A synchronous C `KafkaFuture.BaseFunction`, which runs on the thread
    /// that completes its future (`ffi::kafka_future`).
    FutureFunction = 5,
}

/// Bits of [`ClientGate::state`] per kind: each kind counts its calls in
/// flight in its own field, so a failed destroy can name them.
const FIELD_BITS: u32 = 10;
const FIELD_MASK: u64 = (1 << FIELD_BITS) - 1;
/// Set once the client is released.
const RELEASED: u64 = 1 << 63;
const KINDS: [CFunction; 6] = [
    CFunction::NotifyHook,
    CFunction::Partitioner,
    CFunction::Serializer,
    CFunction::Deserializer,
    CFunction::DeliveryCallback,
    CFunction::FutureFunction,
];
// Every kind's count fits below the `RELEASED` bit.
const _: () = assert!(KINDS.len() as u32 * FIELD_BITS < 63);

impl CFunction {
    fn unit(self) -> u64 {
        1 << (self as u32 * FIELD_BITS)
    }

    fn name(self) -> &'static str {
        match self {
            Self::NotifyHook => "notify hook",
            Self::Partitioner => "partitioner",
            Self::Serializer => "serializer",
            Self::Deserializer => "deserializer",
            Self::DeliveryCallback => "delivery callback",
            Self::FutureFunction => "future function",
        }
    }
}

/// The kinds counted in `state`, as a list for an error message.
fn kinds_in(state: u64) -> String {
    KINDS
        .iter()
        .filter(|kind| (state >> (**kind as u32 * FIELD_BITS)) & FIELD_MASK != 0)
        .map(|kind| kind.name())
        .collect::<Vec<_>>()
        .join(", ")
}

/// The error of a `_destroy` (`export`) refused because C functions of the
/// caller's, the ones counted in `state`, run on the client's threads.
fn function_runs(export: &str, state: u64) -> Error {
    Error::local_illegal_state(format!(
        "{export} called while a function of the caller's runs on one of the client's threads ({}): a client may be \
         destroyed only when none of its functions runs, so destroy it once that function returned",
        kinds_in(state)
    ))
}

/// One call into the C API on the current thread ([`in_call`]).
struct CallFrame {
    /// The export.
    name: &'static str,
    /// The address of the handle it was called on (its `self_`), 0 for none.
    handle: usize,
    /// The gate of a client the call works on through another handle (a
    /// `ConsumerHandle`), 0 for none ([`mark_call_on`]).
    client: Cell<usize>,
    /// The call this one runs inside, null for the outermost.
    outer: *const CallFrame,
}

thread_local! {
    /// The gate the current thread is innermost inside (its address) and what
    /// the calls of this thread add to its state.
    static ENTERED: Cell<(usize, u64)> = const { Cell::new((0, 0)) };

    /// The innermost call into the C API on the current thread.
    static CALLS: Cell<*const CallFrame> = const { Cell::new(std::ptr::null()) };
}

/// Runs `body`, the body of the export `name` called on the handle at
/// `handle` (0 for an export without one), as a call into the C API on the
/// current thread, so a `_destroy` of that client inside it fails
/// ([`ClientGate::release`]); `ffi_guard` runs every export through it.
#[inline]
pub(crate) fn in_call<R>(name: &'static str, handle: usize, body: impl FnOnce() -> R) -> R {
    struct Restore(*const CallFrame);
    impl Drop for Restore {
        #[inline]
        fn drop(&mut self) {
            CALLS.with(|calls| calls.set(self.0));
        }
    }
    let frame = CallFrame { name, handle, client: Cell::new(0), outer: CALLS.with(Cell::get) };
    CALLS.with(|calls| calls.set(&frame));
    let _restore = Restore(frame.outer);
    body()
}

/// Whether the current thread is inside a call into the C API ([`in_call`]),
/// on any handle: a thread of the caller's, not one of a client's own.
pub(crate) fn is_in_call() -> bool {
    !CALLS.with(Cell::get).is_null()
}

/// Whether the innermost call on the current thread is an `_err` twin, the
/// form `confluent_kafka_bindings.h` declares: it reports a failed type
/// precondition through `out_err`, where the entry point itself, the form
/// `confluent_kafka.h` declares, aborts the process.
pub(crate) fn in_err_twin() -> bool {
    let innermost = CALLS.with(Cell::get);
    // SAFETY: As in `mark_call_on`: a non-null `innermost` is the frame of a call still running on
    // this thread, so it is alive.
    !innermost.is_null() && unsafe { &*innermost }.name.ends_with("_err")
}

/// Records that the innermost call on the current thread works on the client
/// whose gate is `gate`, through a handle other than the client's own (a
/// `ConsumerHandle`), so a `_destroy` of that client inside it fails too.
pub(crate) fn mark_call_on(gate: &ClientGate) {
    let innermost = CALLS.with(Cell::get);
    if !innermost.is_null() {
        // SAFETY: `innermost` is the frame of a call still running on this thread (`in_call` sets
        // it for its body's duration, on its own stack, and restores the outer one before the frame
        // is gone), so it is alive; `client` is a `Cell`, written through a shared reference.
        unsafe { &*innermost }.client.set(gate.address());
    }
}

/// The addresses a class handle covers: its own and its views', which are
/// addresses of its fields ([`ClientGate::release`]).
pub(crate) fn handle_range<T>(handle: &T) -> Range<usize> {
    let start = handle as *const T as usize;
    start..start + std::mem::size_of::<T>().max(1)
}

/// The innermost call on the current thread on the client whose gate is at
/// `gate` and whose handle covers the addresses `handle` (its views are inside
/// it), other than `export` (the destroy itself) and its `_err` twin.
fn call_on(gate: usize, handle: &Range<usize>, export: &str) -> Option<&'static str> {
    let mut frame = CALLS.with(Cell::get);
    while !frame.is_null() {
        // SAFETY: As in `mark_call_on`: every frame on the list belongs to a call still running on
        // this thread, which outlives its inner calls, so each `outer` link points at a live frame.
        let call = unsafe { &*frame };
        let own = call.name.strip_suffix("_err").unwrap_or(call.name) == export;
        if !own && (handle.contains(&call.handle) || call.client.get() == gate) {
            return Some(call.name);
        }
        frame = call.outer;
    }
    None
}

/// One client's gate (see the module docs).
#[derive(Debug, Default)]
pub(crate) struct ClientGate {
    /// The [`RELEASED`] bit and one count per [`CFunction`] of the calls in
    /// flight.
    state: AtomicU64,
}

/// A call inside the gate: leaves it when dropped.
pub(crate) struct Entered<'a> {
    gate: &'a ClientGate,
    unit: u64,
    saved: (usize, u64),
}

impl Drop for Entered<'_> {
    fn drop(&mut self) {
        ENTERED.with(|entered| entered.set(self.saved));
        self.gate.state.fetch_sub(self.unit, Ordering::Release);
    }
}

impl ClientGate {
    pub(crate) fn new() -> Self {
        Self::default()
    }

    fn address(&self) -> usize {
        self as *const Self as usize
    }

    /// Enters the gate for a call of `function`: `None` once the client is
    /// released, when the function must not be called.
    #[inline]
    pub(crate) fn enter(&self, function: CFunction) -> Option<Entered<'_>> {
        let unit = function.unit();
        if self.state.fetch_add(unit, Ordering::Acquire) & RELEASED != 0 {
            self.state.fetch_sub(unit, Ordering::Relaxed);
            return None;
        }
        let address = self.address();
        let saved = ENTERED.with(|entered| {
            let saved = entered.get();
            let own = if saved.0 == address { saved.1 } else { 0 };
            entered.set((address, own + unit));
            saved
        });
        Some(Entered { gate: self, unit, saved })
    }

    /// Releases the client for `export`, its `_destroy` called on the handle
    /// covering the addresses `handle`, when nothing runs inside the client:
    /// no C function of the caller's on any thread, and on the current thread
    /// no other call on the client (an export on `handle` or marked by
    /// [`mark_call_on`]) and no callback of the client's, which
    /// `running_callback` says. Otherwise returns the `IllegalStateError`
    /// saying what runs, and the client stays unreleased.
    pub(crate) fn release(&self, export: &str, handle: Range<usize>, running_callback: bool) -> Result<(), Error> {
        self.check_outside(export, &handle, running_callback)?;
        match self.state.compare_exchange(0, RELEASED, Ordering::AcqRel, Ordering::Acquire) {
            Ok(_) => Ok(()),
            Err(state) if state & RELEASED != 0 => Ok(()),
            Err(state) => Err(function_runs(export, state)),
        }
    }

    /// The part of [`release`](Self::release) about the other threads, without
    /// the release: fails while a C function of the caller's runs on one of
    /// the client's threads. It changes nothing, and one may start right
    /// after it, which `release` then refuses.
    pub(crate) fn check_no_function_runs(&self, export: &str) -> Result<(), Error> {
        let state = self.state.load(Ordering::Acquire);
        if state & !RELEASED != 0 {
            Err(function_runs(export, state))
        } else {
            Ok(())
        }
    }

    /// The part of [`release`](Self::release) about the calling thread: fails
    /// while it is inside a C function of the caller's that the client runs,
    /// inside another call on the client, or inside one of its callbacks
    /// (`running_callback`). It changes nothing.
    pub(crate) fn check_outside(
        &self,
        export: &str,
        handle: &Range<usize>,
        running_callback: bool,
    ) -> Result<(), Error> {
        const AFTER: &str = "a client may not be destroyed from inside one of its own calls, callbacks or \
                             functions: destroy it once that call returned";
        let address = self.address();
        let own = ENTERED.with(|entered| {
            let (gate, own) = entered.get();
            if gate == address { own } else { 0 }
        });
        if own != 0 {
            return Err(Error::local_illegal_state(format!(
                "{export} called from inside the client's {}: {AFTER}",
                kinds_in(own)
            )));
        }
        if let Some(call) = call_on(address, handle, export) {
            return Err(Error::local_illegal_state(format!(
                "{export} called from inside {call} on the same client: {AFTER}"
            )));
        }
        if running_callback {
            return Err(Error::local_illegal_state(format!(
                "{export} called from inside one of the client's callbacks: {AFTER}"
            )));
        }
        Ok(())
    }

    /// Whether [`release`](Self::release) succeeded.
    pub(crate) fn is_released(&self) -> bool {
        self.state.load(Ordering::Acquire) & RELEASED != 0
    }
}

/// The future `start()` returns, made on its first poll inside `gate`: the
/// call of `start` calls a C function of the caller's (a C serializer or
/// deserializer starts at once, then waits for its report), the later polls
/// call none. When the client is released by then, `start` is not called and
/// the output is `refused()`. With no gate (a built-in implementation),
/// `start` is called on the first poll as is.
///
/// A struct rather than an `async fn`, so the wrapper adds a few bytes to the
/// future and keeps a client's per-record calls within `InlineFuture`'s
/// buffer (CLAUDE.md §13).
pub(crate) struct CallInside<'g, S, F, R> {
    gate: Option<&'g ClientGate>,
    function: CFunction,
    state: CallState<S, F, R>,
}

enum CallState<S, F, R> {
    Start(S, R),
    Running(F),
    Gone,
}

impl<'g, S: FnOnce() -> F, F: Future, R: FnOnce() -> F::Output> CallInside<'g, S, F, R> {
    pub(crate) fn new(gate: Option<&'g ClientGate>, function: CFunction, start: S, refused: R) -> Self {
        Self { gate, function, state: CallState::Start(start, refused) }
    }
}

impl<S: FnOnce() -> F, F: Future, R: FnOnce() -> F::Output> Future for CallInside<'_, S, F, R> {
    type Output = F::Output;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<F::Output> {
        // SAFETY: Only the `Running` future is pinned, structurally: it is made in place and never
        // moved out of `self` until it is dropped in place (`Gone` replaces it only once it
        // completed, and the drop of `self` drops it where it is); `Start` holds nothing pinned, so
        // replacing it is not a move of pinned data.
        let this = unsafe { self.get_unchecked_mut() };
        if matches!(this.state, CallState::Start(..)) {
            let CallState::Start(start, refused) = std::mem::replace(&mut this.state, CallState::Gone) else {
                unreachable!("checked above");
            };
            let _entered = match this.gate {
                Some(gate) => match gate.enter(this.function) {
                    Some(entered) => Some(entered),
                    None => return Poll::Ready(refused()),
                },
                None => None,
            };
            this.state = CallState::Running(start());
            let CallState::Running(future) = &mut this.state else {
                unreachable!("set above")
            };
            // SAFETY: As above: the future was just made in place and is not moved.
            return unsafe { Pin::new_unchecked(future) }.poll(cx);
        }
        let CallState::Running(future) = &mut this.state else {
            panic!("CallInside polled after it completed");
        };
        // SAFETY: As above: `future` stays where it was made while `self` is pinned.
        unsafe { Pin::new_unchecked(future) }.poll(cx)
    }
}

#[cfg(test)]
mod tests {
    use std::sync::{Arc, Barrier};

    use super::*;

    const NONE: Range<usize> = 0..0;

    #[test]
    fn release_fails_while_another_thread_is_inside_and_succeeds_after() {
        let gate = Arc::new(ClientGate::new());
        let inside = Arc::new(Barrier::new(2));
        let leave = Arc::new(Barrier::new(2));
        let worker = {
            let (gate, inside, leave) = (Arc::clone(&gate), Arc::clone(&inside), Arc::clone(&leave));
            std::thread::spawn(move || {
                let entered = gate.enter(CFunction::Partitioner).expect("not released");
                inside.wait();
                leave.wait();
                drop(entered);
            })
        };
        inside.wait();
        let error = gate.release("kafka_producer_KafkaProducer_destroy", NONE, false).unwrap_err();
        assert!(error.is_local_illegal_state_error());
        assert!(
            error.to_string().contains(
                "kafka_producer_KafkaProducer_destroy called while a function of the caller's runs on one of \
                 the client's threads (partitioner): a client may be destroyed only when none of its functions \
                 runs, so destroy it once that function returned"
            ),
            "{error}"
        );
        assert!(!gate.is_released());
        leave.wait();
        worker.join().unwrap();
        gate.release("d", NONE, false).unwrap();
        assert!(gate.is_released());
        assert!(gate.enter(CFunction::Serializer).is_none(), "nothing enters after the release");
    }

    #[test]
    fn release_fails_inside_the_clients_own_function() {
        let gate = ClientGate::new();
        let outer = gate.enter(CFunction::NotifyHook).unwrap();
        let inner = gate.enter(CFunction::Serializer).unwrap();
        let message = gate.release("x_destroy", NONE, false).unwrap_err().to_string();
        assert!(
            message.contains(
                "x_destroy called from inside the client's notify hook, serializer: a client may not be \
                 destroyed from inside one of its own calls, callbacks or functions: destroy it once that call \
                 returned"
            ),
            "{message}"
        );
        assert!(!gate.is_released());
        drop(inner);
        assert!(gate.release("x_destroy", NONE, false).is_err(), "still inside the hook");
        drop(outer);
        gate.release("x_destroy", NONE, false).expect("nothing runs any more");
        assert_eq!(gate.state.load(Ordering::SeqCst), RELEASED, "every call left");
    }

    #[test]
    fn another_clients_function_does_not_count() {
        let (gate, other) = (ClientGate::new(), ClientGate::new());
        let hook = other.enter(CFunction::NotifyHook).unwrap();
        gate.release("x_destroy", NONE, false).expect("inside another client's hook");
        drop(hook);
    }

    #[test]
    fn release_fails_inside_a_call_on_the_same_handle() {
        let gate = ClientGate::new();
        let handle = 0x1000..0x1040;
        let message = in_call("x_flush", 0x1010, || {
            in_call("x_destroy_err", 0x1000, || gate.release("x_destroy", handle.clone(), false))
                .unwrap_err()
                .to_string()
        });
        assert!(
            message.contains(
                "x_destroy called from inside x_flush on the same client: a client may not be destroyed from \
                 inside one of its own calls, callbacks or functions: destroy it once that call returned"
            ),
            "{message}"
        );
        assert!(!gate.is_released());
        in_call("y_flush", 0x2000, || {
            in_call("x_destroy", 0x1000, || gate.release("x_destroy", handle.clone(), false))
        })
        .expect("inside a call on another client");
    }

    #[test]
    fn release_fails_inside_a_call_marked_as_working_on_the_client() {
        let gate = ClientGate::new();
        let refused = in_call("x_ConsumerHandle_commit_sync", 0x9000, || {
            mark_call_on(&gate);
            in_call("x_destroy", 0x1000, || gate.release("x_destroy", 0x1000..0x1040, false))
        });
        assert!(
            refused
                .unwrap_err()
                .to_string()
                .contains("from inside x_ConsumerHandle_commit_sync")
        );
        gate.release("x_destroy", 0x1000..0x1040, false).expect("the call returned");
    }

    #[test]
    fn release_fails_inside_a_callback_of_the_client() {
        let gate = ClientGate::new();
        let message = gate.release("x_destroy", NONE, true).unwrap_err().to_string();
        assert!(
            message.contains("x_destroy called from inside one of the client's callbacks"),
            "{message}"
        );
        assert!(!gate.is_released());
    }

    #[test]
    fn the_failure_names_every_kind_in_flight() {
        let gate = Arc::new(ClientGate::new());
        let ready = Arc::new(Barrier::new(2));
        let done = Arc::new(Barrier::new(2));
        let worker = {
            let (gate, ready, done) = (Arc::clone(&gate), Arc::clone(&ready), Arc::clone(&done));
            std::thread::spawn(move || {
                let a = gate.enter(CFunction::NotifyHook).unwrap();
                let b = gate.enter(CFunction::Deserializer).unwrap();
                ready.wait();
                done.wait();
                drop((b, a));
            })
        };
        ready.wait();
        let message = gate.release("x_destroy", NONE, false).unwrap_err().to_string();
        assert!(message.contains("(notify hook, deserializer)"), "{message}");
        done.wait();
        worker.join().unwrap();
    }

    #[tokio::test]
    async fn call_inside_does_not_start_the_call_once_released() {
        let gate = ClientGate::new();
        let ran = CallInside::new(Some(&gate), CFunction::Serializer, || async { Some(7) }, || None).await;
        assert_eq!(ran, Some(7));
        gate.release("d", NONE, false).unwrap();
        let polled = std::cell::Cell::new(false);
        let skipped = CallInside::new(
            Some(&gate),
            CFunction::Serializer,
            || {
                polled.set(true);
                async { Some(()) }
            },
            || None,
        )
        .await;
        assert_eq!(skipped, None);
        assert!(!polled.get());
    }
}
