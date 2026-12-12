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

// The callback queue of a client (util.h): notify hook -> threadsafe function
// -> drain of the client's __execute_callbacks on the JS thread, the client's
// hold on Node and on its handle object, and the threadsafe function's
// teardown. It holds no Kafka logic and runs no thread of its own.
//
// Every callback the core queues for a client runs inside the drain, on the JS
// main thread, so it builds its JS values there directly. The drain runs from
// the threadsafe function's call_js (what the notify hook asked for) or by
// hand from a client call (the producer's `pump`, run by send()); drains never
// nest: a callback that calls back into the client (a send from a delivery
// callback) finds `draining` set, and so does a drain once the client's
// destroy began (`stopped`) or while the handle is finalized. The client's
// `_destroy_err` runs no callback and refuses, leaving the handle valid, while
// the client still owes one (queued, running, still to be queued by an
// operation in progress, or announced by a notify hook call in flight), while
// the notify hook runs on one of the client's threads, or when called from
// inside the client. So the handle object's finalizer runs the client's
// __execute_callbacks (cbq_last_drain) and then its destroy, and again while
// the destroy is refused, for at most CBQ_LAST_DRAIN_MS; a destroy still
// refused then is deferred (cbq_destroy_refused): the notify hook keeps
// scheduling call_js, which runs the queue and tries the destroy again,
// until it succeeds. The binding asks the core for no count.
//
// Liveness (javascript/CLAUDE.md, "Threads and liveness"): the threadsafe
// function is referenced, as Node-API creates it, while the client is open
// (from its creation until the core reports it closed, cbq_closed) or while
// one of its `_cb` calls waits for its completion (`pending`, which
// cbq_call_begin and cbq_call_end count around each call), and unreferenced
// otherwise. So an open client keeps Node running, and so does a call made on
// a closed one, until its answer ran, as Java's call returns: a closed client
// with no call waiting lets Node exit. Node-API counts neither the reference
// nor the unreference (a uv handle's ref is a flag), so the count is the
// binding's own, and cbq_hold_update is the one place that changes the
// reference. The tsfn stays alive after the close, for those answers.
//
// Collection: the queue's reference on the handle object is strong only while
// one of the client's `_cb` calls waits for its completion (`pending`), and
// weak otherwise, whether the client is closed or not. So a client nothing
// else reaches is collected, and its handle object's finalizer destroys it
// (after the last drain, or later from call_js when the core refused it),
// closed or not: the core's `_destroy` never blocks, and closes an open client
// by itself. What must keep a client alive holds
// its handle object: a call that waits, through this reference; a KafkaFuture
// still pending, through its own field (src/common/kafka_future.ts,
// `#native`); a delivery callback not run yet, through its function, whose
// closure reaches its producer. A finalizer that finds a call still waiting
// can only be an environment teardown: the client is left to the core then.
//
// The notify hook and the threadsafe function's end: replacing the hook with
// __set_callbacks_notify does not wait for a call of the old one in flight on
// another thread, so swapping in a no-op before the tsfn goes away would not
// keep such a call off a deleted tsfn (environment teardown deletes it while
// the client still runs). The hook therefore calls the tsfn only under
// `notify_mtx` and only while `notify_open`, which the JS thread clears under
// the same lock before the tsfn is released or once it is finalized: a hook
// call in flight then either finished its tsfn call or sees it closed.

#include <sched.h>
#include <stdatomic.h>
#include <time.h>

#include "util.h"

// How long the handle object's finalizer runs the queue and retries a
// refused destroy (cbq_destroy_refused) before it defers the destroy to
// call_js, so a finalizer never holds the JS thread longer.
#define CBQ_LAST_DRAIN_MS 250

// The destroys refused, and those deferred to call_js, by every client of the
// process: test-only counts (cbq_stats_put).
static atomic_long stat_destroys_refused;
static atomic_long stat_destroys_deferred;
// The callbacks the drains before a destroy ran (cbq_last_drain).
static atomic_long stat_last_drain_ran;

// Stops the notify hook from reaching the tsfn; once this returns, no hook
// call is inside napi_call_threadsafe_function. JS thread.
static void notify_close(CallbackQueue* q) {
    pthread_mutex_lock(&q->notify_mtx);
    q->notify_open = 0;
    pthread_mutex_unlock(&q->notify_mtx);
}

// The tsfn's call_js, on the JS thread: the drain the notify hook asked for,
// or, once the handle object's finalizer deferred the client's destroy, the
// client's retry of it (`retry_destroy`), which runs the queue first.
static void call_js(napi_env env, napi_value js_cb, void* context, void* data) {
    (void)js_cb;
    (void)data;
    if (env == NULL) return;
    CallbackQueue* q = (CallbackQueue*)context;
    if (q->destroy_deferred) {
        if (!q->draining) q->retry_destroy(env, q->client);
        return;
    }
    cbq_drain(env, q);
}

// The tsfn's finalizer: environment teardown, or the release in cbq_release.
// A hook call in flight finishes its tsfn call before Node deletes the tsfn.
static void tsfn_finalize(napi_env env, void* data, void* hint) {
    (void)hint;
    CallbackQueue* q = (CallbackQueue*)data;
    notify_close(q);
    q->tsfn_alive = 0;
    q->on_tsfn_finalize(env, q->client);
}

int cbq_init(napi_env env, CallbackQueue* q, const char* name, void* client, cbq_execute_fn execute,
             cbq_client_fn retry_destroy, cbq_client_fn on_tsfn_finalize) {
    q->env = env;
    q->client = client;
    q->execute = execute;
    q->retry_destroy = retry_destroy;
    q->destroy_start_ms = -1;
    q->on_tsfn_finalize = on_tsfn_finalize;
    if (pthread_mutex_init(&q->notify_mtx, NULL) != 0) {
        napi_throw_error(env, NULL, "pthread_mutex_init failed");
        return -1;
    }
    napi_value resource_name;
    // Referenced, as Node-API creates it: the client keeps Node running while
    // it is open (cbq_hold_update).
    if (napi_create_string_utf8(env, name, NAPI_AUTO_LENGTH, &resource_name) != napi_ok
        || napi_create_threadsafe_function(env, NULL, NULL, resource_name, 0, 1, q, tsfn_finalize, q, call_js,
                                           &q->tsfn) != napi_ok) {
        pthread_mutex_destroy(&q->notify_mtx);
        js_throw_last_napi_error(env, "napi_create_threadsafe_function");
        return -1;
    }
    q->tsfn_alive = 1;
    q->held = 1;
    q->open_hold = 1;
    q->pending = 0;
    q->notify_open = 1;
    return 0;
}

// The one place the tsfn is referenced or unreferenced, and the reference on
// the handle object made strong or weak. The tsfn holds Node while the client
// is open (`open_hold`) or while one of its `_cb` calls waits for its
// completion (`pending`), and the reference changes only when that answer
// does. The handle object is held strongly while a call waits, so garbage
// collection finalizes no client whose call has not been answered. The
// reference does not change once the destroy began or while the handle object
// is finalized, nor the tsfn once it is gone, or once the destroy began
// unless it was deferred: a deferred destroy holds Node no more, the client
// being collected, so the tsfn is unreferenced then. JS thread.
static void cbq_hold_update(napi_env env, CallbackQueue* q) {
    if (q->stopped && !q->destroy_deferred) return;
    int strong = q->pending > 0;
    if (!q->stopped && !q->finalizing && strong != q->self_strong && q->self_ref != NULL) {
        // A call is made through the handle object, so the reference made
        // strong here is one of a live object.
        napi_status held = strong ? napi_reference_ref(env, q->self_ref, NULL)
                                  : napi_reference_unref(env, q->self_ref, NULL);
        if (held == napi_ok) q->self_strong = strong;
    }
    if (!q->tsfn_alive) return;
    int hold = !q->destroy_deferred && (q->open_hold || q->pending > 0);
    if (hold == q->held) return;
    napi_status status = hold ? napi_ref_threadsafe_function(env, q->tsfn)
                              : napi_unref_threadsafe_function(env, q->tsfn);
    if (status == napi_ok) q->held = hold;
}

void cbq_call_begin(napi_env env, CallbackQueue* q) {
    q->pending++;
    // The call holds the handle object until its answer, and, made on a
    // closed client, Node again.
    cbq_hold_update(env, q);
}

void cbq_call_end(napi_env env, CallbackQueue* q) {
    q->pending--;
    cbq_hold_update(env, q);
}

int cbq_attach(napi_env env, CallbackQueue* q, napi_value handle) {
    // Weak: strong only while a call of the client waits (cbq_hold_update).
    NAPI_CHECK(env, napi_create_reference(env, handle, 0, &q->self_ref), -1);
    q->self_strong = 0;
    return 0;
}

void cbq_noop_notify(void* opaque) {
    (void)opaque;
}

void cbq_notify(void* opaque) {
    CallbackQueue* q = (CallbackQueue*)opaque;
    pthread_mutex_lock(&q->notify_mtx);
    if (q->notify_open) napi_call_threadsafe_function(q->tsfn, NULL, napi_tsfn_nonblocking);
    pthread_mutex_unlock(&q->notify_mtx);
}

int cbq_closed(napi_env env, CallbackQueue* q) {
    if (!q->open_hold) return 0;
    q->open_hold = 0;
    // Node may exit once no call made on the client waits for its answer (the
    // close completion running this is one, until its cbq_call_end); the tsfn
    // itself stays, for those answers.
    cbq_hold_update(env, q);
    return 1;
}

int cbq_is_closed(const CallbackQueue* q) {
    return !q->open_hold;
}

int cbq_in_flight(const CallbackQueue* q) {
    return q->pending > 0;
}

void cbq_drain(napi_env env, CallbackQueue* q) {
    if (q->stopped || q->finalizing || q->draining) return;
    // faultNext('drain'): this drain runs nothing.
    if (fault_due(FAULT_DRAIN)) return;
    kafka_common_Error_t* ffi_err = NULL;
    q->draining = 1;
    while (!q->stopped) {
        int32_t ran = q->execute(q->client, &ffi_err);
        error_warn(env, !q->finalizing, ffi_take(&ffi_err));
        if (ran <= 0) break;
    }
    q->draining = 0;
}

// Milliseconds of the calendar clock, or -1 without one.
static int64_t now_ms(void) {
    struct timespec now;
    if (timespec_get(&now, TIME_UTC) != TIME_UTC) return -1;
    return (int64_t)now.tv_sec * 1000 + now.tv_nsec / 1000000;
}

int cbq_last_drain(napi_env env, CallbackQueue* q) {
    if (q->draining) return -1;
    // faultNext('lastdrain'): this drain runs nothing, so the destroy finds
    // the callbacks still queued.
    if (fault_due(FAULT_LAST_DRAIN)) return 0;
    kafka_common_Error_t* ffi_err = NULL;
    q->draining = 1;
    for (;;) {
        int32_t ran = q->execute(q->client, &ffi_err);
        error_warn(env, !q->finalizing, ffi_take(&ffi_err));
        if (ran <= 0) break;
        atomic_fetch_add(&stat_last_drain_ran, ran);
    }
    q->draining = 0;
    return 0;
}

int cbq_destroy_refused(napi_env env, CallbackQueue* q, kafka_common_Error_t* refused) {
    atomic_fetch_add(&stat_destroys_refused, 1);
    // A refusal is the core's answer while the client still owes a callback,
    // runs the notify hook, or is inside a call: expected, not reported.
    error_discard(refused);
    // A deferred destroy, retried from call_js: the next notify retries it.
    if (q->destroy_deferred) return CBQ_DESTROY_DEFERRED;
    int64_t now = now_ms();
    if (q->destroy_start_ms < 0) q->destroy_start_ms = now;
    // Outside a drain, within the finalizer's bound: run the queue and try
    // again. Inside one, the core refuses until the drain returned. No clock,
    // or a clock gone back, counts as the bound reached. faultNext('defer'):
    // the bound is reached at once.
    if (!q->draining && now >= 0 && now >= q->destroy_start_ms && now - q->destroy_start_ms < CBQ_LAST_DRAIN_MS
        && !fault_due(FAULT_DEFER)) {
        sched_yield();
        return CBQ_DESTROY_AGAIN;
    }
    // No tsfn (an environment teardown finalized it): nothing can run the
    // queue later, so the client is left to the core.
    if (!q->tsfn_alive) return CBQ_DESTROY_LEFT;
    atomic_fetch_add(&stat_destroys_deferred, 1);
    q->destroy_deferred = 1;
    // A collected client holds Node no more.
    cbq_hold_update(env, q);
    // What the client still owes reaches call_js through the notify hook: a
    // callback queued later fires it, as does a hook call in flight. One
    // retry is scheduled here too, for once this returned (and a drain
    // around it, for a refusal from inside one), which no notify may follow:
    // a retry refused again waits for the next notify, so none spins.
    cbq_notify(q);
    return CBQ_DESTROY_DEFERRED;
}

int cbq_stats_put(napi_env env, napi_value obj) {
    return stat_put(env, obj, "destroysRefused", &stat_destroys_refused)
           || stat_put(env, obj, "destroysDeferred", &stat_destroys_deferred)
           || stat_put(env, obj, "lastDrainRan", &stat_last_drain_ran);
}

void cbq_release(napi_env env, CallbackQueue* q) {
    (void)env;
    q->stopped = 1;
    q->destroy_deferred = 0;
    notify_close(q);
    if (q->tsfn_alive) {
        q->tsfn_alive = 0;
        // Its finalizer runs later, from the event loop.
        napi_release_threadsafe_function(q->tsfn, napi_tsfn_release);
    }
}

void cbq_detach(napi_env env, CallbackQueue* q) {
    q->finalizing = 1;
    delete_ref(env, &q->self_ref);
}

void cbq_dispose(CallbackQueue* q) {
    pthread_mutex_destroy(&q->notify_mtx);
}
