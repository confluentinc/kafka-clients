# Copyright 2025 Confluent Inc.
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

"""State and helpers shared by the FFI-backed producers (private).

``Producer`` / ``KafkaProducer`` and ``AsyncProducer`` / ``AsyncKafkaProducer``
call the C FFI through the C extension (``_confluentkafka``). Every operation
uses the C API's queued ``_cb`` form (CLAUDE.md §4, "Async variants of blocking
methods"): a send is ``kafka_producer_Producer_send_with_callback_cb``,
which hands the record to the producer on the calling thread when it can take
it at once and otherwise queues it on the core's submission task, which gives a
record it still cannot hand over a task of its own to wait on; a flush, close
or transaction-control call is its ``_cb`` twin. The completions -- the
``Callback`` of each record, the handover of each record that waited and the
result of each operation -- are queued in the client's callback vector and run
by whoever calls ``kafka_producer_Producer__execute_callbacks``: the sync
producer's completion thread, or the event loop of the async producer, which
the ``__set_callbacks_notify`` hook wakes (the hook only schedules, never runs a
callback). The handover of a record taken, or refused, at once is reported on
the calling thread instead, inside the send. Both families reuse the same
entry points: a record's completion completes the same Python state (a
``_FutureState``: a ``_KafkaFutureImpl`` on the sync producer, the record's
own future on the asyncio one), and they differ only in the future ``send()``
hands out over it (``KafkaFuture`` / ``AsyncKafkaFuture``) and where the
user's callback
runs (CLAUDE.md, Python Binding Conventions, Futures, Implementation over the
FFI and Threads and callbacks).

Backpressure is Java's: ``send()`` returns only once its record is with the
producer, as Java's returns once ``doSend`` appended it. The C API's send
runs the producer's ``try_send`` on the calling thread first and takes the
record at once in the common case (its topic's metadata known, the buffer with
room). Otherwise the record is queued for the submission task, which hands it
to the producer on a task of its own, where the metadata wait and the wait for
``buffer.memory`` space are bounded by ``max.block.ms``, as in Java. ``send()``
waits for that handover on an internal future, which the handover completion
resolves, then returns the record's own future, which the record's delivery
callback completes, or raises what Java's ``doSend`` rethrows. So one caller's
records reach the producer in sending order, a record not yet in the buffer
has a caller waiting for it, at most one per sending thread or task, and each
waits at most ``max.block.ms`` whatever the number of callers, as with Java's
blocking ``send()``. The wait is on a core task, not in a blocking native
call: a sync ``send()`` sees Ctrl+C, raising it once the record is handed
over, and an async one does not block its loop.
"""

from __future__ import annotations

import logging
import threading
import time
import weakref
from collections.abc import Callable, Mapping
from typing import TYPE_CHECKING, Any, Protocol, cast

import _confluentkafka as _lib  # type: ignore[import-not-found]

from confluent_kafka._args import MISSING
from confluent_kafka._kwargs import SERIALIZER_NAMES, serde_caller

from confluent_kafka._config import duration_to_ms, prepare
from confluent_kafka._errors import from_ffi_error
from confluent_kafka._lifetime import attach_destroy
from confluent_kafka._preview import log_preview_warning
# The slice waits live in the shared ``_wait`` module; re-exported for the producers.
from confluent_kafka._wait import WAIT_SLICE_S as WAIT_SLICE_S
from confluent_kafka._wait import result_sliced as result_sliced
from confluent_kafka._wait import wait_sliced as wait_sliced
from confluent_kafka.common.errors.timeout_error import TimeoutError as KafkaTimeoutError
from confluent_kafka.common.kafka_error import KafkaError
from confluent_kafka.common.metric_name import MetricName
from confluent_kafka.common.node import Node
from confluent_kafka.common.partition_info import PartitionInfo
from confluent_kafka.common.serialization import bytes_serializer
from confluent_kafka.common.serialization._supply import close_if_defined, resolve_serde
from confluent_kafka.illegal_state_error import IllegalStateError
from confluent_kafka.unsupported_operation_error import UnsupportedOperationError

if TYPE_CHECKING:
    from confluent_kafka import Duration
    from confluent_kafka.common import TopicPartition
    from confluent_kafka.common.kafka_future import _FutureState
    from confluent_kafka.common.metric import Metric
    from confluent_kafka.common.serialization import Serializer
    from confluent_kafka.consumer import ConsumerGroupMetadata, OffsetAndMetadata

    from .producer_record import ProducerRecord

_LOG = logging.getLogger("confluent_kafka.producer")

# Java's KafkaProducer.throwIfProducerClosed() message.
CLOSED_MESSAGE = "Cannot perform operation after producer has been closed"

# Java's KafkaProducer.flush() message for a flush from a delivery callback.
FLUSH_IN_CALLBACK_MESSAGE = ("KafkaProducer.flush() invocation inside a callback is not "
                             "permitted because it may lead to deadlock.")

def _construct_failure(exc: Exception) -> BaseException:
    """Java's ``KafkaException("Failed to construct kafka producer", t)`` for a
    serializer the config route fails to build or configure."""
    from confluent_kafka.common.kafka_error import KafkaError

    return KafkaError(message="Failed to construct kafka producer", cause=exc)

# A ConsumerGroupMetadata without the core's handle (a mock consumer's): the
# FFI takes only the handle, so the binding cannot send it.
NO_GROUP_METADATA_HANDLE_MESSAGE = ("Only a KafkaConsumer's group_metadata() can be sent to "
                                    "a KafkaProducer; this one comes from a mock consumer")

# Java's ProducerConfig keys of a serializer given through the config route.
_KEY_SERIALIZER = "key.serializer"
_VALUE_SERIALIZER = "value.serializer"

# Java's close() is close(Duration.ofMillis(Long.MAX_VALUE)).
LONG_MAX_VALUE = (1 << 63) - 1

# Java's RecordAccumulator.append() message for a send that races close.
CLOSED_WHILE_SENDING_MESSAGE = "Producer closed while send in progress"


def closed_while_sending() -> KafkaError:
    """What a send raises when ``close()`` began while it ran, as Java's
    ``RecordAccumulator.append`` throws ``KafkaException("Producer closed while
    send in progress")``. Built only then, so a send that goes through
    allocates no error."""
    return KafkaError(message=CLOSED_WHILE_SENDING_MESSAGE)

# ProducerConfig.MAX_BLOCK_MS_CONFIG and its default (60 s).
_MAX_BLOCK_MS = "max.block.ms"
_DEFAULT_MAX_BLOCK_MS = 60000

# The message of a wait from a delivery callback that ran out of max.block.ms:
# the completion it waits for can only run on the thread the callback blocks.
CALLBACK_WAIT_TIMEOUT_MESSAGE = ("Timeout expired after {ms}ms while awaiting {operation} from "
                                 "a send() callback, which blocks the producer's completion "
                                 "thread")


class _SnapshotMetric:
    """A point-in-time metric value returned from ``metrics()``: the
    ``Metric`` protocol over the ``MetricName`` and the value the FFI read
    (``metric_value()`` is Java's ``Object``)."""

    __slots__ = ("_name", "_value")

    def __init__(self, name: MetricName, value: object) -> None:
        self._name = name
        self._value = value

    def metric_name(self) -> MetricName:
        return self._name

    def metric_value(self) -> Any:
        return self._value


def to_metrics_map(raw: list[dict[str, Any]] | None) -> dict[MetricName, Metric]:
    """``dict[MetricName, Metric]`` from the FFI metrics snapshot, a list of
    ``{name, group, description, tags, value, kind}`` dicts (the key is the
    whole ``MetricName``, as Java's ``Map<MetricName, Metric>``)."""
    out: dict[MetricName, Metric] = {}
    for entry in raw or ():
        name = MetricName(name=entry["name"], group=entry["group"],
                          description=entry["description"], tags=entry["tags"])
        out[name] = _SnapshotMetric(name, entry["value"])
    return out


def _to_node(raw: tuple[int, str, int, str | None]) -> Node:
    return Node(id=raw[0], host=raw[1], port=raw[2], rack=raw[3])


def to_partition_info(raw: tuple[Any, ...]) -> PartitionInfo:
    topic, partition, leader, replicas, isr, offline = raw
    return PartitionInfo(
        topic=topic,
        partition=partition,
        leader=None if leader is None else _to_node(leader),
        replicas=tuple(_to_node(n) for n in replicas),
        in_sync_replicas=tuple(_to_node(n) for n in isr),
        offline_replicas=tuple(_to_node(n) for n in offline),
    )


def offsets_to_spec(
        offsets: Mapping[TopicPartition, OffsetAndMetadata] | None
) -> list[tuple[str, int, int, int, str]] | None:
    """``{TopicPartition: OffsetAndMetadata}`` as the ``(topic, partition,
    offset, leader_epoch, metadata)`` tuples the FFI takes (a missing leader
    epoch is -1); a ``None`` map stays ``None``, which the FFI receives as
    ``NULL`` and answers with Java's error."""
    if offsets is None:
        return None
    return [(tp.topic(), tp.partition(), oam.offset(),
             -1 if oam.leader_epoch() is None else cast(int, oam.leader_epoch()),
             oam.metadata())
            for tp, oam in offsets.items()]


def group_metadata_handle(group_metadata: ConsumerGroupMetadata | None) -> object:
    """The core's handle a ``KafkaConsumer``'s ``group_metadata()`` carries,
    which the FFI takes in place of the four fields; a ``None`` stays ``None``,
    which the FFI receives as ``NULL`` and answers with Java's
    ``IllegalArgumentError``. Metadata without one (a mock consumer's) raises
    ``UnsupportedOperationError``, as the FFI has no constructor to build a
    handle from the fields; Java sends any ``ConsumerGroupMetadata``."""
    if group_metadata is None:
        return None
    native = group_metadata._native
    if native is None:
        raise UnsupportedOperationError(message=NO_GROUP_METADATA_HANDLE_MESSAGE)
    return native


def close_timeout_ms(timeout: Duration) -> int | None:
    """``close(Duration)``'s timeout in milliseconds (``None`` for ``close()``,
    the timeout left out, ``MISSING``); a negative one raises
    ``IllegalArgumentError`` with Java's message before anything else, as
    ``KafkaProducer.close(Duration, boolean)`` does, and a ``None`` is Java's
    null ``Duration``, whose ``timeout.toMillis()`` throws (``TypeError``)."""
    if timeout is MISSING:
        return None
    if timeout is None:
        raise TypeError("timeout must not be None")
    return duration_to_ms(timeout, default_ms=0)


def serialize(serializer: Callable[..., object], topic: str, data: object,
              headers: object) -> bytes | None:
    """One serializer call, Java's ``serialize(topic, headers, data)``, through
    the positional caller ``_kwargs.serde_caller`` chose for the serializer:
    a ``None`` ``data`` is passed too (the serializer decides what Java's null
    maps to), and a ``None`` result is a null key or value."""
    out = serializer(topic, data, headers)
    if out is None or type(out) is bytes:
        return out
    if isinstance(out, (bytes, bytearray, memoryview)):
        return bytes(out)
    raise TypeError(f"a serializer must return bytes or None, not {type(out).__name__}")


# The messages of the errors Java's KafkaProducer#doSend throws before the
# record reaches the accumulator (throwIfProducerClosed, and its relabelling of
# a close racing the metadata wait) whose classes it also throws after the
# append, from TransactionManager#maybeAddPartition.
_CLOSED_MESSAGES = frozenset((
    "Cannot perform operation after producer has been closed",
    "Producer closed while send in progress",
))


def callback_owed(error: BaseException) -> bool:
    """Whether the core still owes the callback of a record whose ``send()``
    raised ``error``, as Java's ``KafkaProducer#doSend`` decides it: only a
    record that reached the accumulator before ``maybeAddPartition`` threw
    (an ``IllegalStateError`` for a send out of order with the transactional
    API, the bare ``KafkaError`` of a producer in an error state) completes
    with its batch, its callback firing then. A record rejected before the
    append (a closed producer, an interrupt, a serialization, bootstrap
    resolution or partition error) never fires it. The C API does not say
    which happened (the callback registration is consumed either way), so the
    error decides: those two classes, other than a closed producer's."""
    if type(error) is not IllegalStateError and type(error) is not KafkaError:
        return False
    return str(error) not in _CLOSED_MESSAGES


def raise_if_error(error: int) -> None:
    """Raise the typed error of an OWNED FFI error handle (0 is success)."""
    if error:
        raise from_ffi_error(error)


def free_error(error: int) -> None:
    """Free an OWNED FFI error handle nobody raises (0 is none)."""
    if error:
        _lib.KafkaError_destroy(error)


def wait_futures(futures: list[_FutureState[Any]]) -> None:
    """Wait (as :func:`wait_sliced`) until every record future of ``futures``
    (the Python state under each ``KafkaFuture`` a ``send()`` returned) is
    done: the internal wait of ``flush()`` and ``commit_transaction()``, never
    a public ``get()``."""
    if not futures:
        return
    all_done = threading.Event()
    lock = threading.Lock()
    remaining = len(futures)

    def one_done(_future: _FutureState[Any]) -> None:
        nonlocal remaining
        with lock:
            remaining -= 1
            last = remaining == 0
        if last:
            all_done.set()

    for future in futures:
        future._add_listener(one_done)
    wait_sliced(all_done)


class Completion:
    """The completion of one queued (``_cb``) operation, waited for on the
    calling thread: the extension calls it with the operation's payload (one
    OWNED error handle, or a list and one) from the thread that runs the
    producer's callbacks, and :meth:`wait` returns that payload.

    ``free`` releases a payload nobody takes: one that arrives after the wait
    gave up, or that an interrupted wait leaves behind."""

    __slots__ = ("_done", "_lock", "_payload", "_abandoned", "_free")

    def __init__(self, free: Callable[[tuple[Any, ...]], None]) -> None:
        self._done = threading.Event()
        self._lock = threading.Lock()
        self._payload: tuple[Any, ...] | None = None
        self._abandoned = False
        self._free = free

    def __call__(self, *payload: Any) -> None:
        with self._lock:
            if self._abandoned:
                abandoned = True
            else:
                abandoned = False
                self._payload = payload
        if abandoned:
            self._free(payload)
        else:
            self._done.set()

    def wait(self, deadline: float | None = None,
             on_interrupt: Callable[[], None] | None = None) -> tuple[Any, ...] | None:
        """The payload, waited for in slices (see :func:`wait_sliced`); ``None``
        when ``deadline`` passed first, the late payload then being freed. A
        Ctrl+C is raised once the payload is in, which is then freed."""
        try:
            arrived = wait_sliced(self._done, deadline, on_interrupt)
        except KeyboardInterrupt:
            with self._lock:
                payload, self._payload = self._payload, None
            if payload is not None:
                self._free(payload)
            raise
        with self._lock:
            if not arrived and self._payload is None:
                self._abandoned = True
                return None
            payload, self._payload = self._payload, None
        return payload


def free_error_payload(payload: tuple[Any, ...]) -> None:
    """Free the ``(error,)`` payload of a void operation."""
    free_error(payload[-1])


def _closed_error() -> IllegalStateError:
    """The error of a call on a closed producer (``_use()``)."""
    return IllegalStateError(message=CLOSED_MESSAGE)


class _Use(Protocol):
    """One call into the native producer (the extension's ``Use``): while it
    runs, ``close()`` does not end (see ``_ProducerState``). It is
    taken and ended in the C extension, under the C lock, so a
    ``KeyboardInterrupt`` can neither leave it counted nor the lock held
    (CLAUDE.md, Python Binding Conventions, Implementation over the FFI)."""

    def __enter__(self) -> Any: ...

    def __exit__(self, *exc: object) -> None: ...


class _ProducerState:
    """The native producer handle, its serializers and the closed flag.

    The handle lives until the producer is collected: its ``weakref.finalize``
    destroys it then (``_lifetime``), never ``close()``. The producer is
    thread-safe: every native call runs inside ``_use()``, which counts it under
    ``_lifecycle_lock`` and refuses to start once ``_closed`` is set. ``close()`` sets
    ``_closed`` under the same lock (so exactly one ``close()`` closes the
    producer), and once it has closed, waits for the calls in flight to end
    and runs every callback still owed (:meth:`_settle`, :meth:`_retire`). A
    use covers only the native call itself, never a wait for a completion, so a
    ``close()`` from a delivery callback waits for nothing that the callback's
    thread must first run. The one native call that waits in the core is a
    ``send()`` from a delivery callback (see ``Producer.send``), which the
    core's close wakes.

    Keep-alive: each record sent holds the producer through its completion,
    which the extension's delivery context keeps until the record's callback
    has fired, so a producer dropped with records in
    flight still delivers them and completes their futures and callbacks, as
    Java's I/O thread does; the producer's own threads and event-loop
    callbacks hold it weakly, so an idle producer, closed or not, is collected.
    """

    def __init__(self) -> None:
        self._c_producer: int = 0
        self._closed = False
        # The lifecycle lock is the C RLock, taken directly (never through the
        # Condition's Python-level __enter__ / __exit__, where a Ctrl+C could
        # leave it held); the Condition over it only waits and wakes.
        self._lifecycle_lock = threading.RLock()
        self._lifecycle = threading.Condition(self._lifecycle_lock)
        self._uses = 0
        # Futures of the records sent and not yet completed: flush() waits for
        # the ones sent before it (their callbacks have run by then, as in Java).
        self._futures: set[_FutureState[Any]] = set()
        # Bound once: every completion untracks its record's future with it.
        self._discard_future = self._futures.discard
        self._key_serializer: Serializer[Any] = bytes_serializer()
        self._value_serializer: Serializer[Any] = bytes_serializer()
        # How send() calls them, chosen once (_kwargs.serde_caller).
        self._key_serialize = serde_caller(self._key_serializer, SERIALIZER_NAMES)
        self._value_serialize = serde_caller(self._value_serializer, SERIALIZER_NAMES)
        # The use of every send(), built once: a call use holds no per-use
        # state, so one serves every send() at once. It reaches the producer
        # through a weak proxy: a dropped producer is in no reference cycle, so
        # it is freed (and its finalizer destroys it) as soon as its last
        # reference goes, not at the next cyclic collection.
        self._send_use = self._use(closed_while_sending, state=weakref.proxy(self))
        # ProducerConfig max.block.ms: what bounds a wait that cannot be
        # serviced (see CALLBACK_WAIT_TIMEOUT_MESSAGE).
        self._max_block_ms = _DEFAULT_MAX_BLOCK_MS
        # Set (under _lifecycle_lock) once no callback pump may run any more:
        # by _settle, when nothing is owed, or by _retire. The callback pump
        # must not run after that (the handle itself lives until collected).
        self._destroyed = False
        # Set (under _lifecycle_lock) by the one _retire, at the end of close().
        self._freed = False
        # Marks the threads running this producer's callbacks (_send's
        # mark_completion_thread) without referring to the producer.
        self._callback_token = object()
        # The records send() rethrew whose callback the core still owes (the
        # record had reached the accumulator, callback_owed): each holds the
        # producer (the keep-alive rule) until its callback fired or the close
        # completed (_hold_rethrown, _release_rethrown).
        self._rethrown: set[Any] = set()

    def _notify_hook(self) -> Callable[[], None] | None:
        """The callable the extension calls from the C API's
        ``__set_callbacks_notify`` hook (on any thread, with the GIL), or
        ``None`` for a hook that only signals the condition ``Producer_poll``
        waits on."""
        return None

    def _after_start(self) -> None:
        """Run once the native producer is built (the sync producer starts its
        completion thread here)."""

    def _use(self, error: Callable[[], BaseException] | None = None,
             state: Any = None) -> _Use:
        """A call into the native producer: ``with self._use() as c:`` gives
        the handle, or raises what ``error()`` builds (by default Java's closed
        ``IllegalStateError``) once ``close()`` has begun. ``error`` builds the
        error only then, so a call that goes through allocates none."""
        return _lib.Use(self if state is None else state, _lib.USE_CALL,  # type: ignore[no-any-return]
                        "_c_producer",
                        error=error if error is not None else _closed_error)

    def _call(self, fn: Callable[..., Any], *args: Any) -> Any:
        """``fn(handle, *args)`` as one use of the handle."""
        with self._use() as c_producer:
            return fn(c_producer, *args)

    def _begin_close(self) -> bool:
        """Set ``_closed``; whether this call did (and so must tear down)."""
        with self._lifecycle_lock:
            if self._closed:
                return False
            self._closed = True
            return True

    def _wait_for_uses(self) -> None:
        """Wait until no call into the native producer is in flight (none can
        start: ``_closed`` is set)."""
        with self._lifecycle_lock:
            while self._uses:
                self._lifecycle.wait()

    def _start(self, configs: dict[str, Any], key_serializer: Serializer[Any] | None,
               value_serializer: Serializer[Any] | None) -> None:
        """Java's ``KafkaProducer(configs, keySerializer, valueSerializer)``:
        parse ``configs``, take the serializers (an argument wins over the
        config key; neither means ``bytes_serializer()``), build the core
        producer (which reports the keys it does not know). A given serializer
        argument replaces its config key, which is then not parsed
        (``ProducerConfig.appendSerializerToConfig``). A construction failure
        raises its typed error (Java's ``KafkaException("Failed to construct
        kafka producer", cause)``) after closing the serializers built so far."""
        given = [key for key, argument in ((_KEY_SERIALIZER, key_serializer),
                                           (_VALUE_SERIALIZER, value_serializer))
                 if argument is not None]
        originals, native = prepare(configs, client="producer", given_serdes=given)
        key = cast("Serializer[Any]", resolve_serde(
            key_serializer, originals, _KEY_SERIALIZER, is_key=True, default=bytes_serializer(),
            construct_failure=_construct_failure))
        value: Serializer[Any] | None = None
        try:
            value = cast("Serializer[Any]", resolve_serde(
                value_serializer, originals, _VALUE_SERIALIZER, is_key=False,
                default=bytes_serializer(), construct_failure=_construct_failure))
            handle, error = _lib.KafkaProducer_new(native, self._notify_hook())
        except BaseException:
            close_if_defined(key)
            if value is not None:
                close_if_defined(value)
            raise
        if error:
            close_if_defined(key)
            close_if_defined(value)
            raise from_ffi_error(error)
        self._key_serializer = key
        self._value_serializer = value
        self._key_serialize = serde_caller(key, SERIALIZER_NAMES)
        self._value_serialize = serde_caller(value, SERIALIZER_NAMES)
        self._c_producer = handle
        # The collector destroys the handle (never close()): the closure refers
        # to the handle, not to the producer.
        attach_destroy(self, self._native_destroy(handle))
        max_block_ms = native.get(_MAX_BLOCK_MS)
        if max_block_ms is not None:
            self._max_block_ms = int(max_block_ms)
        self._after_start()
        log_preview_warning(_LOG)

    def _callback_deadline(self) -> float:
        """The ``time.monotonic()`` deadline of a wait from a delivery
        callback: ``max.block.ms`` from now, the bound Java's own wait has
        there (its completion would need the blocked I/O thread)."""
        return time.monotonic() + self._max_block_ms / 1000.0

    def _callback_wait_timeout(self, operation: str) -> KafkaTimeoutError:
        return KafkaTimeoutError(message=CALLBACK_WAIT_TIMEOUT_MESSAGE.format(
            ms=self._max_block_ms, operation=operation))

    def _native_destroy(self, c_producer: int) -> Callable[[], bool]:
        """What the producer's finalizer runs once it is collected:
        ``Producer_destroy``, which never blocks and runs no callback (the
        keep-alive rule leaves none a Python object waits for), and answers
        ``False`` when the core refused it for the moment (``_lifetime``
        retries it). It refers to the handle only, never to the producer."""

        def destroy() -> bool:
            return _lib.Producer_destroy(c_producer) is not False

        return destroy

    def _hold_rethrown(self, record: Any, error: BaseException) -> bool:
        """Keep ``record``, whose ``send()`` rethrew ``error``, holding the
        producer while the core still owes its callback
        (:func:`callback_owed`): ``False`` when it owes none, or once no
        callback pump runs any more (``_destroyed``), when none can fire; the
        record then lets go at once. An owed callback fires once the record's
        batch completes, or never when the producer is not closed, as Java's
        I/O thread holds a producer nobody closed."""
        if not callback_owed(error):
            return False
        with self._lifecycle_lock:
            if self._destroyed:
                return False
            self._rethrown.add(record)
            return True

    def _release_rethrown(self) -> None:
        """No callback can fire any more (``_destroyed`` was just set, under
        ``_lifecycle_lock``): the rethrown records still held let go of the
        producer (their callbacks never fired, so the core never queued them).
        A copy is iterated: the asyncio producer's completions discard from
        the set on the loop without the lock."""
        held, self._rethrown = self._rethrown, set()
        for record in tuple(held):
            record._let_go()

    def _retire(self) -> None:
        """The end of ``close()``: wait until no call into the native producer
        is in flight, then refuse every later callback pump, once. ``_destroyed``
        is set under ``_lifecycle_lock`` with no use in flight, so a callback
        pump that has not started by then never will (see :meth:`_pump_use`).
        The handle is not destroyed here: the producer's finalizer destroys it
        once the producer is collected (``_lifetime``); calls after ``close()``
        raise the closed error before reaching it."""
        with self._lifecycle_lock:
            while self._uses:
                self._lifecycle.wait()
            if self._freed:
                return
            self._freed = True
            self._destroyed = True
            self._release_rethrown()

    def _settle(self, wait: Callable[[int], None]) -> None:
        """The close's last drain, on this thread: run the queued callbacks
        until no call into the native producer is in flight and the producer
        owes none (``Producer__pending_callbacks`` reads 0), then refuse every
        later pump (``_destroyed``), so the finalizer's ``Producer_destroy``,
        which runs no callback and drops what is still queued, drops nothing. Both are read under ``_lifecycle_lock``: once they read
        0, nothing can queue a callback any more (no call can start, the close
        has completed). ``wait(c_producer)`` waits a moment for the next
        completion when a drain ran nothing, inside the same run of the
        pump."""
        c_producer = self._c_producer
        while True:
            with self._lifecycle_lock:
                if self._destroyed or not c_producer:
                    return
                if not self._uses and _lib.Producer__pending_callbacks(c_producer) == 0:
                    self._destroyed = True
                    self._release_rethrown()
                    return
            with self._pump_use() as counted:
                if not counted:
                    return
                if not self._execute_queued(c_producer):
                    wait(c_producer)

    def _execute_queued(self, c_producer: int) -> int:
        """One run of the queued callbacks on this thread, for :meth:`_settle`;
        how many ran."""
        return int(_lib.Producer__execute_callbacks(c_producer))

    def _pump_use(self) -> _Use:
        """A run of the callback pump, counted as a use of the handle, unlike
        :meth:`_use` also once ``close()`` has begun (its completions still
        need the pump): ``with self._pump_use() as counted:``, ``counted``
        being ``False`` (and nothing counted) before the native producer exists
        or once it is destroyed."""
        return _lib.Use(self, _lib.USE_PUMP, "_c_producer",  # type: ignore[no-any-return]
                        flag="_destroyed")

    def _check_not_closed(self) -> None:
        """Java's ``throwIfProducerClosed()``."""
        if self._closed:
            raise IllegalStateError(message=CLOSED_MESSAGE)

    def _native_parts(self, record: ProducerRecord[Any, Any] | None
                      ) -> tuple[Any, str | None, int | None]:
        """Serialize the record on the caller's thread and build the native
        ``_confluentkafka.ProducerRecord`` the send path reads: it holds the
        serialized ``bytes`` and the record's header values without copying
        them (CLAUDE.md §12). Returns it with the record's topic and partition,
        which the completion needs, so they are read once. A ``None`` record
        (Java's ``send(null)``) is sent as ``None``, which the FFI receives as
        a ``NULL`` record and refuses with Java's ``NullPointerException``."""
        if record is None:
            return None, None, None
        topic = record.topic()
        headers = record.headers()
        key = serialize(self._key_serialize, topic, record.key(), headers)
        value = serialize(self._value_serialize, topic, record.value(), headers)
        partition = record.partition()
        timestamp = record.timestamp()
        # KafkaProducer.doSend: `setReadOnly(record.headers())` once the
        # serializers ran, then `record.headers().toArray()`.
        headers._read_only = True  # RecordHeaders.setReadOnly()
        native = _lib.ProducerRecord(topic, value, key,
                                     -1 if partition is None else partition,
                                     -1 if timestamp is None else timestamp,
                                     headers._pairs())
        return native, topic, partition

    def _track(self, future: _FutureState[Any]) -> None:
        """Track a sent record's future until its completion untracks it, right
        after completing it (``_discard_future``), so a flush() or
        commit_transaction() waits for the records sent before it. Untracking
        in the completion, rather than by a done callback, saves the asyncio
        loop a scheduled callback per record. A record can complete before
        ``send()`` gets here (on the sync producer's completion thread): its
        future is then already done, and untracked at once. The sync ``send()``
        does not call this: it checks its completion's own flag."""
        self._futures.add(future)
        if future.is_done():
            self._futures.discard(future)

    def _close_serializers(self) -> None:
        """Java closes both serializers at producer close; a failing
        ``close()`` is logged, never raised."""
        close_if_defined(self._key_serializer)
        close_if_defined(self._value_serializer)
