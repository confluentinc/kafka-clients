# Copyright 2026 Confluent Inc.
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

"""The garbage collector destroys a native client, never ``close()``
(``confluent_kafka._lifetime``).

- an idle client, closed or not, is collected once nothing refers to it, its
  native handle destroyed exactly once, without blocking, and its threads end;
- ``close()`` alone destroys nothing, and a call after it raises the closed
  error it always raised;
- the keep-alive rule: a record future not yet done, a delivery callback not
  yet fired and an admin future not yet done keep the client alive, so a
  client dropped with them pending still completes them; so does a record
  ``send()`` rethrew, whose callback may still fire, until the close completed;
- a client is in no reference cycle: dropped, it is freed and destroyed at
  once, without a cyclic collection, and its native threads end;
- the pump outlives ``close()``: a delivery that arrives after it (a future
  the close completed, the records a close from a delivery callback aborts)
  still runs, and ``close()`` twice is harmless;
- a client collected while it still owes a delivery has its destroy refused:
  the finalizer's helper runs the client's queue and retries until the
  destroy is accepted, and logs once if that takes long.

The extension counts the client structs it allocated, the clients it destroyed
and the structs it freed (``_lifetime_counters``). The broker-backed cases
(records delivered after the collection, a consumer's records outliving it)
are in ``test/integration/test_client_lifetime_broker.py``.
"""

from __future__ import annotations

import asyncio
import gc
import os
import sys
import threading
import time
import weakref
from collections.abc import Callable
from typing import Any

import _confluentkafka as _lib  # type: ignore[import-not-found]
import pytest

from confluent_kafka import ExecutionError, IllegalStateError, _lifetime
from confluent_kafka.admin import Admin, AsyncAdmin, ListTopicsOptions
from confluent_kafka.common import KafkaError, TopicPartition
from confluent_kafka.common.errors import InvalidGroupIdError
from confluent_kafka.common.errors import TimeoutError as KafkaTimeoutError
from confluent_kafka.consumer import (
    AsyncKafkaConsumer, ConsumerRebalanceListener, KafkaConsumer, OffsetAndMetadata,
)
from confluent_kafka.producer import (
    AsyncKafkaProducer, KafkaProducer, ProducerRecord, RecordMetadata,
)

from .conftest import _SETTLE_TIMEOUT, settle_counters
from .test_producer_send_path import ACKNOWLEDGED, NOT_IN_A_TRANSACTION, FakeSendCb

UNREACHABLE = {"bootstrap.servers": "127.0.0.1:59999", "max.block.ms": 100}
CONSUMER = {**UNREACHABLE, "group.id": "g", "group.protocol": "consumer"}
RECORD = ProducerRecord(topic="topic", key=b"k", value=b"v")
# How long a collection may take: it destroys without waiting.
COLLECT_S = 0.25
WAIT = 10.0


def _counters() -> tuple[int, int, int]:
    created, destroyed, freed = _lib._lifetime_counters()  # noqa: SLF001
    return int(created), int(destroyed), int(freed)


@pytest.fixture(autouse=True)
def _quiet_counters() -> None:
    """Start once the clients earlier tests dropped are collected and
    destroyed, so the counters move only with this test's clients: none of
    their destroys is still to be retried, as a backed-off retry can leave the
    counters unchanged for longer than one sample interval. The first check
    that times out fails its test with what it saw, as does the first one
    after an xfail-marked test's check timed out; the later ones do not wait
    (``conftest.settle_counters``)."""
    _, timed_out = settle_counters()
    if timed_out is not None and not _SETTLE_TIMEOUT["reported"]:
        _SETTLE_TIMEOUT["reported"] = True
        pytest.fail(timed_out, pytrace=False)


def _collect() -> float:
    """``gc.collect()``, timed."""
    started = time.monotonic()
    gc.collect()
    return time.monotonic() - started


def _wait_for(check: Callable[[], bool]) -> None:
    deadline = time.monotonic() + WAIT
    while not check():
        assert time.monotonic() < deadline
        time.sleep(0.01)


def _os_threads() -> int:
    """The process's threads, the native runtime's included. Counted on Linux
    only, from ``/proc``: elsewhere 0, so a check that the threads ended
    passes without looking."""
    if not sys.platform.startswith("linux"):
        return 0
    return len(os.listdir("/proc/self/task"))


def _client_threads() -> set[threading.Thread]:
    return {t for t in threading.enumerate() if t is not threading.main_thread()
            and t.name.startswith(("confluent-kafka", "kafka-admin-client"))}


def _sync_clients() -> list[tuple[str, Callable[[], Any], Callable[[Any], None]]]:
    return [
        ("KafkaProducer", lambda: KafkaProducer(configs=UNREACHABLE),
         lambda c: c.close(timeout=0)),
        ("KafkaConsumer", lambda: KafkaConsumer(configs=CONSUMER), lambda c: c.close()),
        ("KafkaAdminClient", lambda: Admin.create(configs=UNREACHABLE),
         lambda c: c.close(timeout=0)),
    ]


SYNC = _sync_clients()


async def _async_close(client: Any) -> None:
    if isinstance(client, AsyncKafkaConsumer):
        await client.close()
    else:
        await client.close(timeout=0)


def _async_make(name: str) -> Any:
    if name == "AsyncKafkaProducer":
        return AsyncKafkaProducer(configs=UNREACHABLE)
    if name == "AsyncKafkaConsumer":
        return AsyncKafkaConsumer(configs=CONSUMER)
    return AsyncAdmin.create(configs=UNREACHABLE)


ASYNC = ["AsyncKafkaProducer", "AsyncKafkaConsumer", "AsyncKafkaAdminClient"]


# ===========================================================================
# Idle clients
# ===========================================================================


@pytest.mark.parametrize(("name", "make", "close"), SYNC, ids=[c[0] for c in SYNC])
@pytest.mark.parametrize("closed", [False, True], ids=["not-closed", "closed"])
def test_an_idle_client_is_destroyed_once_when_collected(
        name: str, make: Callable[[], Any], close: Callable[[Any], None], closed: bool) -> None:
    # Nothing refers to it any more (its threads and notify hook hold it
    # weakly): the collection destroys it, once, without waiting, and its
    # threads end; close() alone destroys nothing.
    threads = _client_threads()
    gc.collect()
    created, destroyed, freed = _counters()
    client = make()
    assert _counters()[0] == created + 1
    if closed:
        close(client)
        assert _counters()[1:] == (destroyed, freed)
    ref = weakref.ref(client)
    del client
    elapsed = _collect()
    assert ref() is None
    assert elapsed < COLLECT_S
    _wait_for(lambda: _counters() == (created + 1, destroyed + 1, freed + 1))
    _wait_for(lambda: _client_threads() <= threads)
    gc.collect()
    assert _counters() == (created + 1, destroyed + 1, freed + 1)


@pytest.mark.parametrize("name", ASYNC)
@pytest.mark.parametrize("closed", [False, True], ids=["not-closed", "closed"])
def test_an_idle_asyncio_client_bound_to_its_loop_is_destroyed_once_when_collected(
        name: str, closed: bool) -> None:
    # Bound to a running loop, which watches its wake-up socket and runs its
    # pump, the client is still collected once nothing refers to it: the loop
    # holds it weakly.
    gc.collect()
    created, destroyed, freed = _counters()

    async def body() -> float:
        client = _async_make(name)
        if isinstance(client, AsyncKafkaProducer):
            await client.flush()  # binds the loop and installs the wake-up
        elif isinstance(client, AsyncKafkaConsumer):
            await client.subscribe(topics=["topic"])
            await client.poll(timeout=0)
        else:
            client.list_topics(options=ListTopicsOptions(timeout_ms=50))
        if closed:
            await _async_close(client)
            assert _counters()[1:] == (destroyed, freed)
        ref = weakref.ref(client)
        del client
        for _ in range(3):  # let the loop run what the client scheduled
            await asyncio.sleep(0.1)
        elapsed = _collect()
        assert ref() is None
        return elapsed

    assert asyncio.run(body()) < COLLECT_S
    _wait_for(lambda: _counters() == (created + 1, destroyed + 1, freed + 1))


@pytest.mark.parametrize("name", ASYNC)
def test_an_asyncio_client_outliving_its_loop_is_destroyed_once_when_collected(
        name: str) -> None:
    # Its loop closes while the client is still referenced: nothing breaks,
    # and the later collection destroys it once.
    gc.collect()
    created, destroyed, freed = _counters()

    async def body() -> Any:
        client = _async_make(name)
        if isinstance(client, AsyncKafkaProducer):
            await client.flush()
        elif isinstance(client, AsyncKafkaConsumer):
            await client.subscribe(topics=["topic"])
            await client.poll(timeout=0)
        return client

    client = asyncio.run(body())
    gc.collect()
    assert _counters()[1:] == (destroyed, freed)
    ref = weakref.ref(client)
    del client
    assert _collect() < COLLECT_S
    assert ref() is None
    _wait_for(lambda: _counters() == (created + 1, destroyed + 1, freed + 1))


# ===========================================================================
# After close()
# ===========================================================================


def test_a_call_after_close_raises_the_closed_error_before_the_collection() -> None:
    # The handle lives on until the collection, but close() still closes the
    # client: every call raises the error it always raised.
    producer = KafkaProducer(configs=UNREACHABLE)
    producer.close(timeout=0)
    with pytest.raises(IllegalStateError) as raised:
        producer.send(record=RECORD)
    assert str(raised.value) == "Cannot perform operation after producer has been closed"
    consumer = KafkaConsumer(configs=CONSUMER)
    consumer.close()
    with pytest.raises(IllegalStateError) as raised:
        consumer.poll(timeout=0)
    assert str(raised.value) == "This consumer has already been closed."
    admin = Admin.create(configs=UNREACHABLE)
    admin.close(timeout=0)
    with pytest.raises(IllegalStateError) as raised:
        admin.list_topics()
    assert str(raised.value) == "Cannot accept new calls when AdminClient is closing."


# ===========================================================================
# The keep-alive rule: KafkaProducer / AsyncKafkaProducer
# ===========================================================================


def test_a_dropped_producer_with_a_record_future_pending_lives_until_it_completed(
        monkeypatch: pytest.MonkeyPatch) -> None:
    # The fake send keeps the record's completion as the extension's delivery
    # context does, until the core fires it.
    fake = FakeSendCb(monkeypatch, "taken")
    gc.collect()
    _, destroyed, _ = _counters()
    p = KafkaProducer(configs=UNREACHABLE)
    future = p.send(record=RECORD)
    ref = weakref.ref(p)
    del p
    gc.collect()
    assert ref() is not None
    assert _counters()[1] == destroyed
    fake.calls[0]["on_completion"](ACKNOWLEDGED, 0, 0)
    assert future.get(timeout=5).offset() == 7
    fake.calls.clear()
    gc.collect()
    assert ref() is None
    _wait_for(lambda: _counters()[1] == destroyed + 1)


def test_a_dropped_producer_runs_a_pending_delivery_callback(
        monkeypatch: pytest.MonkeyPatch) -> None:
    # No future kept: the callback alone keeps the producer, and fires.
    fake = FakeSendCb(monkeypatch, "taken")
    gc.collect()
    _, destroyed, _ = _counters()
    seen: list[RecordMetadata] = []

    def callback(*, metadata: RecordMetadata, exception: Exception | None, **kwargs: Any) -> None:
        seen.append(metadata)

    p = KafkaProducer(configs=UNREACHABLE)
    p.send(record=RECORD, callback=callback)
    ref = weakref.ref(p)
    del p
    gc.collect()
    assert ref() is not None
    assert _counters()[1] == destroyed
    fake.calls[0]["on_completion"](ACKNOWLEDGED, 0, 0)
    assert [m.offset() for m in seen] == [7]
    fake.calls.clear()
    gc.collect()
    assert ref() is None
    _wait_for(lambda: _counters()[1] == destroyed + 1)


# Java's maybeAddPartition refusal, thrown after the append: the core still owes
# the record's callback.
OWED = (IllegalStateError, NOT_IN_A_TRANSACTION)


def test_a_rethrown_record_keeps_the_producer_alive_until_its_callback_fired(
        monkeypatch: pytest.MonkeyPatch) -> None:
    # send() raised the record's error, but its callback is still owed (the
    # record had reached the accumulator): the completion the core still holds
    # keeps the producer, as Java's I/O thread does, until it fired.
    fake = FakeSendCb(monkeypatch, "refused", OWED)
    gc.collect()
    _, destroyed, _ = _counters()
    fired: list[Exception | None] = []

    def callback(*, metadata: RecordMetadata, exception: Exception | None, **kwargs: Any) -> None:
        fired.append(exception)

    p = KafkaProducer(configs=UNREACHABLE)
    try:
        p.send(record=RECORD, callback=callback)
    except Exception as refused:  # noqa: BLE001 - the refusal's class is FakeSendCb's
        refused.__traceback__ = None
    else:
        pytest.fail("send() did not raise")
    ref = weakref.ref(p)
    del p
    gc.collect()
    assert ref() is not None
    assert _counters()[1] == destroyed
    fake.calls[0]["on_completion"](ACKNOWLEDGED, 0, 0)
    assert fired == [None]
    fake.calls.clear()
    gc.collect()
    assert ref() is None
    _wait_for(lambda: _counters()[1] == destroyed + 1)


# The refusals of a closed producer, each made before the append, so none owes
# the record's callback: Java's throwIfProducerClosed, the relabelling of a
# close racing the metadata wait, and BufferPool#allocate's refusal of a send
# waiting for buffer memory when the producer closes.
NEVER_OWED = (
    (IllegalStateError, "Cannot perform operation after producer has been closed"),
    (KafkaError, "Producer closed while send in progress"),
    (KafkaError, "Producer closed while allocating memory"),
)


@pytest.mark.parametrize("refusal", NEVER_OWED, ids=lambda refusal: refusal[1])
def test_a_rethrown_record_whose_callback_is_never_owed_does_not_hold_the_producer(
        monkeypatch: pytest.MonkeyPatch, refusal: tuple[type, str]) -> None:
    # A record rejected before the append (each closed-producer refusal) never
    # fires its callback, as Java's doSend: it does not hold the producer,
    # closed or not. Nor does its callback, which refers to the producer here,
    # as one that closes it does: the extension keeps the record's completion
    # until the destroy, so a callback left on it would keep the producer from
    # ever being destroyed.
    fake = FakeSendCb(monkeypatch, "refused", refusal)
    gc.collect()
    _, destroyed, _ = _counters()
    p = KafkaProducer(configs=UNREACHABLE)
    try:
        p.send(record=RECORD, callback=lambda producer=p, **kwargs: None)
    except Exception as refused:  # noqa: BLE001 - the refusal's class is FakeSendCb's
        assert (type(refused), str(refused)) == refusal
        refused.__traceback__ = None
    else:
        pytest.fail("send() did not raise")
    ref = weakref.ref(p)
    del p
    gc.collect()
    assert fake.calls  # the completion is still held, as by the core
    assert ref() is None
    _wait_for(lambda: _counters()[1] == destroyed + 1)


def test_a_rethrown_async_record_holds_the_producer_only_while_its_callback_is_owed(
        monkeypatch: pytest.MonkeyPatch) -> None:
    # The asyncio producer follows the same rule: an owed callback keeps the
    # producer until it fired, a never-owed one does not, although the callback
    # refers to the producer.
    for refusal, owed in ((OWED, True), (None, False)):
        fake = FakeSendCb(monkeypatch, "refused", *([refusal] if refusal else []))
        gc.collect()
        fired: list[Exception | None] = []

        async def body() -> weakref.ReferenceType[Any]:
            p = AsyncKafkaProducer(configs=UNREACHABLE)

            def callback(*, metadata: RecordMetadata, exception: Exception | None,
                         producer: Any = p, **kwargs: Any) -> None:
                fired.append(exception)

            try:
                await p.send(record=RECORD, callback=callback)
            except Exception as refused:  # noqa: BLE001 - the refusal's class is FakeSendCb's
                refused.__traceback__ = None
            else:
                pytest.fail("send() did not raise")
            return weakref.ref(p)

        loop = asyncio.new_event_loop()
        try:
            ref = loop.run_until_complete(body())
            gc.collect()
            assert (ref() is not None) is owed
            if owed:
                fake.calls[0]["on_completion"](ACKNOWLEDGED, 0, 0)
                loop.run_until_complete(asyncio.sleep(0.05))
                assert fired == [None]
            fake.calls.clear()
            gc.collect()
            _wait_for(lambda: ref() is None)
        finally:
            loop.close()
        monkeypatch.undo()


def test_a_send_from_a_callback_rejected_before_the_append_lets_go_of_its_producer() -> None:
    # The blocking C send a callback's send() uses: a record its producer
    # rejects before the append (an unresolvable bootstrap) never fires its
    # callback, so it does not hold the producer, whose native threads end once
    # it is closed and dropped (Critic 139 pass 11, Issue 2).
    gc.collect()
    _, destroyed, _ = _counters()
    native = _os_threads()
    rejecting = KafkaProducer(configs={
        "bootstrap.servers": "nonexistent.invalid:9092",
        "bootstrap.resolve.timeout.ms": 100,
        "max.block.ms": 3000,
    })
    holder = {"producer": rejecting}
    raised: list[str] = []
    done = threading.Event()

    def callback(*, metadata: RecordMetadata, exception: Exception | None, **kwargs: Any) -> None:
        try:
            holder["producer"].send(record=RECORD, callback=lambda **kw: None)
        except Exception as error:  # noqa: BLE001 - only its class is kept
            raised.append(type(error).__name__)
        finally:
            done.set()

    # The metadata wait of this producer's record times out after 200 ms: its
    # callback runs on its completion thread, where send() is the blocking one.
    sending = KafkaProducer(configs={"bootstrap.servers": "127.0.0.1:1", "max.block.ms": 200})
    sending.send(record=RECORD, callback=callback)
    assert done.wait(WAIT)
    assert raised == ["BootstrapResolutionError"]
    rejecting.close()
    ref = weakref.ref(rejecting)
    del rejecting
    holder.clear()
    gc.collect()
    _wait_for(lambda: ref() is None)
    sending.close()
    del sending
    gc.collect()
    _wait_for(lambda: _counters()[1] == destroyed + 2)
    _wait_for(lambda: _os_threads() <= native)


def test_a_rethrown_record_lets_go_of_the_producer_once_the_close_completed(
        monkeypatch: pytest.MonkeyPatch) -> None:
    # Once close() completed no callback can fire, so a rethrown record whose
    # owed callback never fired lets go, of the producer and of its callback,
    # which refers to the producer here.
    fake = FakeSendCb(monkeypatch, "refused", OWED)
    gc.collect()
    _, destroyed, _ = _counters()
    p = KafkaProducer(configs=UNREACHABLE)
    try:
        p.send(record=RECORD, callback=lambda producer=p, **kwargs: None)
    except Exception as refused:  # noqa: BLE001 - the refusal's class is FakeSendCb's
        refused.__traceback__ = None
    else:
        pytest.fail("send() did not raise")
    p.close(timeout=0)
    ref = weakref.ref(p)
    del p
    gc.collect()
    assert fake.calls  # the completion is still held, as by the core
    assert ref() is None
    _wait_for(lambda: _counters()[1] == destroyed + 1)


@pytest.mark.parametrize("name", [c[0] for c in SYNC] + ASYNC)
def test_a_closed_client_is_destroyed_when_its_last_reference_goes(name: str) -> None:
    # No reference cycle holds a client: dropped after its close, it is freed
    # and destroyed at once, with no cyclic collection, and its native threads
    # end, as Java's close() ends its threads.
    gc.collect()
    created, destroyed, freed = _counters()
    native = _os_threads()
    gc.disable()
    try:
        if name in ASYNC:
            async def body() -> weakref.ReferenceType[Any]:
                client = _async_make(name)
                async with client:
                    pass
                return weakref.ref(client)

            ref = asyncio.run(body())
        else:
            make = dict((c[0], c[1]) for c in SYNC)[name]
            client = make()
            with client:
                pass
            ref = weakref.ref(client)
            del client
        _wait_for(lambda: ref() is None)
        _wait_for(lambda: _counters() == (created + 1, destroyed + 1, freed + 1))
    finally:
        gc.enable()
    _wait_for(lambda: _os_threads() <= native)


def test_a_dropped_asyncio_producer_completes_its_pending_record(
        monkeypatch: pytest.MonkeyPatch) -> None:
    fake = FakeSendCb(monkeypatch, "taken")
    gc.collect()
    _, destroyed, _ = _counters()
    seen: list[RecordMetadata] = []

    async def body() -> weakref.ReferenceType[Any]:
        def callback(*, metadata: RecordMetadata, exception: Exception | None,
                     **kwargs: Any) -> None:
            seen.append(metadata)

        p = AsyncKafkaProducer(configs=UNREACHABLE)
        future = await p.send(record=RECORD, callback=callback)
        ref = weakref.ref(p)
        del p
        gc.collect()
        assert ref() is not None
        assert _counters()[1] == destroyed
        fake.calls[0]["on_completion"](ACKNOWLEDGED, 0, 0)
        assert (await future.get()).offset() == 7
        assert [m.offset() for m in seen] == [7]
        fake.calls.clear()
        del future
        gc.collect()
        return ref

    ref = asyncio.run(body())
    gc.collect()
    assert ref() is None
    _wait_for(lambda: _counters()[1] == destroyed + 1)


# ===========================================================================
# The keep-alive rule: KafkaAdminClient / AsyncKafkaAdminClient
# ===========================================================================


def test_a_dropped_admin_client_with_a_future_pending_lives_until_it_completed() -> None:
    gc.collect()
    _, destroyed, _ = _counters()
    admin = Admin.create(configs=UNREACHABLE)
    names = admin.list_topics(options=ListTopicsOptions(timeout_ms=300)).names()
    ref = weakref.ref(admin)
    del admin
    gc.collect()
    assert ref() is not None
    assert _counters()[1] == destroyed
    with pytest.raises(ExecutionError) as raised:
        names.get(timeout=WAIT)
    assert type(raised.value.__cause__) is KafkaTimeoutError
    del names
    _wait_for(lambda: (gc.collect(), ref() is None)[1])
    _wait_for(lambda: _counters()[1] == destroyed + 1)


def test_a_dropped_asyncio_admin_client_with_a_future_pending_lives_until_it_completed() -> None:
    gc.collect()
    _, destroyed, _ = _counters()

    async def body() -> weakref.ReferenceType[Any]:
        admin = AsyncAdmin.create(configs=UNREACHABLE)
        names = admin.list_topics(options=ListTopicsOptions(timeout_ms=300)).names()
        ref = weakref.ref(admin)
        del admin
        gc.collect()
        assert ref() is not None
        assert _counters()[1] == destroyed
        with pytest.raises(ExecutionError) as raised:
            await names.get()
        assert type(raised.value.__cause__) is KafkaTimeoutError
        del names
        return ref

    ref = asyncio.run(body())
    _wait_for(lambda: (gc.collect(), ref() is None)[1])
    _wait_for(lambda: _counters()[1] == destroyed + 1)


# ===========================================================================
# The pump after close(): the late deliveries still run
# ===========================================================================


def test_an_admin_future_the_close_completed_is_delivered_after_it() -> None:
    # The when_complete action registered before close() is a queued get: the
    # close (zero timeout) fails the call, and the delivery the core queues
    # for it runs on the pump thread, which keeps running after close().
    gc.collect()
    _, destroyed, _ = _counters()
    admin = Admin.create(configs=UNREACHABLE)
    listings = admin.list_topics().names_to_listings()
    ran = threading.Event()
    errors: list[BaseException | None] = []

    def action(value: Any, error: BaseException | None) -> None:
        errors.append(error)
        ran.set()

    listings.when_complete(action=action)
    admin.close(timeout=0)
    assert ran.wait(WAIT)
    assert type(errors[0]) is KafkaTimeoutError
    assert str(errors[0]) == "The AdminClient thread has exited. Call: listTopics"
    with pytest.raises(ExecutionError) as raised:
        listings.get(timeout=WAIT)
    assert type(raised.value.__cause__) is KafkaTimeoutError
    ref = weakref.ref(admin)
    del admin, listings
    _wait_for(lambda: (gc.collect(), ref() is None)[1])
    _wait_for(lambda: _counters()[1] == destroyed + 1)


def test_an_asyncio_admin_future_the_close_completed_is_delivered_after_it() -> None:
    # The asyncio client keeps its notify hook after close(): the delivery
    # queued for a future the close failed runs on the loop.
    gc.collect()
    _, destroyed, _ = _counters()

    async def body() -> weakref.ReferenceType[Any]:
        admin = AsyncAdmin.create(configs=UNREACHABLE)
        listings = admin.list_topics().names_to_listings()
        stage = listings.to_completion_stage()
        await admin.close(timeout=0)
        with pytest.raises(KafkaTimeoutError):
            await asyncio.wait_for(stage, WAIT)
        with pytest.raises(ExecutionError) as raised:
            await listings.get()
        assert type(raised.value.__cause__) is KafkaTimeoutError
        return weakref.ref(admin)

    ref = asyncio.run(body())
    _wait_for(lambda: (gc.collect(), ref() is None)[1])
    _wait_for(lambda: _counters()[1] == destroyed + 1)


def test_a_producer_closed_from_a_delivery_callback_fires_the_other_callbacks() -> None:
    # The first record's callback closes the producer, on its completion
    # thread (so with a zero timeout): the records still in flight fail, and
    # their callbacks, delivered after that close, still fire on the
    # completion thread, which runs until the destroy. The producer is then
    # destroyed once dropped.
    gc.collect()
    _, destroyed, _ = _counters()
    p = KafkaProducer(configs={**UNREACHABLE, "max.block.ms": 300})
    fired: list[Exception | None] = []
    closed = threading.Event()

    def callback(*, metadata: RecordMetadata, exception: Exception | None, **kwargs: Any) -> None:
        fired.append(exception)
        p.close()
        closed.set()

    sent: list[Any] = []

    def send() -> None:
        try:
            sent.append(p.send(record=RECORD, callback=callback))
        except Exception as refused:  # noqa: BLE001 - refused by the close: no callback owed
            refused.__traceback__ = None

    senders = [threading.Thread(target=send, daemon=True) for _ in range(6)]
    for sender in senders:
        sender.start()
    assert closed.wait(WAIT)
    for sender in senders:
        sender.join(WAIT)
        assert not sender.is_alive()
    _wait_for(lambda: len(fired) == len(sent))
    assert len(sent) >= 1 and all(f.is_done() for f in sent)
    assert all(type(e) is KafkaTimeoutError for e in fired), fired
    ref = weakref.ref(p)
    del p, sent, senders
    _wait_for(lambda: (gc.collect(), ref() is None)[1])
    _wait_for(lambda: _counters()[1] == destroyed + 1)


def test_a_collected_client_owing_a_queued_delivery_has_it_run_then_is_destroyed(
        monkeypatch: pytest.MonkeyPatch) -> None:
    # The client's loop stopped, so nothing pumps the delivery queued for a
    # future's get: the client is collected owing it, its destroy is refused,
    # and the finalizer's helper runs the queue and retries until the destroy
    # is accepted. The delivery hands the completion to the loop, which
    # completes it once it runs again.
    from confluent_kafka import _lifetime

    refused: list[object] = []
    retries = _lifetime._retries  # noqa: SLF001

    class Recording:
        def add(self, entry: Any) -> None:
            refused.append(entry)
            retries.add(entry)

    monkeypatch.setattr(_lifetime, "_retries", Recording())
    gc.collect()
    _, destroyed, _ = _counters()
    loop = asyncio.new_event_loop()
    try:
        async def body() -> tuple[weakref.ReferenceType[Any], Any, Any]:
            admin = AsyncAdmin.create(configs=UNREACHABLE)
            listings = admin.list_topics(options=ListTopicsOptions(timeout_ms=200)).names_to_listings()
            return weakref.ref(admin), listings, listings.to_completion_stage()

        ref, listings, stage = loop.run_until_complete(body())
        native = listings._native  # noqa: SLF001
        _wait_for(lambda: bool(native.is_done()))
        # Seen done: the future no longer keeps the client; the queued get does
        # not either.
        native.get_if_done()
        del native, listings
        gc.collect()
        assert ref() is None
        _wait_for(lambda: _counters()[1] == destroyed + 1)
        assert len(refused) == 1
        assert not stage.done()
        loop.run_until_complete(asyncio.sleep(0.05))
        assert stage.done()
        assert type(stage.exception()) is KafkaTimeoutError
    finally:
        loop.close()


@pytest.mark.parametrize("name", [c[0] for c in SYNC] + ASYNC)
def test_close_twice_is_harmless_and_the_client_is_still_destroyed(name: str) -> None:
    gc.collect()
    _, destroyed, _ = _counters()
    if name in ASYNC:
        async def body() -> weakref.ReferenceType[Any]:
            client = _async_make(name)
            await _async_close(client)
            await _async_close(client)
            return weakref.ref(client)

        ref = asyncio.run(body())
    else:
        make, close = dict((c[0], (c[1], c[2])) for c in SYNC)[name]
        client = make()
        close(client)
        close(client)
        ref = weakref.ref(client)
        del client
    _wait_for(lambda: (gc.collect(), ref() is None)[1])
    _wait_for(lambda: _counters()[1] == destroyed + 1)


# ===========================================================================
# Consumer callbacks that refer to the consumer
# ===========================================================================


class _Listener(ConsumerRebalanceListener):
    """A listener that refers to its consumer, as Java's canonical one that
    commits from ``onPartitionsRevoked`` does."""

    def __init__(self, consumer: Any) -> None:
        self.consumer = consumer
        self.revoked: list[set[TopicPartition]] = []

    def on_partitions_revoked(self, partitions: set[TopicPartition]) -> None:
        self.revoked.append(set(partitions))

    def on_partitions_assigned(self, partitions: set[TopicPartition]) -> None:
        pass


NO_GROUP = {key: value for key, value in CONSUMER.items() if key != "group.id"}
OFFSETS = {TopicPartition(topic="topic", partition=0): OffsetAndMetadata(offset=1)}


def test_an_unclosed_consumer_its_listener_refers_to_is_collected_and_destroyed() -> None:
    # The C registration holds the listener's adapter, a reference the
    # collector cannot see: the adapter finds the listener on the consumer, so
    # a listener that refers to the consumer makes a cycle the collector sees.
    gc.collect()
    _, destroyed, _ = _counters()
    c = KafkaConsumer(configs=CONSUMER)
    c.subscribe(topics=["topic"], callback=_Listener(c))
    ref = weakref.ref(c)
    del c
    gc.collect()
    assert ref() is None
    _wait_for(lambda: _counters()[1] == destroyed + 1)


def test_an_unclosed_asyncio_consumer_its_listener_refers_to_is_collected_and_destroyed() -> None:
    gc.collect()
    _, destroyed, _ = _counters()

    async def body() -> weakref.ReferenceType[Any]:
        c = AsyncKafkaConsumer(configs=CONSUMER)
        await c.subscribe(topics=["topic"], callback=_Listener(c))
        ref = weakref.ref(c)
        del c
        return ref

    # Collected once the loop that ran it holds nothing of it any more.
    ref = asyncio.run(body())
    _wait_for(lambda: (gc.collect(), ref() is None)[1])
    _wait_for(lambda: _counters()[1] == destroyed + 1)


def test_an_unclosed_consumer_a_failed_commit_callback_refers_to_is_collected_and_destroyed(
        ) -> None:
    # Without group.id the commit fails: its C context parks the callback's
    # adapter until the destroy, and the callback refers to the consumer.
    gc.collect()
    _, destroyed, _ = _counters()
    c = KafkaConsumer(configs=NO_GROUP)
    with pytest.raises(InvalidGroupIdError) as refused:
        c.commit_nowait(offsets=OFFSETS, callback=lambda consumer=c, **kwargs: None)
    refused.value.__traceback__ = None
    ref = weakref.ref(c)
    del c, refused
    gc.collect()
    assert ref() is None
    _wait_for(lambda: _counters()[1] == destroyed + 1)


def test_an_unclosed_asyncio_consumer_a_failed_commit_callback_refers_to_is_collected_and_destroyed(
        ) -> None:
    gc.collect()
    _, destroyed, _ = _counters()

    async def body() -> weakref.ReferenceType[Any]:
        c = AsyncKafkaConsumer(configs=NO_GROUP)
        with pytest.raises(InvalidGroupIdError) as refused:
            await c.commit_nowait(offsets=OFFSETS, callback=lambda consumer=c, **kwargs: None)
        refused.value.__traceback__ = None
        ref = weakref.ref(c)
        del c, refused
        return ref

    ref = asyncio.run(body())
    _wait_for(lambda: (gc.collect(), ref() is None)[1])
    _wait_for(lambda: _counters()[1] == destroyed + 1)


def test_a_listener_adapter_runs_its_listener_until_its_registration_lets_go() -> None:
    # The adapter reaches the listener through the consumer while the C
    # registration holds it, and lets go of it when the registration frees it.
    c = KafkaConsumer(configs=CONSUMER)
    try:
        listener = _Listener(c)
        adapter = c._listener_adapter(listener)  # noqa: SLF001
        assert adapter is not None
        assert adapter._on_revoked([("topic", 0)], 1) is None  # noqa: SLF001
        assert listener.revoked == [{TopicPartition(topic="topic", partition=0)}]
        assert list(c._registered_listeners.values()) == [listener]  # noqa: SLF001
        del adapter
        assert c._registered_listeners == {}  # noqa: SLF001
    finally:
        c.close()


def test_close_lets_go_of_the_listener_and_of_a_failed_commit_callback() -> None:
    # close() releases every callback the consumer holds: the C registrations
    # free their adapters, which let go of what they registered.
    c = KafkaConsumer(configs=CONSUMER)
    c.subscribe(topics=["topic"], callback=_Listener(c))
    assert len(c._registered_listeners) == 1  # noqa: SLF001
    c.close()
    assert c._registered_listeners == {}  # noqa: SLF001
    c = KafkaConsumer(configs=NO_GROUP)
    with pytest.raises(InvalidGroupIdError) as refused:
        c.commit_nowait(offsets=OFFSETS, callback=lambda consumer=c, **kwargs: None)
    refused.value.__traceback__ = None  # its frames hold the adapter
    del refused
    assert len(c._registered_commit_callbacks) == 1  # noqa: SLF001
    c.close()
    assert c._registered_commit_callbacks == {}  # noqa: SLF001


def test_a_commit_adapter_runs_its_callback_once_and_lets_go_of_it() -> None:
    c = KafkaConsumer(configs=CONSUMER)
    try:
        fired: list[object] = []
        adapter = c._wrap_commit_callback(  # noqa: SLF001
            lambda *, offsets, exception, consumer=c, **kwargs: fired.append(offsets))
        assert adapter is not None
        assert len(c._registered_commit_callbacks) == 1  # noqa: SLF001
        assert adapter({}, 0, 1) is None
        assert fired == [{}]
        assert c._registered_commit_callbacks == {}  # noqa: SLF001
        # Fired once: a second completion runs nothing.
        assert adapter({}, 0, 1) is None
        assert fired == [{}]
        unfired = c._wrap_commit_callback(lambda **kwargs: None)  # noqa: SLF001
        assert len(c._registered_commit_callbacks) == 1  # noqa: SLF001
        del unfired
        assert c._registered_commit_callbacks == {}  # noqa: SLF001
    finally:
        c.close()


# ===========================================================================
# The finalizer's helper (_lifetime): drain, retry, warn once
# ===========================================================================


class _Owner:
    pass


def test_a_refused_destroy_runs_the_drain_before_each_retry() -> None:
    from confluent_kafka import _lifetime

    events: list[str] = []
    accepted = threading.Event()

    def destroy() -> bool:
        events.append("destroy")
        if events.count("drain") < 2:
            return False
        accepted.set()
        return True

    def drain() -> None:
        events.append("drain")

    owner = _Owner()
    _lifetime.attach_destroy(owner, destroy, drain)
    del owner
    gc.collect()
    assert accepted.wait(WAIT)
    assert events == ["destroy", "drain", "destroy", "drain", "destroy"]


def test_a_failing_drain_is_logged_and_the_destroy_retried(
        caplog: pytest.LogCaptureFixture) -> None:
    from confluent_kafka import _lifetime

    attempts: list[int] = []
    accepted = threading.Event()

    def destroy() -> bool:
        attempts.append(1)
        if len(attempts) < 2:
            return False
        accepted.set()
        return True

    def drain() -> None:
        raise RuntimeError("drain failed")

    owner = _Owner()
    with caplog.at_level("ERROR", logger="confluent_kafka"):
        _lifetime.attach_destroy(owner, destroy, drain)
        del owner
        gc.collect()
        assert accepted.wait(WAIT)
    assert [r.getMessage() for r in caplog.records] == [
        "Error running a collected client's callbacks"]


def test_a_destroy_refused_too_long_warns_once(
        monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture) -> None:
    from confluent_kafka import _lifetime

    monkeypatch.setattr(_lifetime, "_WARN_AFTER_S", 0.05)
    release = threading.Event()
    accepted = threading.Event()

    def destroy() -> bool:
        if not release.is_set():
            return False
        accepted.set()
        return True

    owner = _Owner()
    with caplog.at_level("WARNING", logger="confluent_kafka"):
        _lifetime.attach_destroy(owner, destroy, lambda: None)
        del owner
        gc.collect()
        time.sleep(0.3)
        release.set()
        assert accepted.wait(WAIT)
    warnings = [r for r in caplog.records if r.levelname == "WARNING"]
    assert [r.getMessage() for r in warnings] == [
        "A collected client's destroy has been refused for more than 0 s (it still owes "
        "callbacks, or one of its calls or hooks still runs); retrying"]


def test_a_refused_destroy_backs_off_from_a_millisecond_to_the_cap() -> None:
    # Each wait is twice the last, from _RETRY_S up to _RETRY_MAX_S.
    from confluent_kafka import _lifetime

    refused = _lifetime._Refused(lambda: False, lambda: None)  # noqa: SLF001
    delays = [refused.delay]
    for _ in range(9):
        refused.back_off(0.0)
        delays.append(refused.delay)
        assert refused.due == refused.delay
    assert delays == [0.001, 0.002, 0.004, 0.008, 0.016, 0.032, 0.064, 0.064, 0.064, 0.064]
    assert _lifetime._RETRY_S == 0.001  # noqa: SLF001
    assert _lifetime._RETRY_MAX_S == 0.064  # noqa: SLF001


def test_a_long_refusal_is_retried_a_few_times_a_second() -> None:
    # A refusal lasting half a second: with the backoff, the helper tries
    # about a dozen times (a slower machine, fewer), not every millisecond.
    from confluent_kafka import _lifetime

    attempts: list[float] = []
    accepted = threading.Event()
    refused_until = time.monotonic() + 0.5

    def destroy() -> bool:
        attempts.append(time.monotonic())
        if attempts[-1] < refused_until:
            return False
        accepted.set()
        return True

    owner = _Owner()
    _lifetime.attach_destroy(owner, destroy, lambda: None)
    del owner
    gc.collect()
    assert accepted.wait(WAIT)
    assert 2 <= len(attempts) <= 40, len(attempts)


def test_a_refused_destroy_keeps_the_retries_busy_until_accepted() -> None:
    # What the settle checks (_quiet_counters, conftest's _settled_counters)
    # wait for: a backed-off retry can leave the counters unchanged for longer
    # than their sample interval, so they also wait until no refused destroy
    # is still to be retried.
    from confluent_kafka import _lifetime

    if _SETTLE_TIMEOUT["message"] is not None:
        pytest.skip("another destroy is still refused, so busy() cannot turn False")
    retries = _lifetime._retries  # noqa: SLF001
    release = threading.Event()
    accepted = threading.Event()

    def destroy() -> bool:
        if not release.is_set():
            return False
        accepted.set()
        return True

    owner = _Owner()
    _lifetime.attach_destroy(owner, destroy, lambda: None)
    del owner
    gc.collect()
    # Refused for as long as the test holds the release, past the backoff cap.
    time.sleep(2 * _lifetime._RETRY_MAX_S)  # noqa: SLF001
    assert retries.busy()
    release.set()
    assert accepted.wait(WAIT)
    _wait_for(lambda: not retries.busy())


# A collection steered onto the destroy helper thread, in a child process so
# that a deadlock there cannot hang the session: automatic collection is off
# while the garbage is made, then the threshold is 1 and the main thread only
# sleeps, so the helper's next allocation runs the collection, which finalizes
# owners in reference cycles whose destroys are refused.
_STEERED_COLLECTION = """
import gc, os, sys, threading, time
from confluent_kafka import _lifetime

class Owner:
    pass

release = threading.Event()
accepted = []
lock = threading.Lock()

def destroy():
    if not release.is_set():
        return False
    with lock:
        accepted.append(1)
    return True

# The collections the steering puts on the helper: none would mean this
# script no longer exercises the path.
on_helper = []

def probe(phase, info):
    if phase == "start" and threading.current_thread().name == "confluent-kafka-destroy":
        on_helper.append(1)

gc.callbacks.append(probe)
gc.disable()
first = Owner()
_lifetime.attach_destroy(first, destroy, lambda: None)
del first
for _ in range(3):
    owner = Owner()
    owner.me = owner
    _lifetime.attach_destroy(owner, destroy, lambda: None)
    del owner
gc.set_threshold(1)
gc.enable()
time.sleep(1.0)
gc.set_threshold(700)
gc.callbacks.remove(probe)
release.set()
deadline = time.monotonic() + 5.0
while time.monotonic() < deadline:
    gc.collect()
    if len(accepted) == 4:
        break
    time.sleep(0.01)
if not on_helper:
    print("no collection ran on the destroy helper thread: the steering missed it", flush=True)
    os._exit(1)
if len(accepted) != 4:
    print(f"{len(accepted)} of 4 refused destroys accepted 5 s after the refusals ended: "
          "the destroy helper thread is stuck", flush=True)
    os._exit(1)
cycle = Owner()
cycle.me = cycle
del cycle
if gc.collect() == 0:
    print("gc.collect() no longer collects a reference cycle", flush=True)
    os._exit(1)
os._exit(0)
"""


def test_a_collection_on_the_destroy_helper_does_not_stop_it() -> None:
    import subprocess

    env = {**os.environ, "PYTHONPATH": os.pathsep.join(p for p in sys.path if p)}
    try:
        result = subprocess.run([sys.executable, "-c", _STEERED_COLLECTION], env=env,
                                capture_output=True, text=True, timeout=30)
    except subprocess.TimeoutExpired:
        pytest.fail("the steered collection did not end in 30 s", pytrace=False)
    if result.returncode != 0:
        pytest.fail(f"exit {result.returncode}: {result.stdout}{result.stderr}", pytrace=False)


def test_a_helper_that_cannot_start_leaves_the_refusals_to_the_next_one(
        monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture) -> None:
    # A thread limit makes Thread.start() raise "can't start new thread" while
    # the process goes on: the refusal stays queued, a WARNING says so, and the
    # next refusal's helper retries both.
    import types

    from confluent_kafka import _lifetime

    fail = [True]

    class FlakyThread(threading.Thread):
        def start(self) -> None:
            if fail[0]:
                fail[0] = False
                raise RuntimeError("can't start new thread")
            super().start()

    retries = _lifetime._Retries()  # noqa: SLF001
    monkeypatch.setattr(_lifetime, "_retries", retries)
    monkeypatch.setattr(_lifetime, "threading",
                        types.SimpleNamespace(Thread=FlakyThread, Lock=threading.Lock))
    release = threading.Event()
    accepted: list[str] = []
    both = threading.Event()

    def refused_until_release(name: str) -> Callable[[], bool]:
        def destroy() -> bool:
            if not release.is_set():
                return False
            accepted.append(name)
            if len(accepted) == 2:
                both.set()
            return True
        return destroy

    with caplog.at_level("WARNING", logger="confluent_kafka"):
        first = _Owner()
        _lifetime.attach_destroy(first, refused_until_release("first"), lambda: None)
        del first
        gc.collect()
        assert retries.busy()
        assert not fail[0]
        second = _Owner()
        _lifetime.attach_destroy(second, refused_until_release("second"), lambda: None)
        del second
        gc.collect()
        release.set()
        assert both.wait(WAIT)
    assert sorted(accepted) == ["first", "second"]
    _wait_for(lambda: not retries.busy())
    assert [r.getMessage() for r in caplog.records] == [
        "Could not start the thread that retries the refused destroys of collected clients "
        "(can't start new thread); the next refused destroy starts it again"]
