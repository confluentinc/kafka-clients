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
(``confluent_kafka._lifetime``), against a broker, sync and asyncio:

- a producer dropped without ``close()`` still delivers the records it took,
  one sent with no callback and no future kept included, completes the
  futures and runs the callbacks still pending, as Java's I/O thread does for
  a collected ``KafkaProducer``; it is destroyed once, after;
- a consumer dropped without ``close()`` leaves the records it returned, and
  the no-copy buffers over them, valid;
- an admin client dropped with a future pending completes it.

Skips without Docker (``kafka_broker``).
"""

from __future__ import annotations

import asyncio
import gc
import time
import weakref
from typing import Any

import _confluentkafka as _lib  # type: ignore[import-not-found]

from confluent_kafka.admin import Admin, AsyncAdmin, NewTopic
from confluent_kafka.common.serialization import memoryview_deserializer
from confluent_kafka.producer import ProducerRecord, RecordMetadata

from .broker_helpers import (
    DEADLINE, MODE, aw, consumer_configs, make_consumer, make_producer, new_topic, poll_records,
    produce, producer_configs, read_all, run, unique,
)


def _destroyed() -> int:
    return int(_lib._lifetime_counters()[1])  # noqa: SLF001


def _collected(ref: weakref.ReferenceType[Any], destroyed_before: int) -> None:
    """``ref``'s client is collected and some client was destroyed since."""
    end = time.monotonic() + DEADLINE
    while ref() is not None or _destroyed() <= destroyed_before:
        assert time.monotonic() < end, "the client was not collected"
        gc.collect()
        time.sleep(0.05)


@MODE
def test_a_dropped_producer_delivers_what_it_took(kafka_broker: Any, mode: str) -> None:
    topic = new_topic(kafka_broker, "py-lifetime-produce")
    seen: list[RecordMetadata] = []

    def callback(*, metadata: RecordMetadata, exception: Exception | None, **kwargs: Any) -> None:
        assert exception is None
        seen.append(metadata)

    async def body() -> None:
        destroyed = _destroyed()
        # A long linger: the records are still buffered when the producer is
        # dropped.
        producer = make_producer(mode, producer_configs(kafka_broker, linger_ms=1000))
        kept = await aw(producer.send(record=ProducerRecord(topic=topic, partition=0, key=None,
                                                           value=b"future")))
        await aw(producer.send(record=ProducerRecord(topic=topic, partition=0, key=None,
                                                     value=b"callback"), callback=callback))
        # Nothing kept: no callback, the future dropped.
        await aw(producer.send(record=ProducerRecord(topic=topic, partition=0, key=None,
                                                     value=b"nothing")))
        ref = weakref.ref(producer)
        del producer
        gc.collect()
        assert not kept.is_done()
        metadata = await aw(kept.get(timeout=DEADLINE))
        assert metadata.offset() == 0
        end = time.monotonic() + DEADLINE
        while not seen:
            assert time.monotonic() < end
            await asyncio.sleep(0.05)
        assert seen[0].offset() == 1
        del kept
        _collected(ref, destroyed)

    run(body)
    assert [r.value() for r in read_all(kafka_broker, topic, 1, 3)] == [
        b"future", b"callback", b"nothing"]


@MODE
def test_a_dropped_consumer_leaves_its_records_valid(kafka_broker: Any, mode: str) -> None:
    topic = new_topic(kafka_broker, "py-lifetime-consume")
    values = [f"value-{i}".encode() for i in range(5)]
    produce(kafka_broker, topic, values)

    async def body() -> None:
        destroyed = _destroyed()
        consumer = make_consumer(mode, consumer_configs(kafka_broker),
                                 value_deserializer=memoryview_deserializer())
        await aw(consumer.subscribe(topics=[topic]))
        records = await poll_records(consumer, lambda rs: len(rs) >= len(values))
        views = [r.value() for r in records]
        assert all(isinstance(v, memoryview) for v in views)
        ref = weakref.ref(consumer)
        del consumer
        _collected(ref, destroyed)
        assert [bytes(v) for v in views] == values
        assert [bytes(r.value()) for r in records] == values

    run(body)


@MODE
def test_a_dropped_admin_client_completes_its_pending_future(kafka_broker: Any,
                                                             mode: str) -> None:
    topic = unique("py-lifetime-admin")

    async def body() -> None:
        destroyed = _destroyed()
        configs = {"bootstrap.servers": kafka_broker.external_bootstrap}
        admin: Any = Admin.create(configs=configs) if mode == "sync" else AsyncAdmin.create(
            configs=configs)
        created = admin.create_topics(
            new_topics=[NewTopic(name=topic, num_partitions=1, replication_factor=1)]).all()
        ref = weakref.ref(admin)
        del admin
        gc.collect()
        assert await aw(created.get()) is None
        del created
        _collected(ref, destroyed)

    run(body)


def _rethrown_record(kafka_broker: Any, callback: Any) -> weakref.ReferenceType[Any]:
    """A transactional ``KafkaProducer`` whose ``send()`` outside a
    transaction raises Java's ``IllegalStateError`` after the record reached
    the accumulator: its callback still fires once, when the record expires
    (``delivery.timeout.ms``). Returns a weak reference to the producer, which
    nothing else holds."""
    from confluent_kafka import IllegalStateError
    from confluent_kafka.producer import KafkaProducer

    topic = new_topic(kafka_broker, "py-lifetime-rethrown")
    producer: KafkaProducer[Any, Any] = KafkaProducer(configs=producer_configs(
        kafka_broker, transactional_id=unique("py-lifetime-rethrown"), linger_ms=0,
        request_timeout_ms=1000, delivery_timeout_ms=1500))
    producer.init_transactions()
    try:
        producer.send(record=ProducerRecord(topic=topic, partition=0, key=None, value=b"v"),
                      callback=callback)
    except IllegalStateError:
        pass
    else:
        raise AssertionError("send() outside a transaction rethrows")
    return weakref.ref(producer)


def test_a_rethrown_records_callback_may_drop_the_last_reference_and_collect(
        kafka_broker: Any) -> None:
    """The callback of a record ``send()`` rethrew holds its producer (the
    keep-alive rule), and the completion thread holds it while the callback
    runs: a callback that drops the last reference and collects does not
    destroy the producer under itself (it used to crash in the report)."""
    holder: list[Any] = []
    fired: list[BaseException | None] = []

    def callback(*, metadata: RecordMetadata, exception: Exception | None, **kwargs: Any) -> None:
        holder.clear()
        gc.collect()
        fired.append(exception)

    destroyed = _destroyed()
    ref = _rethrown_record(kafka_broker, callback)
    holder.append(ref())
    end = time.monotonic() + DEADLINE
    while not fired:
        assert time.monotonic() < end, "the rethrown record's callback fired"
        time.sleep(0.05)
    assert fired[0] is not None, "the record expired"
    _collected(ref, destroyed)


def test_a_rethrown_records_callback_keeps_its_producer_while_another_thread_collects(
        kafka_broker: Any) -> None:
    """A callback that blocks (the GIL released) while the main thread drops
    the producer and collects: the producer stays alive until the callback
    returned and reported, then is collected and destroyed."""
    import threading

    running = threading.Event()
    fired: list[BaseException | None] = []

    def callback(*, metadata: RecordMetadata, exception: Exception | None, **kwargs: Any) -> None:
        running.set()
        time.sleep(1)
        fired.append(exception)

    destroyed = _destroyed()
    ref = _rethrown_record(kafka_broker, callback)
    assert running.wait(DEADLINE), "the rethrown record's callback ran"
    gc.collect()
    assert ref() is not None, "the producer is alive while its callback runs"
    assert _destroyed() == destroyed
    _collected(ref, destroyed)
    assert len(fired) == 1
