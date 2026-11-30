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

"""The garbage collector destroys a native client, never ``close()`` (private).

Each FFI-backed client (``KafkaProducer``, ``KafkaConsumer``,
``KafkaAdminClient`` and their asyncio peers) calls its C ``_destroy`` from a
``weakref.finalize`` on the Python client, once, when the client is collected,
whether or not it was closed. ``close()`` closes the client, runs every
callback it still owes and stops its threads, but leaves the native handle to
the collector, as Java leaves a closed client's objects to its own.

The keep-alive rule makes that safe: what still waits for the client (a record
or admin future not yet done, a delivery callback not yet fired) holds a strong
reference to it from a root (the extension's callback context, or the thread
that owes the callbacks), so the client is collected only once nothing is owed
that a Python object waits for. A record ``send()`` rethrew holds it too, its
callback being possibly owed, until it fires or the close completed. A thread
that runs the client's callbacks holds the client while they run, so the
client is never destroyed under one of them. A client nothing refers to any
more, closed or not, is freed: the clients' threads, notify hooks and
event-loop callbacks hold it weakly, and it is in no reference cycle, so
reference counting frees it (and its finalizer destroys it, ending its native
threads) as soon as its last reference goes.

The finalizer runs with the GIL held, on whatever thread drops the last
reference or runs the collection, possibly inside one of the client's own
callbacks. ``_destroy`` never blocks and runs no callback (CLAUDE.md §4), but
the core refuses it while one of the extension's functions (the notify hook)
runs on one of the client's threads, or inside a call or a callback of the
same client (a drain of its callbacks included);
the finalizer does not wait for that: it
hands the destroy to a helper thread, which retries it every millisecond until
it is accepted.

Interpreter shutdown: the finalizers do not run at exit (``atexit`` is off),
so a client still alive then is never destroyed: its threads are daemon threads
and stop with the process, and the records it still buffered are lost, as with
Java's daemon I/O thread when the JVM exits without ``close()``.
"""

from __future__ import annotations

import logging
import threading
import time
import weakref
from collections.abc import Callable
from typing import Any

__all__ = ["attach_destroy"]

_LOG = logging.getLogger("confluent_kafka")

# How long the helper thread waits between two attempts at a refused destroy.
_RETRY_S = 0.001


def attach_destroy(owner: object, destroy: Callable[[], bool]) -> weakref.finalize[Any, Any]:
    """Call ``destroy()`` once ``owner`` is collected (never at interpreter
    exit). ``destroy`` must not refer to ``owner``; it returns ``False`` when
    the core refused the destroy for the moment, which the helper thread then
    retries until it returns ``True``."""
    finalizer = weakref.finalize(owner, _run, destroy)
    finalizer.atexit = False
    return finalizer


def _run(destroy: Callable[[], bool]) -> None:
    """The finalizer: one attempt, then the helper thread's."""
    try:
        if destroy():
            return
    except Exception:  # noqa: BLE001 - a finalizer has no caller
        _LOG.exception("Error destroying a collected client")
        return
    _retries.add(destroy)


class _Retries:
    """The destroys the core refused for the moment, retried on one daemon
    helper thread, which ends once none is left."""

    __slots__ = ("_lock", "_pending", "_running")

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._pending: list[Callable[[], bool]] = []
        self._running = False

    def add(self, destroy: Callable[[], bool]) -> None:
        with self._lock:
            self._pending.append(destroy)
            if self._running:
                return
            self._running = True
        try:
            threading.Thread(target=self._run, name="confluent-kafka-destroy",
                             daemon=True).start()
        except RuntimeError:  # interpreter shutdown: the process ends anyway
            with self._lock:
                self._running = False
                self._pending.clear()

    def _run(self) -> None:
        while True:
            time.sleep(_RETRY_S)
            with self._lock:
                batch, self._pending = self._pending, []
            left: list[Callable[[], bool]] = []
            for destroy in batch:
                try:
                    if not destroy():
                        left.append(destroy)
                except Exception:  # noqa: BLE001 - a helper thread has no caller
                    _LOG.exception("Error destroying a collected client")
            with self._lock:
                self._pending.extend(left)
                if not self._pending:
                    self._running = False
                    return


_retries = _Retries()
