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
whether or not it was closed. ``close()`` closes the client and returns as
Java's does, and leaves the native handle to the collector, as Java leaves a
closed client's objects to its own. The client's callbacks keep being run
until the handle is destroyed, also after ``close()``: by the sync producer's
completion thread and the sync admin client's pump thread, which keep running
until then, by the asyncio clients' notify hook, which keeps scheduling a run
on their event loop (or a helper thread once it has closed), and by a closed
consumer's notify hook, which runs them on a helper thread. A completion that
arrives after the close completed (a ``get`` of a future the close completed,
another waiting call still in progress, the records a ``close()`` from a
delivery callback aborts) still runs.

The keep-alive rule makes that safe: what still waits for the client (a record
or admin future not yet done, a delivery callback not yet fired, a waiting
call) holds a strong reference to it from a root (the extension's callback
context, or the thread that owes the callbacks), so the client is collected
only once nothing is owed that a Python object waits for. A record ``send()``
rethrew holds it too, its callback being possibly owed, until it fires or the
close completed. A thread that runs the client's callbacks holds the client
while they run, so the client is never destroyed under one of them. A client
nothing refers to any more, closed or not, is freed: the clients' threads,
notify hooks and event-loop callbacks hold it weakly, and it is in no
reference cycle, so reference counting frees it (and its finalizer destroys
it, ending its threads) as soon as its last reference goes.

The finalizer runs with the GIL held, on whatever thread drops the last
reference or runs the collection, possibly inside one of the client's own
callbacks. ``_destroy`` never blocks and runs no callback (CLAUDE.md §4), but
the core refuses it while the client still owes callbacks (one nothing in
Python waits for: a forced close's completion, a late completion whose waiter
is gone), while one of the extension's functions (the notify hook) runs on one
of the client's threads, or inside a call or a callback of the same client (a
drain of its callbacks included); the finalizer does not wait for that: it
hands the destroy to a helper thread, which, until the destroy is accepted,
runs the client's queued callbacks (its ``__execute_callbacks``: the handle
stays valid after a refused destroy, and once the client is collected nothing
else runs them) and tries again: first after a millisecond, then backing off,
each wait twice the last, up to ``_RETRY_MAX_S``, so a short refusal (a hook
call in flight) ends at once and a long one (an operation the core keeps
until its timeout) costs a few wake-ups a second. A
destroy still refused after ``_WARN_AFTER_S`` is logged once at WARNING on the
``confluent_kafka`` logger, and retried all the same.

Interpreter shutdown: the finalizers do not run at exit (``atexit`` is off),
so a client still alive then is never destroyed: its threads are daemon threads
and stop with the process, and the records it still buffered are lost, as with
Java's daemon I/O thread when the JVM exits without ``close()``.
"""

from __future__ import annotations

import builtins
import logging
import queue
import sys
import threading
import time
import weakref
from collections.abc import Callable
from typing import Any

__all__ = ["attach_destroy"]

_LOG = logging.getLogger("confluent_kafka")

# How long the helper thread waits before its first attempt at a refused
# destroy; each later wait is twice the last, up to _RETRY_MAX_S.
_RETRY_S = 0.001
_RETRY_MAX_S = 0.064

# How long a destroy may stay refused before the helper logs it, once.
_WARN_AFTER_S = 5.0


def attach_destroy(owner: object, destroy: Callable[[], bool],
                   drain: Callable[[], object]) -> weakref.finalize[Any, Any]:
    """Call ``destroy()`` once ``owner`` is collected (never at interpreter
    exit). ``destroy`` and ``drain`` must not refer to ``owner``; ``destroy``
    returns ``False`` when the core refused the destroy for the moment, which
    the helper thread then retries until it returns ``True``, running
    ``drain()`` (the client's ``__execute_callbacks``, which must answer at once
    once the handle is destroyed) before each retry."""
    finalizer = weakref.finalize(owner, _run, destroy, drain)
    finalizer.atexit = False
    return finalizer


def _run(destroy: Callable[[], bool], drain: Callable[[], object]) -> None:
    """The finalizer: one attempt, then the helper thread's."""
    try:
        if destroy():
            return
    except Exception:  # noqa: BLE001 - a finalizer has no caller
        _LOG.exception("Error destroying a collected client")
        return
    _retries.add(_Refused(destroy, drain))


class _Refused:
    """A destroy the core refused, with the drain run before each retry and
    when it was first refused."""

    __slots__ = ("delay", "destroy", "drain", "due", "since", "warned")

    def __init__(self, destroy: Callable[[], bool], drain: Callable[[], object]) -> None:
        self.destroy = destroy
        self.drain = drain
        self.since = time.monotonic()
        self.warned = False
        # The wait before the next attempt, and when that attempt is due.
        self.delay = _RETRY_S
        self.due = self.since + self.delay

    def back_off(self, now: float) -> None:
        """Schedule the next attempt after a refused one: twice the last
        wait, at most ``_RETRY_MAX_S``."""
        self.delay = min(self.delay * 2, _RETRY_MAX_S)
        self.due = now + self.delay

    def attempt(self) -> bool:
        """Run the client's queued callbacks, then try the destroy again;
        whether it was accepted. A failing drain is logged and the destroy
        tried all the same."""
        try:
            self.drain()
        except Exception:  # noqa: BLE001 - a helper thread has no caller
            _LOG.exception("Error running a collected client's callbacks")
        if self.destroy():
            return True
        if not self.warned and time.monotonic() - self.since > _WARN_AFTER_S:
            self.warned = True
            _LOG.warning("A collected client's destroy has been refused for more than %.0f s "
                         "(it still owes callbacks, or one of its calls or hooks still runs); "
                         "retrying", _WARN_AFTER_S)
        return False


class _Retries:
    """The destroys the core refused for the moment, retried on one daemon
    helper thread, each when its backed-off wait is over (``_Refused``); the
    thread ends once none is left, and the next refusal starts another. The
    helper waits on the hand-over queue with a timeout, which releases the
    GIL, and a new refusal wakes it, so its first attempt is not delayed by
    the longer wait of an older one.

    ``add`` runs in a finalizer, so on whatever thread runs a collection or
    drops a client: the helper thread too, in the middle of any allocation it
    makes. So ``add`` takes no lock that could already be held: it counts the
    destroy in ``_owed``, puts it on ``_queue`` (``queue.SimpleQueue.put`` is
    reentrant and safe in a finalizer) and starts a helper only if it wins
    ``_token`` without blocking. The token is held for as long as a helper
    runs, and only that helper takes from the queue and keeps the pending
    list. A helper that finds nothing pending releases the token first, then
    looks at the queue once more. A refusal put after that look finds the
    token free (or held by a helper that will take it); one put before the
    look is seen, and the helper takes the token back unless an ``add`` got
    it first and starts a helper of its own. Either way some helper takes
    every queued refusal, and nothing a finalizer runs can block. The one
    exception is a ``Thread.start()`` that fails: the refusals then stay
    queued with the token free until the next refusal's ``add``."""

    __slots__ = ("_owed", "_queue", "_token")

    def __init__(self) -> None:
        self._queue: queue.SimpleQueue[_Refused] = queue.SimpleQueue()
        self._token = threading.Lock()
        # One item per destroy refused and not yet accepted or dropped:
        # list.append and list.pop are atomic and take no lock of ours.
        self._owed: list[None] = []

    def busy(self) -> bool:
        """Whether a refused destroy is still to be retried: from its
        ``add`` until it is accepted, or dropped because it raised. Reads
        without a lock, so it answers even if the helper is stuck."""
        return bool(self._owed)

    def add(self, refused: _Refused) -> None:
        self._owed.append(None)
        self._queue.put(refused)
        if not self._token.acquire(blocking=False):
            return  # the running helper takes it
        try:
            threading.Thread(target=self._run, name="confluent-kafka-destroy",
                             daemon=True).start()
        except RuntimeError as error:
            # The refusals stay queued and the token is free, so the next
            # refusal's add starts a helper that takes them. At interpreter
            # shutdown the process ends anyway; otherwise (a thread limit)
            # they wait for that next refusal, which is worth a warning.
            self._token.release()
            if not _at_shutdown(error):
                _LOG.warning("Could not start the thread that retries the refused destroys of "
                             "collected clients (%s); the next refused destroy starts it again",
                             error)

    def _settle(self) -> None:
        """One destroy accepted, or dropped because it raised."""
        self._owed.pop()

    def _run(self) -> None:
        """The helper thread, holding ``_token`` until it returns."""
        pending: list[_Refused] = []
        while True:
            if not pending:
                self._token.release()
                if self._queue.empty() or not self._token.acquire(blocking=False):
                    return
            else:
                wait = min(refused.due for refused in pending) - time.monotonic()
                if wait > 0:
                    try:
                        pending.append(self._queue.get(timeout=wait))
                    except queue.Empty:
                        pass
            while True:
                try:
                    pending.append(self._queue.get_nowait())
                except queue.Empty:
                    break
            now = time.monotonic()
            due = [refused for refused in pending if refused.due <= now]
            pending = [refused for refused in pending if refused.due > now]
            for refused in due:
                try:
                    if not refused.attempt():
                        refused.back_off(time.monotonic())
                        pending.append(refused)
                        continue
                except Exception:  # noqa: BLE001 - a helper thread has no caller
                    _LOG.exception("Error destroying a collected client")
                self._settle()


def _at_shutdown(error: RuntimeError) -> bool:
    """Whether ``Thread.start()`` failed because the interpreter is shutting
    down (3.13+ raise ``PythonFinalizationError``, 3.12 a ``RuntimeError``
    saying so) rather than because the OS refused a thread."""
    finalization = getattr(builtins, "PythonFinalizationError", None)
    return (sys.is_finalizing()
            or (finalization is not None and isinstance(error, finalization))
            or "interpreter shutdown" in str(error))


_retries = _Retries()
