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

"""Fixtures shared by the unit test modules."""

import asyncio
import gc
import sys
import threading
import time
from collections.abc import Callable, Coroutine, Iterator
from typing import Any

import _confluentkafka as _lib  # type: ignore[import-not-found]
import pytest

from confluent_kafka import _lifetime

# How long a held completion waits for its release.
_HOLD_TIMEOUT = 10.0


# How long the session's end waits for the collected clients' threads and
# destroys to settle.
_SESSION_SETTLE_S = 10.0


# What the xfail-marked tests may leave behind: CPython gh-148874 (see
# test_use_count_interrupt.py) can leave a use counted, so close() never ends
# and the client, its threads and pytest's record of the failure keep it.
_XFAIL_LEFTOVERS: dict[str, Any] = {"clients": 0, "threads": set()}


# The first settle check that timed out (``settle_counters``): what it saw,
# and whether a test already failed with it. Later checks do not wait again.
_SETTLE_TIMEOUT: dict[str, Any] = {"message": None, "reported": False}


def settle_counters() -> tuple[tuple[int, int, int], str | None]:
    """The lifetime counters once the clients earlier tests dropped are
    destroyed and freed (bounded by ``_SESSION_SETTLE_S``): a closed client's
    pump runs until its destroy, and its struct is freed when the pump lets go
    of it, so a count taken earlier would credit those frees to the test. A
    destroy the core refused is retried with a backoff that can leave the
    counters unchanged for longer than one sample interval, so the counters
    count as settled only once no refused destroy is still to be retried.

    Returns the counters and, once a check has timed out, what that check
    saw; it is the only one that waits for it: the later ones sample once and
    return it again, so a lifetime test reports it if an xfail-marked test's
    check saw it first, and the session check reports it if no test did."""
    if _SETTLE_TIMEOUT["message"] is not None:
        gc.collect()
        return _lib._lifetime_counters(), _SETTLE_TIMEOUT["message"]  # noqa: SLF001
    deadline = time.monotonic() + _SESSION_SETTLE_S
    previous = None
    while True:
        gc.collect()
        now = _lib._lifetime_counters()  # noqa: SLF001
        busy = _lifetime._retries.busy()  # noqa: SLF001
        if now == previous and now[1] == now[2] and not busy:
            return now, None
        if time.monotonic() > deadline:
            created, destroyed, freed = now
            counters = f"created {created}, destroyed {destroyed}, freed {freed}"
            if busy:
                message = (f"a collected client's destroy is still refused after "
                           f"{_SESSION_SETTLE_S:.0f} s: the destroy helper thread is still "
                           f"retrying it ({counters})")
            else:
                message = (f"the lifetime counters did not settle in {_SESSION_SETTLE_S:.0f} s "
                           f"({counters})")
            _SETTLE_TIMEOUT["message"] = message
            return now, message
        previous = now
        time.sleep(0.05)


def _settled_counters() -> tuple[int, int, int]:
    """``settle_counters``' counters; a timeout is left to the session check."""
    return settle_counters()[0]


@pytest.fixture(autouse=True)
def _xfail_leftovers(request: pytest.FixtureRequest) -> Iterator[None]:
    if request.node.get_closest_marker("xfail") is None:
        yield
        return
    created, _, freed = _settled_counters()
    threads = {t.ident for t in threading.enumerate()}
    yield
    gc.collect()
    created_after, _, freed_after = _lib._lifetime_counters()  # noqa: SLF001
    _XFAIL_LEFTOVERS["clients"] += (created_after - freed_after) - (created - freed)
    _XFAIL_LEFTOVERS["threads"] |= {t.ident for t in threading.enumerate()} - threads


# The threads alive when the session's tests started, recorded by
# ``_session_baseline``; ``None`` when no test ran.
_SESSION_BASELINE: dict[str, set[int | None] | None] = {"threads": None}


@pytest.fixture(scope="session", autouse=True)
def _session_baseline() -> None:
    _SESSION_BASELINE["threads"] = {t.ident for t in threading.enumerate()}


def _session_check() -> str | None:
    """Every native client the session created is destroyed and freed by its
    end, once nothing refers to it (the garbage collector destroys a client,
    never ``close()``: ``confluent_kafka._lifetime``), and the threads the
    clients started have ended, back to the session's baseline (but for what
    an xfail-marked test left, ``_xfail_leftovers``); and no settle check timed
    out without a test failing with it. What went wrong, or ``None``."""
    baseline = _SESSION_BASELINE["threads"]
    if baseline is None:
        return None
    if _SETTLE_TIMEOUT["message"] is not None and not _SETTLE_TIMEOUT["reported"]:
        # A settle check of an xfail-marked test timed out, and no test failed with it.
        return f"a settle check timed out during the session: {_SETTLE_TIMEOUT['message']}"
    deadline = time.monotonic() + _SESSION_SETTLE_S
    while True:
        gc.collect()
        created, destroyed, freed = _lib._lifetime_counters()  # noqa: SLF001
        allowed = max(_XFAIL_LEFTOVERS["clients"], 0)
        extra = [t for t in threading.enumerate() if t.ident not in baseline
                 and t.ident not in _XFAIL_LEFTOVERS["threads"] and t.is_alive()]
        if destroyed == freed and created - freed <= allowed and not extra:
            return None
        if time.monotonic() > deadline:
            return (f"clients outlived the session: created {created}, destroyed {destroyed}, "
                    f"freed {freed} (xfail tests may leave {allowed}); threads left: "
                    f"{[t.name for t in extra]}")
        time.sleep(0.05)


@pytest.hookimpl(trylast=True)
def pytest_sessionfinish(session: pytest.Session, exitstatus: int) -> None:
    """Runs ``_session_check`` once every test is torn down. A hook, not a
    session fixture's teardown: pytest reports that teardown as the last
    test's, and an xfail-marked last test would turn the failure into an
    XFAIL. ``trylast``, so it runs after the runner's own hook has torn the
    remaining fixtures down; only for a run that completed (an interrupted or
    aborted one leaves fixtures set up, which would read as leaks); it never
    replaces a status other than OK, and a Ctrl+C during its wait keeps the
    run an interrupted one."""
    if exitstatus not in (pytest.ExitCode.OK, pytest.ExitCode.TESTS_FAILED):
        return
    try:
        problem = _session_check()
    except KeyboardInterrupt:
        session.exitstatus = pytest.ExitCode.INTERRUPTED
        return
    if problem is None:
        return
    reporter = session.config.pluginmanager.get_plugin("terminalreporter")
    if reporter is not None:
        if reporter.verbosity <= 0:
            reporter.write("\n")  # ends the progress line, which -v ends by itself
        reporter.write_line(f"SESSION CHECK FAILED: {problem}", red=True, bold=True)
    else:
        sys.stderr.write(f"SESSION CHECK FAILED: {problem}\n")
    if session.exitstatus == pytest.ExitCode.OK:
        session.exitstatus = pytest.ExitCode.TESTS_FAILED


@pytest.fixture(autouse=True)
def _forget_raised_parameters(request: pytest.FixtureRequest) -> Iterator[None]:
    """An exception a test raises from a parameter (a ``parametrize`` value,
    alive for the whole session) keeps the traceback of its last raise, whose
    frames hold the client that raised it: dropped after the test, so the
    session's end sees the clients the tests dropped collected."""
    yield
    callspec = getattr(request.node, "callspec", None)
    for value in (callspec.params.values() if callspec is not None else ()):
        if isinstance(value, BaseException):
            value.__traceback__ = None
            for linked in (value.__cause__, value.__context__):
                if linked is not None:
                    linked.__traceback__ = None


@pytest.fixture
def two_gib_bytes():
    """A zero-filled ``bytes`` of exactly 2 GiB (``2**31`` bytes): one byte more
    than the ``int32_t`` lengths of the C API can carry.

    ``bytes(n)`` is allocated with ``calloc``, so its pages are mapped lazily and
    the buffer costs almost no resident memory. It needs a 64-bit interpreter,
    and a test using it is skipped rather than failed where it cannot be
    allocated.
    """
    if sys.maxsize <= 2**32:
        pytest.skip("a 2 GiB buffer needs a 64-bit Python")
    try:
        return bytes(2**31)
    except MemoryError:
        pytest.skip("could not allocate a 2 GiB buffer")


class HeldCompletion:
    """The completion of one entry point of the C extension, held on the native
    thread that delivers it until :attr:`release` is set: the test decides when
    the result reaches the client's callback (and so its event loop).

    ``payloads`` holds the results as the C trampoline passes them, ``raised``
    what the client's callback raised back to the trampoline (which prints it
    and drops it), and ``delivered`` is set once the callback has returned.

    ``index`` is the position of the completion callback among the entry
    point's arguments: the last by default, ``-2`` for ``Producer_send_cb``,
    whose delivery callback comes before its ``resolve``.

    With ``submit_later``, a call of the entry point only records its
    arguments, and :meth:`submit` makes the call: the operation cannot complete,
    nor its completion reach a callback pump, before then. A test whose loop
    must have stopped before the completion arrives (see :class:`StoppedLoop`)
    submits after ``start`` returns: an operation that completes at once would
    otherwise notify while the loop still runs, and the pump scheduled on the
    loop would run (and hold) on the test's thread, or never run once the loop
    stops."""

    def __init__(self, monkeypatch: pytest.MonkeyPatch, name: str, index: int = -1,
                 *, submit_later: bool = False) -> None:
        self.submitted = threading.Event()
        self.release = threading.Event()
        self.delivered = threading.Event()
        self.payloads: list[tuple[Any, ...]] = []
        self.raised: list[BaseException] = []
        self._later: list[Callable[[], Any]] = []
        real = getattr(_lib, name)

        def entry(*args: Any) -> Any:
            arguments = list(args)
            cb = arguments[index]

            def held(*payload: Any) -> None:
                self.payloads.append(payload)
                self.release.wait(_HOLD_TIMEOUT)
                try:
                    cb(*payload)
                except BaseException as exc:
                    self.raised.append(exc)
                    raise
                finally:
                    self.delivered.set()

            arguments[index] = held

            def call() -> Any:
                result = real(*arguments)
                self.submitted.set()
                return result

            if submit_later:
                self._later.append(call)
                return None
            return call()

        monkeypatch.setattr(_lib, name, entry)

    def submit(self) -> None:
        """Make the entry-point calls ``submit_later`` recorded, in order."""
        later, self._later = self._later, []
        assert later, "the entry point was not called"
        for call in later:
            call()


@pytest.fixture
def hold_completion(monkeypatch: pytest.MonkeyPatch) -> Callable[..., HeldCompletion]:
    """``hold_completion(name, index=-1, *, submit_later=False)`` holds the
    completions of ``_lib.<name>``, whose argument at ``index`` is the
    completion callback (see :class:`HeldCompletion`)."""
    return lambda name, index=-1, *, submit_later=False: HeldCompletion(
        monkeypatch, name, index, submit_later=submit_later)


@pytest.fixture
def freed_errors(monkeypatch: pytest.MonkeyPatch) -> list[int]:
    """The error handles freed with ``KafkaError_destroy`` during the test, in
    order (each is still freed)."""
    freed: list[int] = []
    real = _lib.KafkaError_destroy

    def destroy(handle: int) -> None:
        freed.append(handle)
        real(handle)

    monkeypatch.setattr(_lib, "KafkaError_destroy", destroy)
    return freed


class StoppedLoop:
    """A fresh event loop that runs a call until it waits, then stops, as
    ``loop.run_until_complete(...)`` returning while another task of the loop
    still waits: the call's task is left pending on the stopped loop."""

    def __init__(self) -> None:
        self.loop = asyncio.new_event_loop()
        self._task: asyncio.Task[Any] | None = None

    def start(self, call: Coroutine[Any, Any, Any]) -> None:
        self._task = self.loop.create_task(call)
        self.loop.run_until_complete(asyncio.sleep(0))

    def abandon(self) -> None:
        """Close the loop, then do to the task what the garbage collector does
        to a task left on a closed loop: close its coroutine, which runs its
        ``finally`` blocks (an awaiting consumer call gives its use of the
        consumer back), without the "destroyed but pending" report."""
        if not self.loop.is_closed():
            self.loop.close()
        task, self._task = self._task, None
        if task is not None:
            task._log_destroy_pending = False  # noqa: SLF001
            task.get_coro().close()


@pytest.fixture
def stopped_loop() -> Iterator[StoppedLoop]:
    """A :class:`StoppedLoop`, abandoned at the end of the test."""
    loop = StoppedLoop()
    yield loop
    loop.abandon()
