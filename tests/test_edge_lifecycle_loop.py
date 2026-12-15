"""Event loop lifecycle, threads, fork() and garbage collection.

Some of these tests run their own event loops, so they are plain (sync) tests: the session's
loop isn't running while they do.
"""

import asyncio
import gc
import os
import sys
import threading
import warnings
from collections.abc import Callable, Coroutine
from functools import partial
from pathlib import Path
from typing import Any, cast

import pytest
from faults import run_on_selector_loop

import fastpg

if sys.platform != "win32":  # POSIX only
    import resource


def _open_fds() -> int:
    gc.collect()
    return len(list(Path("/dev/fd").iterdir()))


def _tagged(dsn: str, name: str) -> str:
    return f"{dsn}?application_name={name}"


async def _backends(dsn: str, name: str) -> int:
    async with await fastpg.connect(dsn) as conn:
        query = "SELECT count(*)::int FROM pg_stat_activity WHERE application_name = $1"
        (count,) = await conn.select_one(query, name)
        return count


async def _wait_for_backends(conn: fastpg.Connection, name: str, count: int) -> None:
    query = "SELECT count(*)::int FROM pg_stat_activity WHERE application_name = $1"
    async with asyncio.timeout(5):
        while (await conn.select_one(query, name))[0] != count:
            await asyncio.sleep(0.01)


async def _wait_for_fds(count: int) -> None:
    async with asyncio.timeout(5):
        while _open_fds() > count:
            await asyncio.sleep(0.01)


async def _select(conn: fastpg.Connection, value: int) -> tuple[Any, ...]:
    async with asyncio.timeout(2):
        return await conn.select_one("SELECT $1::int", value)


async def _open_and_leave_open(dsn: str, holder: list[object]) -> None:
    conn = await fastpg.connect(dsn)
    await conn.select_one("SELECT 1")
    holder.append(conn)
    holder.append(await fastpg.create_pool(dsn, min_size=2, max_size=2))


async def _leave_a_query_in_flight(dsn: str, holder: list[object]) -> None:
    """Open a connection and leave a query running on it (asyncio.run then cancels its task
    when this returns)."""
    conn = await fastpg.connect(dsn)
    holder.append(asyncio.create_task(conn.select_one("SELECT pg_sleep(0.2)")))
    holder.append(conn)
    await asyncio.sleep(0.01)


async def _leave_shared_queries_in_flight(dsn: str, holder: list[object]) -> None:
    """The same with a pool's shared queries (cancelling them spawns the pool's ghost flush).

    Two on one connection: neither is alone on it, so neither is cancelled on the server, and
    the flush's no-op waits behind both pg_sleeps. It's still pending when the loop closes,
    however long asyncio.run takes to shut down. With one query, the server cancels it and
    answers the no-op within milliseconds: a slow shutdown sees the flush finish.
    """
    pool = await fastpg.create_pool(dsn, min_size=1, max_size=1, max_inflight_per_conn=2)
    for _ in range(2):
        holder.append(asyncio.create_task(pool.select_one("SELECT pg_sleep(5)")))
    holder.append(pool)
    await asyncio.sleep(0.01)


async def _wait_for_no_backends(dsn: str, name: str) -> None:
    async with asyncio.timeout(5):
        while await _backends(dsn, name):
            await asyncio.sleep(0.05)


async def _open_and_drop(dsn: str) -> None:
    conn = await fastpg.connect(dsn)
    await conn.select_one("SELECT 1")
    with warnings.catch_warnings():
        warnings.simplefilter("ignore", ResourceWarning)
        del conn  # unclosed: refcounting runs __del__ right here


async def _drop_pool(dsn: str, name: str) -> int:
    """Open a pool, drop it unclosed; how many sessions it still has a moment later."""
    pool = await fastpg.create_pool(_tagged(dsn, name), min_size=2, max_size=2)
    del pool
    gc.collect()
    await asyncio.sleep(0.05)
    return await _backends(dsn, name)


async def _connect_into(dsn: str, holder: list[fastpg.Connection]) -> None:
    holder.append(await fastpg.connect(dsn))


async def _open_pool_into(dsn: str, holder: list[object]) -> None:
    holder.append(await fastpg.create_pool(dsn, min_size=2, max_size=2))


async def _with_table(dsn: str, holder: list[object]) -> None:
    """Create the empty table `edge_other_loop` (v int); add a connection and a one-connection
    pool, both on the running loop, to ``holder``."""
    conn = await fastpg.connect(dsn)
    await conn.execute_script(
        "DROP TABLE IF EXISTS edge_other_loop; CREATE TABLE edge_other_loop (v int)",
    )
    holder.append(conn)
    holder.append(await fastpg.create_pool(dsn, min_size=1, max_size=1))


async def _count(target: fastpg.Connection | fastpg.Pool) -> int:
    return (await target.select_one("SELECT count(*)::int FROM edge_other_loop"))[0]


async def _execute(target: fastpg.Connection | fastpg.Pool) -> None:
    await target.execute("INSERT INTO edge_other_loop VALUES ($1)", 1)


async def _execute_script(target: fastpg.Connection | fastpg.Pool) -> None:
    await target.execute_script("INSERT INTO edge_other_loop VALUES (1)")


async def _in_transaction(target: fastpg.Connection | fastpg.Pool) -> None:
    async with target.transaction() as tx:
        await tx.execute("INSERT INTO edge_other_loop VALUES ($1)", 1)


async def _execute_many(target: fastpg.Connection | fastpg.Pool) -> None:
    await target.execute_many("INSERT INTO edge_other_loop VALUES ($1)", [(1,), (2,)])


async def _copy_in(target: fastpg.Connection | fastpg.Pool) -> None:
    await target.copy_in("edge_other_loop", [(1,), (2,)])


async def _acquired(pool: fastpg.Pool) -> None:
    async with pool.acquire() as conn:
        await _execute(conn)


_WRITES = [_execute, _execute_script, _in_transaction, _execute_many, _copy_in]


def _run_and_collect[T](coro: Coroutine[Any, Any, T]) -> T:
    """``asyncio.run(coro)``, then a collection (of what the closed loop left behind)."""
    result = run_on_selector_loop(coro)
    gc.collect()
    return result


def _drop_all(holder: list[object]) -> None:
    holder.clear()
    gc.collect()


def _run_in_thread[T](call: Callable[[], T]) -> T | BaseException:
    """``call()`` on a new thread: its result, or what it raised."""
    outcome: list[T | BaseException] = []
    thread = threading.Thread(target=_record, args=(call, outcome))
    thread.start()
    thread.join()
    return outcome[0]


def _record[T](call: Callable[[], T], outcome: list[T | BaseException]) -> None:
    try:
        outcome.append(call())
    except BaseException as e:  # noqa: BLE001 - handed to the test thread
        outcome.append(e)


def _run_coroutine_on[T](loop: asyncio.AbstractEventLoop, coro: Coroutine[Any, Any, T]) -> T:
    return loop.run_until_complete(coro)


def _start(coro: Coroutine[Any, Any, Any]) -> BaseException | None:
    """Run ``coro`` up to its first suspension, outside any loop: what it raised, if anything."""
    try:
        coro.send(None)
    except StopIteration:
        return None
    except BaseException as e:  # noqa: BLE001 - reported to the parent process
        return e
    coro.close()
    return None


def _in_child(action: Callable[[], object]) -> None:
    """Run ``action`` in a fork()ed child, then leave at once (no cleanup of the parent's
    objects beyond what ``action`` does). Exit status 0 if it returned True."""
    try:
        status = 0 if action() is True else 1
    except BaseException:  # noqa: BLE001 - nothing may escape into pytest in the child
        status = 2
    os._exit(status)


def _fork(action: Callable[[], object]) -> int:
    """Fork; the child runs ``action`` (see ``_in_child``). Returns the child's exit status."""
    with warnings.catch_warnings():
        warnings.simplefilter("ignore", DeprecationWarning)  # "multi-threaded, use of fork()"
        child = os.fork()
    if child == 0:
        _in_child(action)
    _, status = os.waitpid(child, 0)
    return os.waitstatus_to_exitcode(status)


class _DropInChild:
    """Drops the child's last reference to a connection (running its ``__del__`` there)."""

    def __init__(self, holder: list[fastpg.Connection]) -> None:
        self._holder = holder

    def __call__(self) -> bool:
        self._holder.clear()
        gc.collect()
        return True


class _QueryInChild:
    """Tries a query on an inherited connection in the child: it must be refused."""

    def __init__(self, conn: fastpg.Connection) -> None:
        self._conn = conn

    def __call__(self) -> bool:
        error = _start(self._conn.select_one("SELECT 'child'"))
        return isinstance(error, fastpg.InterfaceError) and "another process" in str(error)


class _CloseInChild:
    """Closes an inherited connection in the child: it must return at once, sending nothing."""

    def __init__(self, conn: fastpg.Connection) -> None:
        self._conn = conn

    def __call__(self) -> bool:
        return _start(self._conn.close()) is None and self._conn.closed


class _TerminateInChild:
    """Terminates an inherited connection in the child: it must send nothing either."""

    def __init__(self, conn: fastpg.Connection) -> None:
        self._conn = conn

    def __call__(self) -> bool:
        self._conn.terminate()
        return self._conn.closed


# --- the loop goes away ---------------------------------------------------------------------


@pytest.mark.skipif(sys.platform == "win32", reason="counts open fds in /dev/fd")
def test_connections_left_open_when_the_loop_closes_release_everything(dsn: str) -> None:
    # asyncio.run() ends without closing them: once collected (with a ResourceWarning), the
    # sockets and the native objects' descriptors are released and the sessions end.
    name = "edge_loop_closed"
    fds = _open_fds()
    holder: list[object] = []
    run_on_selector_loop(_open_and_leave_open(_tagged(dsn, name), holder))
    with pytest.warns(ResourceWarning, match="unclosed fastpg connection"):
        _drop_all(holder)
    assert _open_fds() == fds
    assert run_on_selector_loop(_backends(dsn, name)) == 0


@pytest.mark.skipif(sys.platform == "win32", reason="counts open fds in /dev/fd")
def test_a_query_in_flight_when_the_loop_closes(dsn: str) -> None:
    name = "edge_loop_closed_busy"
    fds = _open_fds()
    holder: list[object] = []
    run_on_selector_loop(_leave_a_query_in_flight(_tagged(dsn, name), holder))
    with pytest.warns(ResourceWarning, match="unclosed fastpg connection"):
        _drop_all(holder)
    assert _open_fds() == fds
    run_on_selector_loop(_wait_for_no_backends(dsn, name))  # once its pg_sleep is over


@pytest.mark.skipif(sys.platform == "win32", reason="counts open fds in /dev/fd")
@pytest.mark.xfail(
    strict=True,
    reason="open: a task pending when the loop closes, awaiting a native future, forms a "
    "reference cycle through the native connection that the GC can't see (notes/"
    "edge-cases-lifecycle.md, 'Uncollectable cycles through a native connection')",
)
def test_shared_queries_in_flight_when_the_loop_closes(dsn: str) -> None:
    # asyncio.run() cancels the queries' tasks; the pool then spawns its ghost flush (a task
    # awaiting a no-op on the connection), which asyncio.run never sees or cancels.
    name = "edge_loop_closed_shared"
    fds = _open_fds()
    holder: list[object] = []
    run_on_selector_loop(_leave_shared_queries_in_flight(_tagged(dsn, name), holder))
    with warnings.catch_warnings():
        warnings.simplefilter("ignore", ResourceWarning)
        _drop_all(holder)
    assert _open_fds() == fds


def test_a_loop_run_on_another_thread_keeps_serving_its_connection(dsn: str) -> None:
    # One loop, but run_until_complete() called from a thread other than the one it ran on
    # when the connection was opened.
    loop = asyncio.SelectorEventLoop()
    try:
        holder: list[fastpg.Connection] = []
        loop.run_until_complete(_connect_into(dsn, holder))
        conn = holder[0]
        assert _run_in_thread(partial(_run_coroutine_on, loop, _select(conn, 5))) == (5,)
        assert loop.run_until_complete(_select(conn, 6)) == (6,)  # and back
        loop.run_until_complete(conn.close())
    finally:
        loop.close()


@pytest.mark.parametrize("write", _WRITES, ids=lambda write: write.__name__.strip("_"))
def test_a_write_from_another_loop_is_refused_before_it_is_sent(
    dsn: str,
    write: Callable[[fastpg.Connection], Coroutine[Any, Any, None]],
) -> None:
    # E.g. a connection from a session-scoped fixture used in a test's own loop: refused
    # before anything is sent, so nothing is written behind the caller's back.
    loop = asyncio.SelectorEventLoop()
    try:
        holder: list[object] = []
        loop.run_until_complete(_with_table(dsn, holder))
        conn = cast(fastpg.Connection, holder[0])
        with pytest.raises(fastpg.InterfaceError, match="belongs to a different event loop"):
            run_on_selector_loop(write(conn))
        assert loop.run_until_complete(_count(conn)) == 0
        loop.run_until_complete(write(conn))  # and on its own loop, it works
        assert loop.run_until_complete(_count(conn)) > 0
        loop.run_until_complete(conn.close())
        loop.run_until_complete(cast(fastpg.Pool, holder[1]).close())
    finally:
        loop.close()


def test_closing_a_connection_from_another_loop_is_refused(dsn: str) -> None:
    loop = asyncio.SelectorEventLoop()
    try:
        holder: list[fastpg.Connection] = []
        loop.run_until_complete(_connect_into(dsn, holder))
        conn = holder[0]
        with pytest.raises(fastpg.InterfaceError, match="belongs to a different event loop"):
            run_on_selector_loop(conn.close())
        assert not conn.closed
        assert loop.run_until_complete(_select(conn, 2)) == (2,)
        loop.run_until_complete(conn.close())
    finally:
        loop.close()


@pytest.mark.skipif(sys.platform == "win32", reason="counts open fds in /dev/fd")
def test_closing_a_connection_whose_loop_has_closed_abandons_it(dsn: str) -> None:
    # Nothing on its closed loop could finish a graceful close: the session ends at once,
    # and the connection, released, isn't reported as unclosed when dropped.
    name = "edge_other_loop_closed"
    fds = _open_fds()
    holder: list[fastpg.Connection] = []
    run_on_selector_loop(_connect_into(_tagged(dsn, name), holder))
    run_on_selector_loop(holder[0].close())
    assert holder[0].closed
    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter("always")
        holder.clear()
        gc.collect()
    assert not [w for w in caught if issubclass(w.category, ResourceWarning)]
    assert _open_fds() == fds
    run_on_selector_loop(_wait_for_no_backends(dsn, name))


async def test_a_connection_used_from_a_loop_on_another_thread_is_refused(
    conn: fastpg.Connection,
) -> None:
    await conn.execute_script("CREATE TEMP TABLE edge_other_thread (v int)")
    insert = conn.execute("INSERT INTO edge_other_thread VALUES ($1)", 1)
    outcome = await asyncio.to_thread(_run_in_thread, partial(run_on_selector_loop, insert))
    assert isinstance(outcome, fastpg.InterfaceError)
    assert "belongs to a different event loop" in str(outcome)
    assert await conn.select_one("SELECT count(*)::int FROM edge_other_thread") == (0,)
    assert [await _select(conn, i) for i in range(3)] == [(0,), (1,), (2,)]


@pytest.mark.parametrize(
    "use",
    [*_WRITES, _acquired, fastpg.Pool.close],
    ids=lambda use: use.__name__.strip("_"),
)
def test_a_pool_used_from_another_loop_is_refused_before_anything_is_sent(
    dsn: str,
    use: Callable[[fastpg.Pool], Coroutine[Any, Any, None]],
) -> None:
    loop = asyncio.SelectorEventLoop()
    try:
        holder: list[object] = []
        loop.run_until_complete(_with_table(dsn, holder))
        pool = cast(fastpg.Pool, holder[1])
        stats = pool.stats()
        with pytest.raises(fastpg.InterfaceError, match="pool belongs to a different event loop"):
            run_on_selector_loop(use(pool))
        # Nothing sent, and the pool as it was: open, its connection idle, nothing queued.
        assert pool.stats() == stats
        assert not pool.closed
        assert loop.run_until_complete(_count(pool)) == 0
        loop.run_until_complete(_execute(pool))
        assert loop.run_until_complete(_count(pool)) == 1
        loop.run_until_complete(pool.close())
        loop.run_until_complete(cast(fastpg.Connection, holder[0]).close())
    finally:
        loop.close()


@pytest.mark.skipif(sys.platform == "win32", reason="counts open fds in /dev/fd")
def test_closing_a_pool_whose_loop_has_closed_abandons_its_connections(dsn: str) -> None:
    name = "edge_other_loop_closed_pool"
    fds = _open_fds()
    holder: list[object] = []
    run_on_selector_loop(_open_pool_into(_tagged(dsn, name), holder))
    pool = cast(fastpg.Pool, holder[0])
    run_on_selector_loop(pool.close())
    assert pool.closed
    assert pool.stats().size == 0
    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter("always")
        _drop_all(holder)
    assert not [w for w in caught if issubclass(w.category, ResourceWarning)]
    assert _open_fds() == fds
    run_on_selector_loop(_wait_for_no_backends(dsn, name))


@pytest.mark.skipif(sys.platform != "win32", reason="the proactor loop is Windows only")
def test_a_proactor_loop_is_refused() -> None:
    assert sys.platform == "win32"  # for type checkers: ProactorEventLoop is Windows only
    with pytest.raises(fastpg.InterfaceError, match="needs a selector event loop on Windows"):
        asyncio.run(fastpg.connect(""), loop_factory=asyncio.ProactorEventLoop)


# --- garbage collection ---------------------------------------------------------------------


@pytest.mark.skipif(sys.platform == "win32", reason="counts open fds in /dev/fd")
async def test_unclosed_connection_collected_on_another_thread_is_closed(
    dsn: str,
    conn: fastpg.Connection,
) -> None:
    # The Poker path: __del__ runs on a thread other than the loop's.
    name = "edge_gc_thread"
    fds = _open_fds()
    holder: list[fastpg.Connection] = []
    await _connect_into(_tagged(dsn, name), holder)
    await _wait_for_backends(conn, name, 1)
    with warnings.catch_warnings():
        warnings.simplefilter("ignore", ResourceWarning)
        await asyncio.to_thread(holder.clear)
    await _wait_for_backends(conn, name, 0)
    await _wait_for_fds(fds)


@pytest.mark.skipif(sys.platform == "win32", reason="counts open fds in /dev/fd")
@pytest.mark.timeout(120)
async def test_connections_opened_and_dropped_in_a_loop_leak_nothing(
    dsn: str,
    conn: fastpg.Connection,
) -> None:
    name = "edge_gc_loop"
    tagged = _tagged(dsn, name)
    for _ in range(20):  # warm up: allocator pools, caches
        await _open_and_drop(tagged)
    await _wait_for_backends(conn, name, 0)
    fds = _open_fds()
    rss = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
    for _ in range(300):
        await _open_and_drop(tagged)
    await _wait_for_backends(conn, name, 0)
    await _wait_for_fds(fds)
    grown = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss - rss
    assert grown < (64 << 20 if sys.platform == "darwin" else 64 << 10)  # bytes / KiB


@pytest.mark.skipif(sys.platform == "win32", reason="counts open fds in /dev/fd")
def test_dropping_an_unclosed_pool_keeps_it_running_until_its_loop_ends(dsn: str) -> None:
    # Its upkeep task (owned by the loop) keeps it alive, like an unclosed asyncio.Server:
    # dropping the last reference closes nothing. Once the loop ends, its connections are
    # collected (with a ResourceWarning each) and their sessions end.
    name = "edge_gc_pool"
    fds = _open_fds()
    with pytest.warns(ResourceWarning, match="unclosed fastpg connection"):
        alive = _run_and_collect(_drop_pool(dsn, name))
    assert alive == 2
    assert _open_fds() == fds
    assert run_on_selector_loop(_backends(dsn, name)) == 0


# --- fork() ---------------------------------------------------------------------------------


@pytest.mark.skipif(not hasattr(os, "fork"), reason="needs os.fork")
async def test_a_forked_child_dropping_the_connection_leaves_the_parent_alone(
    dsn: str,
) -> None:
    holder: list[fastpg.Connection] = []
    await _connect_into(dsn, holder)  # the only reference: the child's clear() drops it
    assert _fork(_DropInChild(holder)) == 0
    # The child's __del__ must not have closed the parent's session (a Terminate on the
    # socket both processes share).
    assert [await _select(holder[0], i) for i in range(3)] == [(0,), (1,), (2,)]
    await holder[0].close()


@pytest.mark.skipif(not hasattr(os, "fork"), reason="needs os.fork")
async def test_a_forked_child_using_the_connection_gets_an_error(
    conn: fastpg.Connection,
) -> None:
    assert _fork(_QueryInChild(conn)) == 0
    assert [await _select(conn, i) for i in range(3)] == [(0,), (1,), (2,)]


@pytest.mark.skipif(not hasattr(os, "fork"), reason="needs os.fork")
async def test_a_forked_child_closing_the_connection_leaves_the_parent_alone(
    conn: fastpg.Connection,
) -> None:
    assert _fork(_CloseInChild(conn)) == 0
    assert [await _select(conn, i) for i in range(3)] == [(0,), (1,), (2,)]


@pytest.mark.skipif(not hasattr(os, "fork"), reason="needs os.fork")
async def test_a_forked_child_terminating_the_connection_leaves_the_parent_alone(
    conn: fastpg.Connection,
) -> None:
    assert _fork(_TerminateInChild(conn)) == 0
    assert [await _select(conn, i) for i in range(3)] == [(0,), (1,), (2,)]
