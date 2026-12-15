"""Connections and transactions.

A connection is bound to the event loop that opened it, and that loop's thread runs its
PostgreSQL protocol; fastpg starts no threads of its own. ``connect()`` connects the socket
in Python (host names are resolved with ``loop.getaddrinfo``; numeric addresses need no
resolver thread). The Rust core (``fastpg._native``) then drives it from ``loop.add_reader``
/ ``add_writer`` callbacks, polling xitca-postgres's handshake, driver and queries as tasks
on the loop thread.
"""

import asyncio
import os
import socket
import sys
import warnings
from collections.abc import AsyncGenerator, Awaitable, Callable, Generator, Iterable, Sequence
from contextlib import AbstractAsyncContextManager, asynccontextmanager, contextmanager, suppress
from dataclasses import dataclass, field
from functools import partial
from pathlib import Path
from types import TracebackType
from typing import Any, ClassVar, Literal, LiteralString, Self, overload

import msgspec

from fastpg import _writes
from fastpg._group import grouping_for
from fastpg._listen import Channels, Listener, NotifyQuery, Payload, PayloadDecoder
from fastpg._named import NamedBinder, NamedParams
from fastpg._native import (
    Cancel,
    SocketOptions,
    after_fork_in_child,
    dsn_socket_options,
    dsn_targets,
)
from fastpg._native import Connection as NativeConnection
from fastpg._native import Listener as NativeListener
from fastpg._nulls import null_value_error
from fastpg._spec import Plan, Planner
from fastpg._template import Template, TemplateCompiler
from fastpg.errors import (
    ConnectError,
    DatabaseError,
    DecodeError,
    FastPGError,
    InterfaceError,
    UnsupportedTypeError,
)

type Strategy = Literal["auto", "direct", "msgpack", "json"]
"""How rows become ``into=`` objects (``msgspec.Struct`` or pydantic ``BaseModel``).

* ``"direct"``: Rust decodes each column and builds the object itself: Structs via their
  ``__init__`` (vectorcall, no intermediate containers), pydantic models like
  ``model_construct`` (``__dict__`` + slots, no validation). Field types are checked against
  column types once per statement. Not available when the type needs validation
  (constraints, validators, enums, literals, ...).
* ``"msgpack"`` (msgspec only): Rust encodes rows as MessagePack; a cached
  ``msgspec.msgpack.Decoder`` builds and fully validates them. MessagePack has no decimal
  type, so a ``Decimal`` inside a ``json``/``jsonb`` value loses digits (``1.10`` gives
  ``Decimal('1.1')``); ``"auto"`` uses ``"json"`` for such Structs instead, but not for a
  plain ``Decimal`` field read from a ``json``/``jsonb`` number.
* ``"json"``: Rust encodes rows as JSON; ``msgspec.json.Decoder`` or pydantic-core's
  ``validate_json`` builds and fully validates them.
* ``"auto"`` (default): ``"direct"`` when possible, otherwise ``"msgpack"`` (msgspec, or
  ``"json"`` when a ``Decimal`` sits inside a list, dict or nested type) or ``"json"``
  (pydantic).

``into=dict`` and ``into=`` a ``NamedTuple`` are always built directly; ``"msgpack"`` and
``"json"`` raise ``UnsupportedTypeError`` for them.
"""

type IsolationLevel = Literal[
    "read_uncommitted",
    "read_committed",
    "repeatable_read",
    "serializable",
]
"""Transaction isolation level for ``transaction(isolation=...)``.

``None`` (the default there) keeps the server's ``default_transaction_isolation``.
"""

_ONE = 0
_ONE_OR_NONE = 1
_ALL = 2

_OTHER_LOOP = (
    "this connection belongs to a different event loop (the one that opened it): open it, or"
    " its pool, inside the loop that uses it"
)
"""The refusal of a connection used from another event loop (the native one says the same)."""

# In a fork()ed child, connections inherited from the parent share its sockets: they refuse
# to run anything, and closing or dropping one leaves the parent's session alone.
if sys.platform != "win32":  # Windows has no fork()
    os.register_at_fork(after_in_child=after_fork_in_child)


def context_manager[**P, T](
    func: Callable[P, AsyncGenerator[T]],
) -> Callable[P, AbstractAsyncContextManager[T]]:
    """``asynccontextmanager``, typed as returning ``AbstractAsyncContextManager``: type
    checkers then show that, not contextlib's private ``_AsyncGeneratorContextManager``."""
    return asynccontextmanager(func)


def cancelling() -> bool:
    """Whether the running task is being cancelled (``asyncio.timeout``, ``Task.cancel()``).

    Clean-up on the way out of a cancelled call (a rollback, a session reset) is then sent
    but not waited for: the caller must not wait for a server that may be slow or not
    answering at all, which is what the cancellation is often about.
    """
    task = asyncio.current_task()
    return task is not None and task.cancelling() > 0


def _forget(future: asyncio.Future[None]) -> None:
    """Retrieve the outcome of a statement nobody awaits (else asyncio logs its error)."""
    if not future.cancelled():
        future.exception()


@dataclass(slots=True, eq=False)
class _Queries:
    """The query methods of `Connection` and `Transaction`, run on one native connection.

    A statement whose caller gives up (a cancelled task, ``asyncio.timeout``) is cancelled on
    the server if it is the only one in flight on the connection (see `_Canceller`).
    """

    _native: NativeConnection
    _loop: asyncio.AbstractEventLoop
    _canceller: "_Canceller"
    _templates: ClassVar[TemplateCompiler] = TemplateCompiler(max_size=1024)
    _named: ClassVar[NamedBinder] = NamedBinder(1024)

    @staticmethod
    async def _decoded(
        future: asyncio.Future[bytes | None],
        decode: Callable[[bytes], object],
        error: type[Exception],
        into: type[Any],
    ) -> object:
        """The result of a msgpack/json fetch, decoded (and validated) by `decode`.

        A NULL in a field that isn't optional raises `NullValueError`, as the direct route
        does; any other failure, `DecodeError`.
        """
        data = await future
        if data is None:
            return None
        try:
            return decode(data)
        except error as e:
            message = str(e)
            if "got `ext`" in message:  # only JSON integers beyond 64 bits are sent as ext
                message += (
                    ": a JSON integer beyond 64 bits, which MessagePack can't hold; with"
                    " strategy='msgpack' only a field typed Any takes it, strategy='json' reads"
                    " it into any field"
                )
            raise (null_value_error(e, into) or DecodeError(message)) from e

    def _fetch_encoded(
        self,
        future: asyncio.Future[Any],
        query: str,
        params: tuple[object, ...],
        shape: int,
        plan: Plan[Any],
        strategy: Strategy,
        into: type[Any],
    ) -> Awaitable[Any]:
        """The msgpack and json routes: Rust encodes the rows, msgspec/pydantic decodes them."""
        if strategy == "msgpack":
            one, many, error = plan.msgpack_one, plan.msgpack_many, plan.msgpack_error
        elif strategy != "json":
            msg = f"invalid strategy {strategy!r}: expected 'auto', 'direct', 'msgpack' or 'json'"
            raise ValueError(msg)
        else:
            one, many, error = plan.json_one, plan.json_many, plan.json_error
        if one is None or many is None or error is not None:
            detail = f"; direct construction unavailable: {plan.direct_error}"
            msg = f"strategy={strategy!r} unavailable: {error}{detail if plan.direct_error else ''}"
            raise UnsupportedTypeError(msg)
        if strategy == "msgpack":
            self._native.fetch_msgpack(
                future,
                query,
                params,
                shape,
                plan.text_columns,
                plan.field_columns,
                plan.uuid_columns,
            )
        else:
            self._native.fetch_json(
                future,
                query,
                params,
                shape,
                plan.text_columns,
                plan.field_columns,
                non_finite_floats=plan.json_non_finite_floats,
            )
        decode = many if shape == _ALL else one
        return self._decoded(future, decode, plan.validation_error, into)

    def _fetch(
        self,
        future: asyncio.Future[Any],
        query: str | Template,
        params: tuple[object, ...],
        shape: int,
        into: type[Any] | None,
        strategy: Strategy,
    ) -> Awaitable[Any]:
        """Submit the query, with ``future`` as its native result future, and return what
        resolves to its result.

        Not a coroutine: the tuple and direct routes return ``future`` itself, so a query
        method awaits it without a coroutine in between (the msgpack and json routes return
        a coroutine awaiting it).
        """
        if isinstance(query, Template):
            query, params = self._templates.bind(query, params)
        if into is None:
            self._native.fetch(future, query, params, shape)
            return future
        plan = Planner.plan_for(into)
        if strategy == "auto":
            strategy = "direct" if plan.spec is not None else plan.fallback
        if strategy == "direct":
            if plan.spec is None:
                msg = f"strategy='direct' unavailable: {plan.direct_error}"
                raise UnsupportedTypeError(msg)
            self._native.fetch(future, query, params, shape, plan.spec)
            return future
        return self._fetch_encoded(future, query, params, shape, plan, strategy, into)

    def _close_listener(self, listener: NativeListener) -> asyncio.Future[None] | None:
        """Close ``listener`` and send UNLISTEN for the channels no other listener here
        uses; the UNLISTEN's future, or None when there is nothing to send (a connection
        already closed listens to nothing any more)."""
        names = listener.close()
        if not names or self._native.closed:
            return None
        future: asyncio.Future[None] = self._loop.create_future()
        self._native.execute_script(future, Channels.script("UNLISTEN", names))
        return future

    def _send_unlisten(self, listener: NativeListener) -> None:
        """`_close_listener`, without waiting for the UNLISTEN (see `cancelling`)."""
        with suppress(FastPGError):
            future = self._close_listener(listener)
            if future is not None:
                future.add_done_callback(_forget)

    async def _unlisten(self, listener: NativeListener, exc: BaseException | None) -> None:
        """`_close_listener`, waiting for the UNLISTEN unless the task is being cancelled.
        While ``exc`` propagates, a failure is noted on it rather than raised."""
        if cancelling():
            self._send_unlisten(listener)
            return
        try:
            future = self._close_listener(listener)
            if future is not None:
                await future
        except FastPGError as e:
            if exc is None:
                raise
            exc.add_note(f"fastpg: UNLISTEN failed too: {e}")

    @context_manager
    async def _listen(
        self,
        names: list[str],
        decoder: PayloadDecoder[Any],
        max_queued: int,
        *,
        unlisten: bool,
    ) -> AsyncGenerator[Listener[Any]]:
        """``listen()``'s block, for checked ``names`` and a built ``decoder``. ``unlisten``:
        send UNLISTEN on exit; a pooled connection skips it, as the session reset that
        follows UNLISTENs everything."""
        listener = self._native.listen(names, max_queued)
        future: asyncio.Future[None] = self._loop.create_future()
        try:
            self._native.execute_script(future, Channels.script("LISTEN", names))
            await future
        except BaseException:
            if unlisten:
                self._send_unlisten(listener)  # a cancelled LISTEN may still run
            else:
                listener.close()
            raise
        try:
            yield Listener(listener, self._loop, decoder)
        except BaseException as e:
            if unlisten:
                await self._unlisten(listener, e)
            else:
                listener.close()
            raise
        if unlisten:
            await self._unlisten(listener, None)
        else:
            listener.close()

    @overload
    async def select_one(
        self,
        query: LiteralString | Template,
        /,
        *args: object,
        params: NamedParams | None = None,
        into: type[dict[Any, Any]],
        strategy: Strategy = "auto",
    ) -> dict[str, Any]: ...
    @overload
    async def select_one[T](
        self,
        query: LiteralString | Template,
        /,
        *args: object,
        params: NamedParams | None = None,
        into: type[T],
        strategy: Strategy = "auto",
    ) -> T: ...
    @overload
    async def select_one(
        self,
        query: LiteralString | Template,
        /,
        *args: object,
        params: NamedParams | None = None,
    ) -> tuple[Any, ...]: ...
    async def select_one(
        self,
        query: LiteralString | Template,
        /,
        *args: object,
        params: NamedParams | None = None,
        into: type[Any] | None = None,
        strategy: Strategy = "auto",
    ) -> object:
        """Return exactly one row.

        Raises NoRowsError for an empty result and TooManyRowsError for more than one row.
        """
        if params is not None:
            query, args = self._named.bind(query, args, params)
        future: asyncio.Future[Any] = self._loop.create_future()
        try:
            return await self._fetch(future, query, args, _ONE, into, strategy)
        except asyncio.CancelledError:
            self._canceller.abandon(future)
            raise

    @overload
    async def select_one_or_none(
        self,
        query: LiteralString | Template,
        /,
        *args: object,
        params: NamedParams | None = None,
        into: type[dict[Any, Any]],
        strategy: Strategy = "auto",
    ) -> dict[str, Any] | None: ...
    @overload
    async def select_one_or_none[T](
        self,
        query: LiteralString | Template,
        /,
        *args: object,
        params: NamedParams | None = None,
        into: type[T],
        strategy: Strategy = "auto",
    ) -> T | None: ...
    @overload
    async def select_one_or_none(
        self,
        query: LiteralString | Template,
        /,
        *args: object,
        params: NamedParams | None = None,
    ) -> tuple[Any, ...] | None: ...
    async def select_one_or_none(
        self,
        query: LiteralString | Template,
        /,
        *args: object,
        params: NamedParams | None = None,
        into: type[Any] | None = None,
        strategy: Strategy = "auto",
    ) -> object:
        """Return the only row, or None for an empty result (TooManyRowsError for >1 row)."""
        if params is not None:
            query, args = self._named.bind(query, args, params)
        future: asyncio.Future[Any] = self._loop.create_future()
        try:
            return await self._fetch(future, query, args, _ONE_OR_NONE, into, strategy)
        except asyncio.CancelledError:
            self._canceller.abandon(future)
            raise

    @overload
    async def select_many(
        self,
        query: LiteralString | Template,
        /,
        *args: object,
        params: NamedParams | None = None,
        into: type[dict[Any, Any]],
        strategy: Strategy = "auto",
    ) -> list[dict[str, Any]]: ...
    @overload
    async def select_many[T](
        self,
        query: LiteralString | Template,
        /,
        *args: object,
        params: NamedParams | None = None,
        into: type[T],
        strategy: Strategy = "auto",
    ) -> list[T]: ...
    @overload
    async def select_many(
        self,
        query: LiteralString | Template,
        /,
        *args: object,
        params: NamedParams | None = None,
    ) -> list[tuple[Any, ...]]: ...
    async def select_many(
        self,
        query: LiteralString | Template,
        /,
        *args: object,
        params: NamedParams | None = None,
        into: type[Any] | None = None,
        strategy: Strategy = "auto",
    ) -> object:
        """Return every row."""
        if params is not None:
            query, args = self._named.bind(query, args, params)
        future: asyncio.Future[Any] = self._loop.create_future()
        try:
            return await self._fetch(future, query, args, _ALL, into, strategy)
        except asyncio.CancelledError:
            self._canceller.abandon(future)
            raise

    async def select_and_group[T: msgspec.Struct](
        self,
        query: LiteralString | Template,
        /,
        *args: object,
        params: NamedParams | None = None,
        into: type[T],
        strategy: Strategy = "auto",
    ) -> list[T]:
        """Return the rows grouped into `into` Structs: one per group of rows, in the order
        each group's first row arrives.

        Rows with equal values in all of `into`'s fields that aren't lists form a group.
        Each ``list[X]`` field collects one value per row of its group, in row order, from
        the column of the same name. A ``list[S]`` field, ``S`` a Struct, collects one ``S``
        per row, from the columns named ``<field>__<S field>`` (e.g. ``items__sku``); a row
        where all of those are NULL (a LEFT JOIN without a match) adds none.

        Columns match fields as for ``select_many(..., into=...)``, with the same errors;
        a NULL fits a list field only if its item type allows None. Raises ``TypeError``
        before running the query if `into` isn't a Struct with a list field, and when a
        group key value is unhashable.
        """
        grouping = grouping_for(into)
        rows = await self.select_many(
            query,
            *args,
            params=params,
            into=grouping.row,
            strategy=strategy,
        )
        return grouping.group(rows)

    async def execute(
        self,
        query: LiteralString | Template,
        /,
        *args: object,
        params: NamedParams | None = None,
    ) -> int:
        """Run a statement (prepared, with parameters) and return the affected row count."""
        if params is not None:
            query, args = self._named.bind(query, args, params)
        elif isinstance(query, Template):
            query, args = self._templates.bind(query, args)
        future: asyncio.Future[int] = self._loop.create_future()
        self._native.execute(future, query, args)
        try:
            return await future
        except asyncio.CancelledError:
            self._canceller.abandon(future)
            raise

    async def notify(self, channel: str, payload: Payload = "") -> None:
        """Send a notification to the listeners of `channel` (``SELECT pg_notify($1, $2)``).

        A ``str`` payload is sent as it is; anything ``params=`` takes as JSON
        (``ParameterError`` for a NaN or an infinity in it, as for any JSON parameter).
        The channel name is exact (case-sensitive). Inside a transaction, it is
        delivered only if the transaction commits.
        """
        query, value = NotifyQuery.for_payload(payload)
        # execute() itself: a private copy of its body would add a coroutine layer to it.
        await self.execute(query, channel, value)

    async def execute_script(self, query: LiteralString | Template, /) -> None:
        """Run one or more `;`-separated statements without parameters (simple protocol).

        A t-string may splice in ``Identifier``s and fragments, but has no value parameters.
        """
        if isinstance(query, Template):
            query = self._templates.script(query)
        future: asyncio.Future[None] = self._loop.create_future()
        self._native.execute_script(future, query)
        try:
            await future
        except asyncio.CancelledError:
            self._canceller.abandon(future)
            raise

    async def execute_many(self, query: LiteralString, rows: Iterable[Sequence[object]], /) -> int:
        """Run `query` once per row of positional parameters; return the total row count.

        One prepared statement; rows are encoded in Rust and pipelined (no round trip per
        row). All-or-nothing: on an error (``exc.row_index`` names the failing row) or
        cancellation nothing is written, and an open transaction is left as it was.
        Concurrent queries on this connection wait until the call completes.
        """
        abandon = self._canceller.abandon
        return await _writes.execute_many(self._native, self._loop, query, rows, abandon)

    async def insert_many(
        self,
        table: _writes.Table,
        rows: Iterable[object],
        /,
        *,
        columns: Sequence[str] | None = None,
    ) -> int:
        """``INSERT`` rows into `table` (pipelined, like `execute_many`); return the count.

        Rows are msgspec Structs or pydantic models (columns: their encoded field names /
        aliases), mappings (columns: the first row's keys) or sequences (columns: the
        table's, in order). `columns` selects/orders the columns explicitly. `table` is
        ``"name"``, ``"schema.name"`` or a tuple of parts; names are quoted (exact match).
        """
        abandon = self._canceller.abandon
        return await _writes.insert_many(self._native, self._loop, table, rows, columns, abandon)

    async def copy_in(
        self,
        table: _writes.Table,
        rows: Iterable[object],
        /,
        *,
        columns: Sequence[str] | None = None,
    ) -> int:
        """Load rows with binary ``COPY ... FROM STDIN``; return the number of rows copied.

        The fastest way to load many rows. Same row kinds and `columns` rules as
        `insert_many`; values are encoded in Rust for the table's column types and streamed
        in chunks. All-or-nothing, like `execute_many`.
        """
        abandon = self._canceller.abandon
        return await _writes.copy_in(self._native, self._loop, table, rows, columns, abandon)


def _running_loop() -> asyncio.AbstractEventLoop | None:
    """The event loop running on this thread, if any."""
    try:
        return asyncio.get_running_loop()
    except RuntimeError:
        return None


def _close_dropped(native: NativeConnection, loop: asyncio.AbstractEventLoop) -> None:
    """Close a connection garbage-collected while open; on its loop's thread."""
    native.close()
    loop.remove_reader(native.fileno())


@dataclass(slots=True, eq=False)
class Connection(_Queries):
    """A single PostgreSQL connection bound to the event loop it was opened on.

    Run queries on it directly: ``await conn.select_one(...)``. Statements are prepared on
    first use and cached per connection (keyed by SQL text); results use PostgreSQL's binary
    format. A query is SQL with ``$1, $2, ...`` placeholders plus positional parameters, SQL
    with ``:name`` placeholders plus ``params=`` (a Struct, dataclass, pydantic model or
    mapping), or a t-string whose interpolations become the parameters
    (``t"... WHERE id = {pid}"``); see ``fastpg.Identifier`` for interpolating names.

    Concurrent queries from multiple tasks are pipelined over the one connection.
    Use as an async context manager, or call `close()` (`terminate()` to close at once).

    A query whose caller gives up (a cancelled task, ``asyncio.timeout``) is cancelled on the
    server too if it is the only one in flight on the connection; the connection's next
    queries wait until that cancel is done.
    """

    _closed: asyncio.Future[None]
    _released: bool = field(init=False, default=False)
    _transaction: "Transaction | None" = field(init=False, default=None)

    def _release(self) -> None:
        if not self._released:
            self._released = True
            if not self._loop.is_closed():
                self._loop.remove_reader(self._native.fileno())

    async def _close(self) -> None:
        if self._native.inherited:  # a fork()ed child: the session is the parent's to close
            self._released = True
            return
        if asyncio.get_running_loop() is not self._loop:  # would close it, then fail to wait
            if not self._loop.is_closed():
                raise InterfaceError(_OTHER_LOOP)
            # No callback of its loop will run again to finish a close: close at once, as
            # __del__ does then (tasks dropped unpolled, the socket closed).
            self._released = True
            self._native.abandon()
            return
        self._native.close()
        try:
            # Shielded: every close() call awaits the one future, so its cancellation is
            # this caller's alone (a later close() doesn't raise CancelledError).
            await asyncio.shield(self._closed)
        except asyncio.CancelledError:
            # A caller giving up (a timeout: close() waits for queries in flight) closes
            # at once, as asyncpg does: nothing is left open.
            self._native.terminate()
            raise
        finally:
            # The mailbox reader (for wake-ups from other threads) can go, and the
            # connection doesn't count as unclosed.
            self._release()
            self._canceller.stop()

    def _terminate(self) -> None:
        if self._native.inherited:  # a fork()ed child: the session is the parent's
            self._released = True
            return
        self._native.terminate()
        self._release()
        self._canceller.stop()

    @property
    def closed(self) -> bool:
        return self._native.closed

    @property
    def cached_statements(self) -> int:
        """Number of server-side prepared statements currently cached for this connection."""
        return self._native.statement_cache_len()

    def transaction(
        self,
        *,
        isolation: IsolationLevel | None = None,
        readonly: bool = False,
        deferrable: bool = False,
    ) -> "Transaction":
        """Start a transaction: ``async with conn.transaction() as tx: await tx.execute(...)``.

        Commits when the block exits normally and rolls back when it raises. Only one
        transaction can be active per connection (nest with ``tx.savepoint()``).

        The connection is still shared while the block runs: queries other tasks send
        through this Connection meanwhile are pipelined into the same session, so they run
        inside the transaction. Keep a connection with an open transaction to one task, e.g.
        via ``Pool.transaction()`` / ``Pool.acquire()``.
        """
        if self._transaction is not None and self._transaction.active:
            msg = "a transaction is already active on this connection; use tx.savepoint()"
            raise InterfaceError(msg)
        self._transaction = Transaction(
            self,
            isolation=isolation,
            readonly=readonly,
            deferrable=deferrable,
            _pre_commit="SELECT 1",
        )
        return self._transaction

    @overload
    def listen(
        self,
        *channels: str,
        into: type[dict[Any, Any]],
        max_queued: int = 10_000,
    ) -> AbstractAsyncContextManager[Listener[dict[str, Any]]]: ...
    @overload
    def listen[T = str](
        self,
        *channels: str,
        into: type[T] = str,
        max_queued: int = 10_000,
    ) -> AbstractAsyncContextManager[Listener[T]]: ...
    @context_manager
    async def listen(
        self,
        *channels: str,
        into: type[Any] = str,
        max_queued: int = 10_000,
    ) -> AsyncGenerator[Listener[Any]]:
        """Receive notifications: ``async with conn.listen("jobs") as listener:``, then
        ``async for n in listener:`` (each `Notification`).

        LISTEN on entry, UNLISTEN on exit. Channel names are exact (quoted, so
        case-sensitive); at least one is needed. The connection still runs queries while
        the block is open. See `Listener` for ``max_queued`` and a lost connection.

        Payloads are ``str``s as sent (``into=str``, the default), or decoded from JSON into
        ``into=``, which takes the types query methods take there (TypeError for others).

        Refused (``InterfaceError``) inside a transaction: its rollback would undo the
        LISTEN, and the listener would never receive anything.
        """
        if self._transaction is not None and self._transaction.active:
            msg = (
                "listen() inside a transaction is refused: a rollback would undo its LISTEN;"
                " open the listener before the transaction, or on another connection"
            )
            raise InterfaceError(msg)
        names = Channels(channels, max_queued).names
        decoder = PayloadDecoder.build(into)
        async with self._listen(names, decoder, max_queued, unlisten=True) as listener:
            yield listener

    async def close(self) -> None:
        """Close gracefully: in-flight queries complete, then the session is terminated.

        The Terminate message is sent and the socket closed without waiting for the server
        to answer. If the call is cancelled (e.g. by ``asyncio.timeout``), the connection
        is closed at once, as by `terminate()`.
        """
        await self._close()

    def terminate(self) -> None:
        """Close at once: pending and in-flight queries fail with `ConnectionClosedError`.

        Sends nothing to the server, which ends the session when it sees the socket close.
        Safe to call more than once, after `close()`, or on a connection already lost. Call
        it on the connection's event loop.
        """
        self._terminate()

    def __del__(self) -> None:
        if self._released:
            return
        self._released = True
        if self._native.inherited:  # a fork()ed child: not ours to close (nor its loop's)
            return
        warnings.warn(f"unclosed fastpg connection {self!r}", ResourceWarning, stacklevel=1)
        if self._loop.is_closed():
            # No loop callback will finish a close: end the session and free the socket now.
            self._native.abandon()
        elif _running_loop() is self._loop:
            _close_dropped(self._native, self._loop)
        else:
            # E.g. the garbage collector ran on another thread: the close must run on the
            # loop's (unregistering the mailbox from here would also lose its wake-up).
            try:
                self._loop.call_soon_threadsafe(_close_dropped, self._native, self._loop)
            except RuntimeError:  # the loop closed in the meantime
                self._native.abandon()

    async def __aenter__(self) -> Self:
        return self

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        tb: TracebackType | None,
    ) -> None:
        await self._close()


@dataclass(slots=True, eq=False)
class Checkout(Connection):
    """A `Connection` on a pooled session, for ``Pool.acquire()``'s block (not public API).

    Once the block ends it refuses everything (``InterfaceError``): a reference kept after
    the block can't reach the session, which the pool may have handed to another caller.
    """

    @classmethod
    @contextmanager
    def of(cls, conn: Connection) -> Generator[Connection]:
        """A checkout of ``conn``'s session for the length of the ``with`` block."""
        view = cls(conn._native.acquire_view(), conn._loop, conn._canceller, conn._closed)
        view._released = True  # the pool owns the session: dropping the view closes nothing
        try:
            yield view
        finally:
            view._native.set_active(False)


class Transaction(_Queries):
    """A transaction on one connection, with the connection's query methods run inside it.

    Use as ``async with conn.transaction() as tx:`` (or ``Pool.transaction()``): BEGIN on
    entry, COMMIT when the block exits normally, ROLLBACK when it raises (cancellation
    included). ``async with tx.savepoint():`` nests a savepoint that is rolled back, and the
    exception re-raised, if its block raises.

    COMMIT is preceded, in the same round trip, by a statement that fails when the
    transaction is already aborted (an error was caught inside the block and the block went
    on). PostgreSQL would turn that COMMIT into a silent ROLLBACK; here the block raises the
    server's ``DatabaseError`` (SQLSTATE 25P02) instead, after rolling back.

    Its query methods raise ``InterfaceError`` outside the block (before BEGIN, after COMMIT
    or ROLLBACK): they would run outside the transaction, and once ``Pool.transaction()``
    has released the connection, maybe inside another caller's.
    """

    __slots__ = ("_begin", "_depth", "_pre_commit", "_session", "_state")

    _NEW: ClassVar[int] = 0
    _ACTIVE: ClassVar[int] = 1
    _DONE: ClassVar[int] = 2

    _ISOLATION: ClassVar[dict[str, str]] = {
        "read_uncommitted": "READ UNCOMMITTED",
        "read_committed": "READ COMMITTED",
        "repeatable_read": "REPEATABLE READ",
        "serializable": "SERIALIZABLE",
    }

    def __init__(
        self,
        conn: Connection,
        *,
        isolation: IsolationLevel | None = None,
        readonly: bool = False,
        deferrable: bool = False,
        _pre_commit: str | None = None,
    ) -> None:
        # Only conn.transaction() and pool.transaction() create one: without _pre_commit,
        # direct construction is refused. _pre_commit runs right before COMMIT and must fail
        # inside an aborted transaction (any statement does). The pool passes its
        # session-reset statements here, saving a round trip.
        if _pre_commit is None:
            msg = "use `conn.transaction()` or `pool.transaction()` to create a Transaction"
            raise TypeError(msg)
        # The query methods use a view of the session that refuses them unless the
        # transaction is active; BEGIN, COMMIT, ROLLBACK and savepoints use the session.
        super().__init__(conn._native.transaction_view(), conn._loop, conn._canceller)
        self._session = conn._native
        begin = ["BEGIN"]
        if isolation is not None:
            try:
                begin.append(f"ISOLATION LEVEL {self._ISOLATION[isolation]}")
            except KeyError:
                msg = f"invalid isolation level {isolation!r}"
                raise ValueError(msg) from None
        if readonly:
            begin.append("READ ONLY")
        if deferrable:
            begin.append("DEFERRABLE")
        self._begin = " ".join(begin)
        self._pre_commit = _pre_commit
        self._depth = 0
        self._state = self._NEW

    async def _script(self, query: str) -> None:
        future: asyncio.Future[None] = self._loop.create_future()
        self._session.execute_script(future, query)
        await future

    def _send_rollback(self, query: str) -> None:
        """Send a rollback without waiting for it: the connection runs it before anything
        sent after it. A connection already closed has nothing left to roll back."""
        future: asyncio.Future[None] = self._loop.create_future()
        future.add_done_callback(_forget)
        with suppress(FastPGError):
            self._session.execute_script(future, query)

    async def _rollback(self, query: str, exc: BaseException) -> None:
        """Run a rollback while ``exc`` propagates; a failure is noted on ``exc``, not raised.

        Not waited for when the caller is being cancelled (see `cancelling`).
        """
        if cancelling():
            self._send_rollback(query)
            return
        try:
            await self._script(query)
        except FastPGError as e:
            exc.add_note(f"fastpg: {query!r} failed too: {e}")

    async def _commit(self) -> None:
        try:
            await self._script(f"{self._pre_commit}; COMMIT")
        except DatabaseError as e:
            if e.sqlstate == "25P02":  # in_failed_sql_transaction: COMMIT never ran
                e.add_note("fastpg: the transaction was aborted by an earlier error; rolled back")
                await self._rollback("ROLLBACK", e)
            raise

    @property
    def active(self) -> bool:
        """True between BEGIN and COMMIT/ROLLBACK."""
        return self._state == self._ACTIVE

    @context_manager
    async def savepoint(self) -> AsyncGenerator[Self]:
        """Nest a savepoint: released on normal exit, rolled back to if the block raises."""
        if self._state != self._ACTIVE:
            msg = "savepoint() needs an active transaction"
            raise InterfaceError(msg)
        depth = self._depth + 1
        name = f"fastpg_savepoint_{depth}"
        await self._script(f"SAVEPOINT {name}")
        self._depth = depth
        try:
            yield self
        except BaseException as e:
            await self._rollback(f"ROLLBACK TO SAVEPOINT {name}; RELEASE SAVEPOINT {name}", e)
            raise
        else:
            await self._script(f"RELEASE SAVEPOINT {name}")
        finally:
            self._depth = depth - 1

    async def __aenter__(self) -> Self:
        if self._state != self._NEW:
            msg = "a Transaction can only be entered once"
            raise InterfaceError(msg)
        self._state = self._ACTIVE
        try:
            await self._script(self._begin)
        except BaseException as e:
            self._state = self._DONE
            if isinstance(e, asyncio.CancelledError):  # BEGIN may still run server-side
                await self._rollback("ROLLBACK", e)
            raise
        self._native.set_active(True)
        return self

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        tb: TracebackType | None,
    ) -> None:
        self._state = self._DONE
        self._native.set_active(False)
        if exc is None:
            await self._commit()
        else:
            await self._rollback("ROLLBACK", exc)


@dataclass(slots=True, eq=False)
class Fetcher(_Queries):
    """A connection's statement paths, for the pool (not public API).

    The pool already holds a statement's parameters as a tuple. Going through
    ``conn.select_*(query, *args, into=..., strategy=...)`` would repack them (a
    ``*args`` and keyword call, ~80 ns) and add a coroutine layer, on every shared
    statement; each method here is one plain call. Each submits the statement when called
    (not when awaited), with the caller's ``future`` as its native result future: the pool
    submits a waiting statement on its caller's behalf, and the caller awaits ``future``.
    """

    @classmethod
    def of(cls, conn: Connection) -> Self:
        return cls(conn._native, conn._loop, conn._canceller)

    def listen(
        self,
        names: list[str],
        decoder: PayloadDecoder[Any],
        max_queued: int,
    ) -> AbstractAsyncContextManager[Listener[Any]]:
        """``Pool.listen()``'s block on this connection: no UNLISTEN on exit, as the pool's
        session reset follows."""
        return self._listen(names, decoder, max_queued, unlisten=False)

    def has_listeners(self) -> bool:
        """Whether a listener is open on the session (by ``listen()`` on the pool or on an
        ``acquire()`` block's connection)."""
        return self._native.has_listeners()

    def fetch(
        self,
        future: asyncio.Future[Any],
        query: str,
        params: tuple[object, ...],
        shape: int,
        into: type[Any] | None,
        strategy: Strategy,
    ) -> Awaitable[Any]:
        """``select_one`` (shape 0), ``select_one_or_none`` (1) or ``select_many`` (2).

        Returns ``future`` itself, or (msgpack and json) a coroutine that decodes its result.
        """
        return self._fetch(future, query, params, shape, into, strategy)

    def send_execute(
        self,
        future: asyncio.Future[Any],
        query: str,
        params: tuple[object, ...],
    ) -> None:
        """``execute``: ``future`` gets the affected row count."""
        self._native.execute(future, query, params)

    def send_script(self, future: asyncio.Future[Any], query: str) -> None:
        """``execute_script``: ``future`` gets None."""
        self._native.execute_script(future, query)

    def abandon(self, future: asyncio.Future[Any]) -> None:
        """The caller awaiting ``future`` (a statement sent here) gave up on it: see
        `_Canceller.abandon`."""
        self._canceller.abandon(future)


type _Address = tuple[Any, ...] | str
"""A resolved socket address: `(host, port, ...)` or a unix path."""


def _is_unix(family: socket.AddressFamily) -> bool:
    """Whether ``family`` is ``AF_UNIX``, which Python's socket module lacks on Windows."""
    return sys.platform != "win32" and family == socket.AF_UNIX


def _set_done(future: asyncio.Future[None]) -> None:
    if not future.done():
        future.set_result(None)


async def _sock_connect(
    loop: asyncio.AbstractEventLoop,
    sock: socket.socket,
    address: _Address,
) -> None:
    """Connect the non-blocking ``sock`` to an already resolved ``address``.

    What ``loop.sock_connect`` does, minus its resolving: uvloop's passes every TCP address
    through ``getaddrinfo`` in libuv's thread pool, which starts four threads.
    """
    try:
        sock.connect(address)
    except BlockingIOError:
        pass
    else:
        return
    connected: asyncio.Future[None] = loop.create_future()
    fd = sock.fileno()
    loop.add_writer(fd, _set_done, connected)
    try:
        await connected
    finally:
        loop.remove_writer(fd)
    error = sock.getsockopt(socket.SOL_SOCKET, socket.SO_ERROR)
    if error:
        msg = f"connect to {address!r} failed: {os.strerror(error)}"
        raise OSError(error, msg)


def _keepalive_idle() -> tuple[int, str]:
    """The socket option for ``keepalives_idle``: ``TCP_KEEPIDLE`` (macOS: ``TCP_KEEPALIVE``)."""
    if sys.platform == "darwin":
        return socket.TCP_KEEPALIVE, "TCP_KEEPALIVE"
    return socket.TCP_KEEPIDLE, "TCP_KEEPIDLE"


def _tcp_settings(options: SocketOptions) -> list[tuple[int, int, str, int | None]]:
    """``(level, option, name, value)`` for libpq's keepalive and ``tcp_user_timeout`` keys.

    As in libpq: the keepalive ones only with ``keepalives`` on, ``TCP_USER_TIMEOUT`` only
    where the platform has it (Linux). A None value keeps the OS default.
    """
    settings: list[tuple[int, int, str, int | None]] = []
    if options.keepalives:
        idle, idle_name = _keepalive_idle()
        settings += [
            (socket.SOL_SOCKET, socket.SO_KEEPALIVE, "SO_KEEPALIVE", 1),
            (socket.IPPROTO_TCP, idle, idle_name, options.keepalives_idle),
            (
                socket.IPPROTO_TCP,
                socket.TCP_KEEPINTVL,
                "TCP_KEEPINTVL",
                options.keepalives_interval,
            ),
            (socket.IPPROTO_TCP, socket.TCP_KEEPCNT, "TCP_KEEPCNT", options.keepalives_count),
        ]
    if sys.platform == "linux":
        timeout = options.tcp_user_timeout
        settings.append((socket.IPPROTO_TCP, socket.TCP_USER_TIMEOUT, "TCP_USER_TIMEOUT", timeout))
    return settings


def _set_tcp_options(sock: socket.socket, options: SocketOptions) -> None:
    for level, option, name, value in _tcp_settings(options):
        if value is None:
            continue
        try:
            sock.setsockopt(level, option, value)
        except OSError as e:
            msg = f"setsockopt({name}) failed: {e.strerror}"
            raise OSError(e.errno, msg) from e


async def _connect_candidate(
    loop: asyncio.AbstractEventLoop,
    family: socket.AddressFamily,
    address: _Address,
    options: SocketOptions,
) -> socket.socket:
    sock = socket.socket(family, socket.SOCK_STREAM)
    sock.settimeout(0.0)  # non-blocking (as `setblocking(False)`, without a bare boolean)
    try:
        if not _is_unix(family):  # keepalives don't apply to unix sockets (as in libpq)
            _set_tcp_options(sock, options)
        await _sock_connect(loop, sock, address)
    except BaseException:
        sock.close()
        raise
    if not _is_unix(family):
        sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
    return sock


async def _resolve(
    loop: asyncio.AbstractEventLoop,
    host: str,
    port: int,
) -> list[tuple[socket.AddressFamily, _Address]]:
    """The TCP addresses of ``host``, in connection order.

    A numeric address is converted in place (``AI_NUMERICHOST`` never does a lookup):
    ``loop.getaddrinfo`` always runs in the loop's default executor, i.e. it would start a
    thread for an address that needs no resolving. Names still go through the loop.
    """
    try:
        infos = socket.getaddrinfo(
            host,
            port,
            type=socket.SOCK_STREAM,
            flags=socket.AI_NUMERICHOST,
        )
    except socket.gaierror:
        infos = await loop.getaddrinfo(host, port, type=socket.SOCK_STREAM)
    return [(family, address) for family, _, _, _, address in infos]


class _NextAddressError(Exception):
    """An address failed in a way libpq moves on from: unreachable, no session started within
    ``connect_timeout``, or a session ``target_session_attrs`` doesn't want. Its message says
    which address and how."""


def _timed_out(stage: str, address: _Address, options: SocketOptions) -> str:
    """The message for an address that didn't connect within ``connect_timeout``."""
    return (
        f"{stage} {address!r} failed: timeout expired after {options.connect_timeout} s"
        " (connect_timeout)"
    )


async def _candidates(
    loop: asyncio.AbstractEventLoop,
    kind: str,
    host: str,
    port: int,
) -> list[tuple[socket.AddressFamily, _Address]]:
    """The addresses of one DSN host and its port, in connection order."""
    if kind == "unix":
        if sys.platform == "win32":  # an OSError: connect() moves on to the next host
            msg = f"connect to {host!r} failed: unix-domain sockets are not supported on Windows"
            raise OSError(msg)
        path = Path(host)
        if path.is_dir():  # libpq semantics: a directory means <dir>/.s.PGSQL.<port>
            path /= f".s.PGSQL.{port}"
        return [(socket.AF_UNIX, str(path))]
    return await _resolve(loop, host, port)


async def _open_socket(
    loop: asyncio.AbstractEventLoop,
    family: socket.AddressFamily,
    address: _Address,
    options: SocketOptions,
    deadline: float | None,
) -> socket.socket:
    """Connect the database socket from the loop, until `deadline`. A TCP socket gets
    ``options``' keepalive and ``tcp_user_timeout`` settings before it connects."""
    limit = asyncio.timeout_at(deadline)
    try:
        async with limit:
            return await _connect_candidate(loop, family, address, options)
    except OSError as e:  # TimeoutError too
        if limit.expired():
            raise _NextAddressError(_timed_out("connect to", address, options)) from None
        raise _NextAddressError(str(e)) from None


async def _started(
    connected: asyncio.Future[None],
    deadline: float | None,
    address: _Address,
    options: SocketOptions,
) -> None:
    """Wait for the handshake (TLS, startup, authentication) until `deadline`."""
    limit = asyncio.timeout_at(deadline)
    try:
        async with limit:
            await connected
    except TimeoutError:
        if not limit.expired():
            raise
        raise _NextAddressError(_timed_out("startup with", address, options)) from None


async def _check_session(
    conn: "Connection",
    options: SocketOptions,
    deadline: float | None,
    address: _Address,
) -> None:
    """Keep `conn` if its session is what ``target_session_attrs`` asks for; else close it.

    As libpq does: ``SHOW transaction_read_only``, within the attempt's deadline.
    """
    attrs = options.target_session_attrs
    if attrs == "any":
        return
    limit = asyncio.timeout_at(deadline)
    try:
        async with limit:
            read_only = (await conn.select_one("SHOW transaction_read_only"))[0] == "on"
    except TimeoutError:
        conn.terminate()
        if not limit.expired():
            raise
        raise _NextAddressError(_timed_out("startup with", address, options)) from None
    except BaseException:
        conn.terminate()
        raise
    if read_only == (attrs == "read-only"):
        return
    await conn.close()
    session = "read-only" if read_only else "not read-only"
    msg = f"connect to {address!r} failed: session is {session} (target_session_attrs={attrs})"
    raise _NextAddressError(msg)


def _detach_socket(loop: asyncio.AbstractEventLoop, sock: socket.socket) -> None:
    """Unregister and close the database socket; Rust calls this once its driver is gone."""
    if not loop.is_closed():
        loop.remove_reader(sock.fileno())
        loop.remove_writer(sock.fileno())
    sock.close()


@dataclass(slots=True, eq=False)
class _Canceller:
    """Cancels a connection's statement on the server when its caller gives up.

    PostgreSQL's CancelRequest, on a new socket to the address the connection reached (with
    its keepalive settings), over TLS when the connection uses TLS. Only a statement alone in
    flight on its connection is cancelled: the server cancels whatever the session runs,
    which with pipelining may be another caller's statement. The connection sends nothing
    more until the cancel is over (``native/src/cancel.rs`` has the reasons).
    """

    _native: NativeConnection
    _loop: asyncio.AbstractEventLoop
    _family: socket.AddressFamily
    _address: _Address
    _options: SocketOptions
    _tasks: set[asyncio.Task[None]] = field(default_factory=set[asyncio.Task[None]])

    async def _send(self, cancel: Cancel, sent: asyncio.Future[None]) -> None:
        """Connect the cancel's socket and hand it over; return once the request is written."""
        sock = await _connect_candidate(self._loop, self._family, self._address, self._options)
        fd = sock.fileno()
        # Registered first: send() detaches (unregisters and closes) the socket if it refuses.
        self._loop.add_reader(fd, cancel.on_readable)
        cancel.send(
            fd,
            unix=_is_unix(self._family),
            add_writer=partial(self._loop.add_writer, fd, cancel.on_writable),
            remove_writer=partial(self._loop.remove_writer, fd),
            detach=partial(_detach_socket, self._loop, sock),
            sent=sent,
        )
        await sent

    async def _cancel(self, cancel: Cancel) -> None:
        """Send ``cancel``. As in libpq, ``connect_timeout`` bounds its connect and TLS
        handshake; once its request is written, it is over when the server closes the socket
        (or the connection ends). A failure (refused, unreachable, timed out, TLS) is dropped:
        the statement runs to its end, as without a cancel."""
        timeout = self._options.connect_timeout
        deadline = None if timeout is None else self._loop.time() + timeout
        sent: asyncio.Future[None] = self._loop.create_future()
        sent.add_done_callback(_forget)  # its error, if it fails after a timeout
        try:
            with suppress(OSError, FastPGError):  # TimeoutError is an OSError
                async with asyncio.timeout_at(deadline):
                    await self._send(cancel, sent)
        finally:
            cancel.end()  # unless its request was written

    def abandon(self, future: asyncio.Future[Any]) -> None:
        """The caller awaiting ``future``, a statement's native result future, gave up:
        cancel the statement on the server if it is the only one in flight.

        Returns at once: the cancel is sent in the background, and the connection's later
        statements wait until it is over.
        """
        cancel = self._native.begin_cancel(future)
        if cancel is not None:
            task = self._loop.create_task(self._cancel(cancel))
            self._tasks.add(task)
            task.add_done_callback(self._tasks.discard)

    def stop(self) -> None:
        """The connection is closed: drop the cancels still being sent."""
        for task in list(self._tasks):
            task.cancel()


def _check_event_loop(loop: asyncio.AbstractEventLoop) -> None:
    """Reject Windows' default proactor loop: it has no ``add_reader`` / ``add_writer``."""
    if sys.platform == "win32" and isinstance(loop, asyncio.ProactorEventLoop):
        msg = (
            "fastpg needs a selector event loop on Windows, not the default proactor loop:"
            " e.g. asyncio.run(main(), loop_factory=asyncio.SelectorEventLoop)"
        )
        raise InterfaceError(msg)


def check_statement_cache_size(statement_cache_size: int) -> None:
    """Reject a cache that can't hold a statement: fastpg always prepares named statements."""
    if statement_cache_size < 1:
        msg = (
            f"statement_cache_size must be >= 1, got {statement_cache_size}: fastpg always "
            "uses named prepared statements. pgbouncer in transaction mode works with them "
            "from pgbouncer 1.21, with max_prepared_statements above 0; see "
            "https://rogerthomas.github.io/fastpg/limitations/"
        )
        raise ValueError(msg)


async def connect(dsn: str, *, statement_cache_size: int = 256) -> Connection:
    """Open a connection, e.g. ``await connect("postgresql://user:pw@host:5432/db")``.

    As in libpq, settings the DSN leaves out come from the ``PG*`` environment variables
    (``PGHOST``, ``PGPORT``, ``PGUSER``, ``PGPASSWORD``, ``PGDATABASE``, ...; ``connect("")``
    takes everything from them), and a password still missing from the password file
    (``passfile``, else ``PGPASSFILE``, else ``~/.pgpass``).

    TLS takes libpq's DSN keys: ``sslmode`` (``disable``, ``prefer`` (the default),
    ``require``, ``verify-ca``, ``verify-full``), ``sslrootcert`` (a CA file, or ``system``;
    ``verify-*`` without it uses the system's trusted roots), ``sslnegotiation=direct``,
    ``sslcert``/``sslkey``, ``sslsni`` and ``channel_binding`` (``prefer`` (the default),
    ``require``, ``disable``). Unix sockets never use TLS. See the TLS guide in the docs.

    ``connect_timeout`` (seconds, as in libpq: 0 waits indefinitely, 1 means 2; 30 when
    neither the DSN nor ``PGCONNECT_TIMEOUT`` sets it) bounds each address tried, from its TCP
    connect to the end of the startup; when it expires, ``ConnectError`` says so.

    Several hosts (``host=a,b port=5432,5433``, or ``postgresql://a:5432,b:5433/db``) are
    tried in order, as in libpq: host N with port N, or one port for every host. An address
    that can't be reached or doesn't start a session within ``connect_timeout`` is passed
    over for the next, as is a session that ``target_session_attrs`` (``read-write`` or
    ``read-only``) doesn't want. When none is left, ``ConnectError`` names each one tried.

    TCP keepalives are on, as in libpq (``keepalives=0`` turns them off), and libpq's
    ``keepalives_idle``, ``keepalives_interval``, ``keepalives_count`` (seconds, probes) and
    ``tcp_user_timeout`` (milliseconds, Linux only) tune them: absent or 0 keeps the OS
    default. Unix sockets ignore them. A dead peer then fails the connection with
    ``ConnectionClosedError``.

    The connection is bound to the running event loop, whose thread runs its protocol and
    waits on the database socket directly: no extra threads, and a query costs no thread
    hand-offs. On Windows that loop must be a selector loop, e.g.
    ``asyncio.run(main(), loop_factory=asyncio.SelectorEventLoop)``; on the default proactor
    loop, ``InterfaceError`` says so.
    """
    check_statement_cache_size(statement_cache_size)
    loop = asyncio.get_running_loop()
    _check_event_loop(loop)
    options = dsn_socket_options(dsn)
    failures: list[str] = []
    for kind, host, port in dsn_targets(dsn):
        try:
            candidates = await _candidates(loop, kind, host, port)
        except OSError as e:
            failures.append(str(e))
            continue
        for family, address in candidates:
            try:
                return await _connect_to(
                    loop,
                    dsn,
                    statement_cache_size,
                    options,
                    host,
                    port,
                    family,
                    address,
                )
            except _NextAddressError as e:
                failures.append(str(e))
    msg = f"could not connect to server: {'; '.join(failures)}"
    raise ConnectError(msg)


async def _connect_to(
    loop: asyncio.AbstractEventLoop,
    dsn: str,
    statement_cache_size: int,
    options: SocketOptions,
    host: str,
    port: int,
    family: socket.AddressFamily,
    address: _Address,
) -> Connection:
    """Open a connection to `address`, of the DSN's `host` (the TLS server name) and `port`
    (with `host`, the password file entry).

    As in libpq, ``connect_timeout`` applies to each address tried, from its TCP connect to
    the end of the startup. Raises `_NextAddressError` where libpq tries the next address.
    """
    timeout = options.connect_timeout
    deadline = None if timeout is None else loop.time() + timeout
    native = NativeConnection(loop, statement_cache_size)
    # Wakes the loop for the rare task woken from another thread (e.g. by a `__del__` there).
    fd = native.fileno()
    loop.add_reader(fd, native.drain)
    connected: asyncio.Future[None] = loop.create_future()
    closed: asyncio.Future[None] = loop.create_future()
    try:
        sock = await _open_socket(loop, family, address, options, deadline)
        canceller = _Canceller(native, loop, sock.family, address, options)
        sfd = sock.fileno()
        # Registered first: attach() can fail at once (e.g. a TLS file is missing), and then
        # detaches (unregisters and closes) the socket before returning.
        loop.add_reader(sfd, native.on_readable)
        warning = native.attach(
            dsn,
            sfd,
            unix=_is_unix(sock.family),
            host=host,
            port=port,
            add_writer=partial(loop.add_writer, sfd, native.on_writable),
            remove_writer=partial(loop.remove_writer, sfd),
            flush_soon=partial(loop.call_soon, native.flush),
            detach=partial(_detach_socket, loop, sock),
            connected=connected,
            closed=closed,
        )
        if warning is not None:  # the password file is ignored (libpq warns too)
            warnings.warn(warning, UserWarning, stacklevel=1)
        await _started(connected, deadline, address, options)
    except BaseException:
        native.close()  # once attached, the socket is detached and closed by native
        loop.remove_reader(fd)
        raise
    conn = Connection(native, loop, canceller, closed)
    await _check_session(conn, options, deadline, address)
    return conn
