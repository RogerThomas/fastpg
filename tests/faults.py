"""Network fault injection for the network edge-case tests (``test_network_*.py``).

* `FaultProxy`: a TCP (or unix socket to TCP) forwarder between fastpg and a server that
  adds latency, stalls, drops connections (FIN or RST), delivers bytes in tiny fragments, and
  refuses new connections or leaves them hanging.
* `DisposableServer`: a PostgreSQL container of the tests' own, to pause, kill and restart.
* `skip_ahead`: moves the event loop's clock forward, to fire long timeouts at once.
* `run_on_selector_loop`: ``asyncio.run``, on a selector loop on Windows too.
"""

import asyncio
import contextlib
import os
import socket
import struct
import sys
import time
from collections.abc import Callable, Coroutine, Generator
from dataclasses import dataclass, field
from functools import partial
from typing import Any
from urllib.parse import urlsplit, urlunsplit

import pytest

import fastpg

# The server image every test container runs (conftest.py's and `disposable_server`'s). CI runs
# the suite on other PostgreSQL majors by setting FASTPG_PG_IMAGE. Keep the default in step with
# docker-compose.yml's.
PG_IMAGE = os.environ.get("FASTPG_PG_IMAGE", "postgres:18.6-trixie")


def run_on_selector_loop[T](coro: Coroutine[Any, Any, T]) -> T:
    """``asyncio.run(coro)``, on a selector loop on Windows too: fastpg refuses the proactor
    loop, Windows' default."""
    if sys.platform == "win32":
        return asyncio.run(coro, loop_factory=asyncio.SelectorEventLoop)
    return asyncio.run(coro)


def with_params(dsn: str, **params: str) -> str:
    """URL `dsn` with extra query parameters."""
    query = "&".join(f"{key}={value}" for key, value in params.items())
    return f"{dsn}{'&' if '?' in dsn else '?'}{query}"


def _later(clock: Callable[[], float], seconds: float) -> float:
    return clock() + seconds


def skip_ahead(monkeypatch: pytest.MonkeyPatch, seconds: float) -> None:
    """Move the running loop's clock `seconds` ahead (until the test ends): the timers due by
    then fire on its next iteration, without waiting for them."""
    loop = asyncio.get_running_loop()
    monkeypatch.setattr(loop, "time", partial(_later, loop.time, seconds))


def at_address(dsn: str, host: str, port: int) -> str:
    """URL `dsn` pointed at `host:port`, credentials kept."""
    parts = urlsplit(dsn)
    credentials = parts.netloc.rpartition("@")[0]
    return urlunsplit(parts._replace(netloc=f"{credentials}@{host}:{port}"))


def _drop(writer: asyncio.StreamWriter, *, rst: bool) -> None:
    """Close one side of a link at once: with RST (``SO_LINGER`` 0) or with FIN."""
    if writer.transport.is_closing():
        return
    if rst:
        sock = writer.get_extra_info("socket")
        # EINVAL on macOS once the peer has reset the connection: nothing left to reset.
        with contextlib.suppress(OSError):
            sock.setsockopt(socket.SOL_SOCKET, socket.SO_LINGER, struct.pack("ii", 1, 0))
    writer.transport.abort()


async def _read_only_startup(reader: asyncio.StreamReader) -> bytes:
    """The client's startup message, with ``default_transaction_read_only`` turned on."""
    size = struct.unpack("!i", await reader.readexactly(4))[0]
    body = await reader.readexactly(size - 4)
    # The parameters end with an empty name: add one before it.
    body = body[:-1] + b"options\0-c default_transaction_read_only=on\0\0"
    return struct.pack("!i", len(body) + 4) + body


@dataclass(slots=True, eq=False)
class Faults:
    """What a `FaultProxy` does to one direction (to the server or to the client) of every
    connection through it. Changes apply at once, to open connections too."""

    delay: float = 0.0
    """Seconds each read is held before it's forwarded: latency, not a throughput limit."""
    fragment: int = 0
    """Forward at most this many bytes per write, each sent on its own (0: as read)."""
    replace: tuple[bytes, bytes] | None = None
    """``(old, new)``: forward ``new`` in place of each ``old`` (within one read: an ``old``
    split across two reads goes through as it is)."""
    forwarded: int = 0
    """Bytes forwarded in this direction so far, over every connection."""
    ended: int = 0
    """Connections whose sending side closed (EOF or error), e.g. `to_server.ended` counts
    connections the client closed."""
    keep_open: bool = False
    """Don't pass a close on: the receiving side stays connected, as when the RST that would
    end its connection is lost."""
    _flowing: asyncio.Event = field(default_factory=asyncio.Event)
    _budget: int | None = None
    _rst: bool = False

    def __post_init__(self) -> None:
        self._flowing.set()

    def stall(self) -> None:
        """Stop forwarding: bytes read are held (not dropped) until `resume()`."""
        self._flowing.clear()

    def resume(self) -> None:
        self._flowing.set()

    def cut_after(self, nbytes: int, *, rst: bool) -> None:
        """Drop every connection once `nbytes` more bytes went this way (exactly that many)."""
        self._budget = nbytes
        self._rst = rst

    async def flowing(self) -> None:
        """Return once not stalled."""
        await self._flowing.wait()

    def consume(self, size: int) -> tuple[int, bool | None]:
        """How many of `size` bytes to forward now, and whether to cut the connections after
        them: None for no cut, else whether with RST."""
        budget = self._budget
        if budget is None or size < budget:
            if budget is not None:
                self._budget = budget - size
            self.forwarded += size
            return size, None
        self._budget = None
        self.forwarded += budget
        return budget, self._rst


@dataclass(slots=True, eq=False)
class _Link:
    """One proxied connection."""

    client: asyncio.StreamWriter
    server: asyncio.StreamWriter
    answered: bool = True
    """Whether the server's last bytes reached the client since it last sent: its next
    bytes start a new round trip."""

    def drop(self, *, rst: bool) -> None:
        _drop(self.client, rst=rst)
        _drop(self.server, rst=rst)


@dataclass(slots=True, eq=False)
class FaultProxy:
    """A TCP forwarder on 127.0.0.1 to `target`; `to_server` and `to_client` set the faults.

    Each direction of each connection is read by one task and written by another, through a
    queue of ``(due time, bytes)``: a delay holds bytes without slowing the reads behind them.
    """

    target: tuple[str, int]
    to_server: Faults = field(default_factory=Faults)
    to_client: Faults = field(default_factory=Faults)
    refuse: bool = False
    """Reset new connections at once, as a server that refuses them would."""
    read_only: bool = False
    """Start new sessions read-only, as on a standby: the startup message (unencrypted:
    ``sslmode=disable``) gets ``options=-c default_transaction_read_only=on``."""
    accepted: int = 0
    """Connections accepted so far."""
    round_trips: int = 0
    """Times a client sent after the server's reply had reached it (or first sent), over
    every connection: statements pipelined before a reply arrives share one."""
    port: int = 0
    """The port it listens on, once started."""
    _links: list[_Link] = field(default_factory=list[_Link])
    _tasks: set[asyncio.Task[None]] = field(default_factory=set[asyncio.Task[None]])
    _server: asyncio.Server | None = None
    _held: list[socket.socket] = field(default_factory=list[socket.socket])
    """Sockets `unreachable()` keeps open."""

    async def _read(
        self,
        source: asyncio.StreamReader,
        queue: asyncio.Queue[tuple[float, bytes]],
        faults: Faults,
        link: _Link,
    ) -> None:
        loop = asyncio.get_running_loop()
        with contextlib.suppress(OSError):
            while data := await source.read(65536):
                if faults is self.to_server and link.answered:
                    link.answered = False
                    self.round_trips += 1
                if faults.replace is not None:
                    data = data.replace(*faults.replace)
                queue.put_nowait((loop.time() + faults.delay, data))
        faults.ended += 1
        queue.put_nowait((loop.time() + faults.delay, b""))  # EOF

    async def _send(self, sink: asyncio.StreamWriter, data: bytes, faults: Faults) -> bool:
        """Write `data` to `sink` as `faults` say; False once the connections were cut."""
        step = faults.fragment or len(data)
        for start in range(0, len(data), step):
            size, cut = faults.consume(min(step, len(data) - start))
            sink.write(data[start : start + size])
            await sink.drain()
            if cut is not None:
                if cut:
                    await self._drained(sink)
                self.drop(rst=cut)
                return False
        return True

    async def _drained(self, sink: asyncio.StreamWriter) -> None:
        """Wait until `sink`'s receiver has (most likely) read everything sent to it.

        macOS drops an RST that arrives while the receiver's window is closed (its buffer
        full), which leaves the receiver's socket open forever, as a lost RST on a real
        network would: no client can notice that without TCP keepalives or a timeout.
        """
        while sink.transport.get_write_buffer_size():
            await asyncio.sleep(0.001)
        await asyncio.sleep(0.1)

    async def _write(
        self,
        sink: asyncio.StreamWriter,
        queue: asyncio.Queue[tuple[float, bytes]],
        faults: Faults,
        link: _Link,
    ) -> None:
        loop = asyncio.get_running_loop()
        with contextlib.suppress(OSError):
            while True:
                due, data = await queue.get()
                if not data and faults.keep_open:
                    return  # `sink` stays open
                await faults.flowing()
                await asyncio.sleep(max(0.0, due - loop.time()))
                await faults.flowing()  # stalled meanwhile
                if not data or not await self._send(sink, data, faults):
                    break
                if faults is self.to_client:
                    link.answered = True
        sink.close()

    async def _flow(
        self,
        source: asyncio.StreamReader,
        sink: asyncio.StreamWriter,
        faults: Faults,
        link: _Link,
    ) -> None:
        queue: asyncio.Queue[tuple[float, bytes]] = asyncio.Queue()
        await asyncio.gather(
            self._read(source, queue, faults, link),
            self._write(sink, queue, faults, link),
        )

    async def _handle(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        self.accepted += 1
        if self.refuse:
            _drop(writer, rst=True)
            return
        try:
            upstream_reader, upstream_writer = await asyncio.open_connection(*self.target)
        except OSError:
            writer.transport.abort()
            return
        if self.read_only:
            upstream_writer.write(await _read_only_startup(reader))
        for side in (writer, upstream_writer):
            sock = side.get_extra_info("socket")
            if sock.family in {socket.AF_INET, socket.AF_INET6}:  # no AF_UNIX on Windows
                sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        link = _Link(writer, upstream_writer)
        self._links.append(link)
        await asyncio.gather(
            self._flow(reader, upstream_writer, self.to_server, link),
            self._flow(upstream_reader, writer, self.to_client, link),
        )

    def _track(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        task = asyncio.get_running_loop().create_task(self._handle(reader, writer))
        self._tasks.add(task)
        task.add_done_callback(self._tasks.discard)

    async def start(self) -> int:
        """Listen on 127.0.0.1; return the port."""
        self._server = await asyncio.start_server(self._track, "127.0.0.1", 0)
        self.port = self._server.sockets[0].getsockname()[1]
        return self.port

    async def start_unix(self, path: str | socket.socket) -> None:
        """Listen on the unix socket `path` (or on a bound one) instead."""
        if isinstance(path, socket.socket):
            self._server = await asyncio.start_unix_server(self._track, sock=path)
        else:
            self._server = await asyncio.start_unix_server(self._track, path)

    def route(self, dsn: str) -> str:
        """URL `dsn` pointed at this (started) proxy."""
        return at_address(dsn, "127.0.0.1", self.port)

    def stall(self) -> None:
        """Stop forwarding both ways, as a server or network that stopped responding."""
        self.to_server.stall()
        self.to_client.stall()

    def resume(self) -> None:
        self.to_server.resume()
        self.to_client.resume()

    def drop(self, *, rst: bool) -> None:
        """Close every open connection at once, both sides, with RST or with FIN."""
        links, self._links = self._links, []
        for link in links:
            link.drop(rst=rst)

    def unreachable(self) -> None:
        """Make new connections hang, as to an address whose SYNs go unanswered; the open
        ones carry on.

        The port keeps listening (on a duplicate of the socket) but nothing accepts any more,
        and its queue is filled: the kernel drops new SYNs.
        """
        if self._server is None:
            return
        listener = self._server.sockets[0].dup()
        self._server.close()
        listener.listen(1)
        self._held.append(listener)
        for _ in range(2):
            filler = socket.socket()
            filler.settimeout(0.0)  # non-blocking
            filler.connect_ex(listener.getsockname())
            self._held.append(filler)

    async def close(self) -> None:
        self.resume()
        self.drop(rst=True)
        for sock in self._held:
            sock.close()
        if self._server is not None:
            self._server.close()
            await self._server.wait_closed()
        for task in list(self._tasks):
            task.cancel()
        await asyncio.gather(*self._tasks, return_exceptions=True)


async def _docker(*args: str, check: bool = True) -> None:
    process = await asyncio.create_subprocess_exec(
        "docker",
        *args,
        stdout=asyncio.subprocess.DEVNULL,
        stderr=asyncio.subprocess.PIPE,
    )
    _, stderr = await process.communicate()
    if check and process.returncode:
        msg = f"docker {' '.join(args)} failed: {stderr.decode()}"
        raise RuntimeError(msg)


@dataclass(slots=True, eq=False)
class DisposableServer:
    """A PostgreSQL container of the tests' own (never the shared one), on a fixed host port,
    so that a restart keeps its address."""

    name: str
    dsn: str

    async def ready(self, timeout: float = 30) -> float:
        """Wait until a new connection answers a query; return the seconds it took."""
        start = time.monotonic()
        async with asyncio.timeout(timeout):
            while True:
                try:
                    async with asyncio.timeout(2):
                        await _answers(self.dsn)
                except (fastpg.Error, TimeoutError):
                    await asyncio.sleep(0.05)
                else:
                    return time.monotonic() - start

    async def pause(self) -> None:
        await _docker("pause", self.name)

    async def unpause(self) -> None:
        await _docker("unpause", self.name)

    async def kill(self) -> None:
        await _docker("kill", self.name)

    async def start(self) -> None:
        await _docker("start", self.name)

    async def restart(self) -> None:
        await _docker("restart", "--time", "1", self.name)

    async def heal(self) -> None:
        """Bring the server back to running and answering, whatever a test did to it."""
        await _docker("unpause", self.name, check=False)  # fails unless paused
        await _docker("start", self.name)  # a no-op when running
        await self.ready()


async def _answers(dsn: str) -> None:
    async with await fastpg.connect(dsn) as conn:
        await conn.select_one("SELECT 1")


@contextlib.contextmanager
def disposable_server(password: str, name: str) -> Generator[DisposableServer]:
    """Start a throwaway server on a fixed host port (so it survives restarts); remove it after.

    Its readiness is left to the caller (`DisposableServer.ready`).
    """
    # Imported here: testcontainers isn't installed on Windows.
    from testcontainers.core.container import DockerContainer

    with socket.socket() as probe:
        probe.bind(("127.0.0.1", 0))
        port = probe.getsockname()[1]
    container = (
        DockerContainer(PG_IMAGE)
        .with_name(name)
        .with_env("POSTGRES_USER", "fastpg")
        .with_env("POSTGRES_PASSWORD", password)
        .with_env("POSTGRES_DB", "fastpg")
        .with_bind_ports(5432, port)
    )
    with container:
        yield DisposableServer(name, f"postgresql://fastpg:{password}@127.0.0.1:{port}/fastpg")
