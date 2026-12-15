"""Shared fixtures.

With ``FASTPG_DSN`` set, the tests use that server; the TLS-server tests then need
``FASTPG_TLS_DSN`` and ``FASTPG_TLS_CA`` too, and are skipped without them. With
``FASTPG_DSN`` unset, each server is started on first use in a throwaway container, set up
like its compose service, and removed at the end of the session. Either way, the tests that
need servers of their own start them in containers: the pgbouncer tests (test_pgbouncer.py)
and the ones that pause, kill and restart a server (test_network_server.py,
test_network_stall.py). Without Docker, leave those files out (``--ignore``).
"""

import asyncio
import gc
import os
import secrets
import sys
import tempfile
from collections.abc import AsyncIterator, Generator, Iterator
from contextlib import contextmanager
from dataclasses import dataclass, field
from pathlib import Path
from typing import TYPE_CHECKING, Any, cast
from urllib.parse import urlsplit, urlunsplit

import pytest
from faults import (
    PG_IMAGE,
    DisposableServer,
    FaultProxy,
    disposable_server,
    run_on_selector_loop,
    with_params,
)

import fastpg

if TYPE_CHECKING:
    # Imported where containers start: testcontainers isn't installed on Windows.
    from testcontainers.core.container import DockerContainer
    from testcontainers.core.network import Network

# t-string literals are a syntax error before Python 3.14, so there the t-string tests aren't
# collected at all (fastpg runs on 3.13, but without t-string queries).
collect_ignore = [] if sys.version_info >= (3, 14) else ["test_templates.py"]


def pytest_report_header() -> str | None:
    if collect_ignore:
        return "skipping test_templates.py: t-string queries need Python 3.14 or later"
    return None


if sys.platform == "win32":

    def pytest_asyncio_loop_factories() -> dict[str, type[asyncio.AbstractEventLoop]]:
        """pytest-asyncio's loops on Windows: selector loops, as fastpg refuses the proactor loop
        (Windows' default). Elsewhere the hook is undefined: pytest-asyncio's own default."""
        return {"selector": asyncio.SelectorEventLoop}


@dataclass(slots=True)
class LoopErrors:
    """What the event loop's exception handler received: "Future exception was never
    retrieved", "Task was destroyed but it is pending!", exceptions raised in callbacks."""

    contexts: list[dict[str, Any]] = field(default_factory=list[dict[str, Any]])

    def __call__(self, _loop: asyncio.AbstractEventLoop, context: dict[str, Any]) -> None:
        self.contexts.append(context)

    def messages(self) -> list[str]:
        """The messages so far, after a garbage collection (finalizers report there)."""
        gc.collect()
        return [f"{c['message']}: {c.get('exception')!r}" for c in self.contexts]


def _postgres_container(password: str) -> "DockerContainer":
    """The compose services' image and user, data on tmpfs, on a host port Docker picks."""
    from testcontainers.core.container import DockerContainer

    return (
        DockerContainer(PG_IMAGE)
        .with_env("POSTGRES_USER", "fastpg")
        .with_env("POSTGRES_PASSWORD", password)
        .with_env("POSTGRES_DB", "fastpg")
        .with_exposed_ports(5432)
        .with_tmpfs_mount("/var/lib/postgresql", "size=1g")
    )


def _plain_container(docker_dir: Path, password: str) -> "DockerContainer":
    """The compose `postgres` service, with its server flags (some tests depend on them, e.g.
    on work_mem); keep the two in step."""
    flags = [
        "max_connections=1000",
        "superuser_reserved_connections=5",
        "shared_buffers=2GB",
        "effective_cache_size=6GB",
        "work_mem=32MB",
        "maintenance_work_mem=512MB",
        "max_worker_processes=16",
        "max_parallel_workers=8",
        "jit=off",
        "fsync=off",
        "synchronous_commit=off",
        "full_page_writes=off",
        "wal_level=minimal",
        "max_wal_senders=0",
        "max_wal_size=4GB",
    ]
    return (
        _postgres_container(password)
        .with_command(["postgres", *(arg for flag in flags for arg in ("-c", flag))])
        .with_kwargs(shm_size="2g")
        .with_volume_mapping(docker_dir / "initdb", "/docker-entrypoint-initdb.d")
    )


def _tls_container(docker_dir: Path, certs: Path, password: str) -> "DockerContainer":
    """The compose `postgres-tls` service, generating its certificates into `certs`."""
    return (
        _postgres_container(password)
        .with_kwargs(entrypoint=["/tls/entrypoint.sh"])
        .with_volume_mapping(docker_dir / "tls", "/tls")
        .with_volume_mapping(docker_dir / "tls" / "initdb", "/docker-entrypoint-initdb.d")
        .with_volume_mapping(certs, "/certs", "rw")
    )


async def _query(dsn: str) -> None:
    async with await fastpg.connect(dsn) as conn:
        await conn.select_one("SELECT 1")


async def _wait_until_ready(dsn: str) -> None:
    # The image's init-time server only listens on the unix socket, so the first query over
    # TCP that succeeds is answered by the final server, after the init scripts have run.
    async with asyncio.timeout(60):
        while True:
            try:
                await _query(dsn)
            except fastpg.Error:
                await asyncio.sleep(0.1)
            else:
                return


@contextmanager
def _running(container: "DockerContainer", password: str) -> Generator[str]:
    """Start `container` (whose `fastpg` role has `password`); yield its DSN once it answers a
    query; remove it."""
    with container:
        host, port = container.get_container_host_ip(), container.get_exposed_port(5432)
        dsn = f"postgresql://fastpg:{password}@{host}:{port}/fastpg"
        try:
            run_on_selector_loop(_wait_until_ready(dsn))
        except TimeoutError as error:
            error.add_note(b"".join(container.get_logs()).decode())
            raise
        yield dsn


@pytest.fixture(scope="session")
def docker_dir() -> Path:
    return Path(__file__).resolve().parent.parent / "docker"


@pytest.fixture(scope="session")
def container_password() -> str:
    # Random per session: testcontainers publishes ports on all interfaces, not 127.0.0.1 only.
    return secrets.token_urlsafe(24)


@pytest.fixture(scope="session")
def dsn(docker_dir: Path, container_password: str) -> Iterator[str]:
    """``FASTPG_DSN``, or a throwaway server like the compose `postgres` service."""
    from_env = os.environ.get("FASTPG_DSN")
    if from_env is not None:
        yield from_env
        return
    with _running(_plain_container(docker_dir, container_password), container_password) as started:
        yield started


async def _server_version_num(dsn: str) -> int:
    async with await fastpg.connect(dsn) as conn:
        return int((await conn.select_one("SHOW server_version_num"))[0])


@pytest.fixture(scope="session")
def server_version_num(dsn: str) -> int:
    """The test server's version as a number: 150019 for 15.19."""
    return run_on_selector_loop(_server_version_num(dsn))


@pytest.fixture(autouse=True)
def _min_server(request: pytest.FixtureRequest) -> None:
    """Skips a test marked ``min_server(N)`` on a server older than PostgreSQL N."""
    marker: pytest.Mark | None = request.keywords.get("min_server")
    if marker is None:
        return
    major = cast("int", marker.args[0])
    if request.getfixturevalue("server_version_num") < major * 10000:
        pytest.skip(f"needs PostgreSQL {major} or later")


@pytest.fixture(scope="session")
def tls_server(
    docker_dir: Path,
    container_password: str,
    tmp_path_factory: pytest.TempPathFactory,
) -> Iterator[tuple[str, Path]]:
    """The TLS-only server's DSN and CA certificate (client certificate and key next to it):
    ``FASTPG_TLS_DSN`` and ``FASTPG_TLS_CA``, or a throwaway server like the compose
    `postgres-tls` service."""
    from_env, ca = os.environ.get("FASTPG_TLS_DSN"), os.environ.get("FASTPG_TLS_CA")
    if from_env is not None and ca is not None:
        yield from_env, Path(ca)
        return
    if "FASTPG_DSN" in os.environ:
        pytest.skip("FASTPG_DSN is set, but FASTPG_TLS_DSN and FASTPG_TLS_CA are not")
    certs = tmp_path_factory.mktemp("tls-certs")
    with _running(
        _tls_container(docker_dir, certs, container_password),
        container_password,
    ) as started:
        yield started, certs / "ca.crt"


@pytest.fixture(scope="session")
def pgbouncer_network(container_password: str) -> "Iterator[Network]":
    """A Docker network with a server of the pgbouncer tests' own on it, as `postgres`."""
    from testcontainers.core.network import Network

    with Network() as network:
        container = (
            _postgres_container(container_password)
            .with_network(network)
            .with_network_aliases("postgres")
        )
        with _running(container, container_password):
            yield network


@pytest.fixture(scope="session", params=["1.21.0-p2", "v1.26.1-p0"])
def pgbouncer_dsn(
    request: pytest.FixtureRequest,
    pgbouncer_network: "Network",
    container_password: str,
) -> Iterator[str]:
    """pgbouncer (1.21, the first that keeps prepared statements, and a current one) in
    transaction mode, in front of `pgbouncer_network`'s server: every client shares its 2
    server connections."""
    from testcontainers.core.container import DockerContainer

    container = (
        DockerContainer(f"edoburu/pgbouncer:{request.param}")
        .with_network(pgbouncer_network)
        .with_env("DB_HOST", "postgres")
        .with_env("DB_USER", "fastpg")
        .with_env("DB_PASSWORD", container_password)
        .with_env("AUTH_TYPE", "scram-sha-256")
        .with_env("POOL_MODE", "transaction")
        .with_env("DEFAULT_POOL_SIZE", "2")
        .with_env("MAX_PREPARED_STATEMENTS", "200")
        .with_exposed_ports(5432)
    )
    with _running(container, container_password) as started:
        yield started


@pytest.fixture
async def conn(dsn: str) -> AsyncIterator[fastpg.Connection]:
    async with await fastpg.connect(dsn) as connection:
        yield connection


@pytest.fixture
async def loop_errors() -> AsyncIterator[LoopErrors]:
    """Records the running loop's exception handler calls while the test runs."""
    loop = asyncio.get_running_loop()
    previous = loop.get_exception_handler()
    errors = LoopErrors()
    loop.set_exception_handler(errors)
    yield errors
    gc.collect()
    loop.set_exception_handler(previous)


@pytest.fixture
async def fault_proxy(dsn: str) -> AsyncIterator[FaultProxy]:
    """A started `FaultProxy` to the test server (``fault_proxy.route(dsn)`` goes through it)."""
    target = urlsplit(dsn)
    proxy = FaultProxy((target.hostname or "localhost", target.port or 5432))
    await proxy.start()
    yield proxy
    await proxy.close()


@pytest.fixture
def proxied_dsn(dsn: str, fault_proxy: FaultProxy) -> str:
    """`dsn` through `fault_proxy`, without TLS (so the bytes on the wire are the protocol's)."""
    return with_params(fault_proxy.route(dsn), sslmode="disable")


@pytest.fixture(name="unix_dsn")
async def _unix_dsn(dsn: str) -> AsyncIterator[str]:
    """`dsn` over a unix socket: a `FaultProxy` listening on one, forwarding to the server."""
    target = urlsplit(dsn)
    proxy = FaultProxy((target.hostname or "localhost", target.port or 5432))
    # Not pytest's tmp_path: a unix socket path is limited to about 100 bytes.
    with tempfile.TemporaryDirectory() as directory:
        await proxy.start_unix(f"{directory}/.s.PGSQL.5432")
        credentials = target.netloc.rpartition("@")[0]
        without_host = urlunsplit(target._replace(netloc=f"{credentials}@"))
        yield with_params(without_host, host=directory, port="5432")
        await proxy.close()


@pytest.fixture
async def tls_fault_proxy(tls_server: tuple[str, Path]) -> AsyncIterator[FaultProxy]:
    """A started `FaultProxy` to the TLS-only server."""
    target = urlsplit(tls_server[0])
    proxy = FaultProxy((target.hostname or "localhost", target.port or 5432))
    await proxy.start()
    yield proxy
    await proxy.close()


@pytest.fixture
def tls_proxied_dsn(tls_server: tuple[str, Path], tls_fault_proxy: FaultProxy) -> str:
    """The TLS server's DSN through `tls_fault_proxy`, encrypted but unverified (the proxy's
    address isn't in the server's certificate)."""
    return with_params(tls_fault_proxy.route(tls_server[0]), sslmode="require")


@pytest.fixture(scope="session")
def edge_server(container_password: str) -> Iterator[DisposableServer]:
    """A server of the network tests' own, which they pause, kill and restart: never the
    shared one (``FASTPG_DSN`` or the `dsn` container)."""
    name = f"fastpg-edge-net-{secrets.token_hex(4)}"
    with disposable_server(container_password, name) as server:
        run_on_selector_loop(server.ready(60))
        yield server


@pytest.fixture
async def edge(edge_server: DisposableServer) -> DisposableServer:
    """`edge_server`, running and answering (whatever an earlier test did to it)."""
    await edge_server.heal()
    return edge_server
