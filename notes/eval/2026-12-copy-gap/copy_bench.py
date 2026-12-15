#!yeet
"""MagicStack pgbench's 5-copyfrom on one driver: `concurrency` connections, each looping a
binary COPY FROM STDIN of `rows` seven-column rows, for `seconds` after `warmup`.

Prints one RESULT line: rows/s, COPY latency, the client's CPU per COPY, and over the measured
window the whole machine's CPU split (/proc/stat, % of all vCPUs) and disk writes
(/proc/diskstats). Run on the box next to PostgreSQL.
"""

import asyncio
import resource
import statistics
import time
from dataclasses import dataclass, field
from pathlib import Path
from typing import Literal

import asyncpg

import fastpg

type Driver = Literal["fastpg", "asyncpg"]


@dataclass(frozen=True, slots=True)
class Workload:
    table: str = "fastpg_pgbench_test"
    columns: tuple[str, ...] = ("a", "b", "c", "d", "e", "f", "g")
    row: tuple[object, ...] = (10, 11, 10, "TESTTESTTEST", 10.333, 12341234, "123412341234")


@dataclass(slots=True)
class Tally:
    copies: int = 0
    rows: int = 0
    latencies: list[float] = field(default_factory=list[float])


@dataclass(frozen=True, slots=True)
class Machine:
    """/proc counters: jiffies (user nice system idle iowait irq softirq steal), sectors."""

    jiffies: list[int]
    sectors_written: int

    @classmethod
    def read(cls) -> "Machine":
        cpu = Path("/proc/stat").read_text().splitlines()[0].split()
        sectors = sum(
            int(parts[9])
            for parts in (line.split() for line in Path("/proc/diskstats").read_text().splitlines())
            if parts[2].startswith("nvme") and "p" not in parts[2]
        )
        return cls([int(v) for v in cpu[1:9]], sectors)


async def _fastpg_worker(
    conn: fastpg.Connection,
    workload: Workload,
    rows: list[tuple[object, ...]],
    until: float,
    tally: Tally,
) -> None:
    while time.monotonic() < until:
        started = time.perf_counter()
        copied = await conn.copy_in(workload.table, rows, columns=workload.columns)
        tally.latencies.append(time.perf_counter() - started)
        tally.rows += copied
        tally.copies += 1


async def _asyncpg_worker(
    conn: asyncpg.Connection,
    workload: Workload,
    rows: list[tuple[object, ...]],
    until: float,
    tally: Tally,
) -> None:
    while time.monotonic() < until:
        started = time.perf_counter()
        status = await conn.copy_records_to_table(
            workload.table,
            columns=list(workload.columns),
            records=rows,
        )
        tally.latencies.append(time.perf_counter() - started)
        tally.rows += int(status.rpartition(" ")[2])
        tally.copies += 1


async def _round(
    driver: Driver,
    conns: list[fastpg.Connection] | list[asyncpg.Connection],
    workload: Workload,
    rows: list[tuple[object, ...]],
    seconds: float,
) -> Tally:
    tally = Tally()
    until = time.monotonic() + seconds
    if driver == "fastpg":
        await asyncio.gather(
            *(
                _fastpg_worker(c, workload, rows, until, tally)
                for c in conns
                if isinstance(c, fastpg.Connection)
            ),
        )
    else:
        await asyncio.gather(
            *(
                _asyncpg_worker(c, workload, rows, until, tally)
                for c in conns
                if isinstance(c, asyncpg.Connection)
            ),
        )
    return tally


def _report(
    label: str,
    tally: Tally,
    wall: float,
    usage: tuple[resource.struct_rusage, resource.struct_rusage],
    machine: tuple[Machine, Machine],
) -> str:
    copies = max(tally.copies, 1)
    client_us = (
        ((usage[1].ru_utime - usage[0].ru_utime) + (usage[1].ru_stime - usage[0].ru_stime))
        / copies
        * 1e6
    )
    deltas = [b - a for a, b in zip(machine[0].jiffies, machine[1].jiffies, strict=True)]
    total = sum(deltas)
    user, nice, system, idle, iowait, irq, softirq, steal = (d / total * 100 for d in deltas)
    disk_mb = (machine[1].sectors_written - machine[0].sectors_written) * 512 / wall / 1e6
    p50 = statistics.median(tally.latencies) * 1e3 if tally.latencies else 0.0
    p99 = (
        statistics.quantiles(tally.latencies, n=100)[98] * 1e3 if len(tally.latencies) > 1 else 0.0
    )
    return (
        f"RESULT {label} {tally.rows / wall:,.0f} rows/s {tally.copies / wall:,.1f} copies/s"
        f" p50 {p50:.1f} ms p99 {p99:.1f} ms client {client_us:,.0f} us/copy"
        f" | machine user {user + nice:.0f}% sys {system + irq + softirq:.0f}% idle {idle:.0f}%"
        f" iowait {iowait:.0f}% steal {steal:.0f}% disk {disk_mb:,.0f} MB/s"
    )


async def main(
    *,
    driver: Driver,
    concurrency: int = 10,
    rows: int = 10_000,
    seconds: float = 10.0,
    warmup: float = 2.0,
    dsn: str = "postgresql://perf-test:perf-test@127.0.0.1:5432/perf-test",
    setup: bool = False,
    checkpoint: bool = False,
    label: str = "",
) -> None:
    workload = Workload()
    async with await fastpg.connect(dsn) as control:
        if setup:
            await control.execute_script(
                f"DROP TABLE IF EXISTS {workload.table};"
                f"CREATE TABLE {workload.table}(a int, b int, c int, d text, e float, f int, g text);",
            )
        await control.execute_script(f"TRUNCATE {workload.table}")
        if checkpoint:
            await control.execute_script("CHECKPOINT")
    data = [workload.row] * rows
    if driver == "fastpg":
        conns: list[fastpg.Connection] | list[asyncpg.Connection] = [
            await fastpg.connect(dsn) for _ in range(concurrency)
        ]
    else:
        conns = [await asyncpg.connect(dsn) for _ in range(concurrency)]
    warm = await _round(driver, conns, workload, data, warmup)
    usage_before = resource.getrusage(resource.RUSAGE_SELF)
    machine_before = Machine.read()
    started = time.monotonic()
    tally = await _round(driver, conns, workload, data, seconds)
    wall = time.monotonic() - started
    machine_after = Machine.read()
    usage_after = resource.getrusage(resource.RUSAGE_SELF)
    for conn in conns:
        await conn.close()
    async with await fastpg.connect(dsn) as control:
        row = await control.select_one(f"SELECT pg_relation_size('{workload.table}')")
    size = row[0]
    name = f"{label or driver} c={concurrency}"
    print(
        _report(name, tally, wall, (usage_before, usage_after), (machine_before, machine_after))
        + f" table {size / (warm.rows + tally.rows):.1f} B/row",
        flush=True,
    )
