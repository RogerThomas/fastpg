# Why is fastpg's COPY slower than asyncpg's on Graviton? (2026-12)

## Question

On Graviton (c9g/m9g.2xlarge), MagicStack pgbench's `5-copyfrom` (binary COPY of 10,000
rows, 10 connections) ran at 0.5-0.7x asyncpg, while fastpg wins it on Apple Silicon.
Where does the time go?

## Answer

The gap is in the disk, not in fastpg. In that setup PostgreSQL keeps its data on the instance's
EBS gp3 root volume (XFS, about 125 MB/s) with `fsync=off`. At 10 connections, COPY dirties
page cache far faster than the volume drains it. The kernel's dirty-page limits then decide
throughput. Extending the table file (`fallocate`) stalls for up to about 100 ms while holding
the relation extension lock, and the other backends queue behind it.

Running Postgres on tmpfs, or giving the kernel more room for dirty pages, removes the gap:
fastpg is 1.2x asyncpg at 1 connection and 1.9-2.3x at 10. Postgres CPU per row is the same
for both drivers. No fastpg change can lift a disk-bound COPY.

## Setup

One m9g.2xlarge spot instance (arm64, 8 vCPU, 30 GiB) in eu-west-1, launched and torn down by
`hold.py` (bench/aws.py's Fleet), 23 minutes of instance time. Software:

- PostgreSQL 18.7 (`postgres:18-trixie`) in Docker, configured as the October scripts did:
  `--network host`, `shared_buffers=2GB`, `fsync=off`, `synchronous_commit=off`,
  `full_page_writes=off`, `jit=off`.
- The fastpg 0.2.2 wheel from PyPI (its COPY code is the same as on main), asyncpg 0.32.0 and
  uvloop, all on Python 3.14.

The scripts:

| Script | What it does |
|---|---|
| `copy_bench.py` | One driver, N connections looping COPY. Reports rows/s, client CPU per COPY, the machine's CPU split and disk MB/s. |
| `ab.py` | Alternates the two drivers' runs and flips the order every round. |
| `waits.py` | Samples `pg_stat_activity` every 5 ms during a run. |

Each run is a 2 s warm-up and 10 s measured, after a `TRUNCATE`. Raw output is in `logs/`.

## Numbers

Rows/s are in millions, as the mean of the runs and then the range.

| Storage | Connections | fastpg | asyncpg | Ratio |
|---|---:|---:|---:|---:|
| tmpfs | 1 | 2.38 (2.38-2.39) | 1.98 (1.98-1.98) | 1.20x |
| tmpfs | 10 | 12.71 (12.68-12.78) | 5.62 (5.61-5.64) | 2.26x |
| EBS | 1 | 1.82 (1.63-2.02) | 1.65 (1.46-1.76) | 1.10x |
| EBS | 10 | 3.81 (3.22-4.83), 13 runs | 4.03 (3.78-4.21), 10 runs | 0.95x |
| EBS, dirty limits of a 16 GB box (1.5/3 GiB) | 10 | 2.52 (2.20-2.84) | 3.02 (2.95-3.09) | 0.83x |
| EBS, dirty ratio 60/40 | 10 | 9.88 (9.41-10.35) | 5.28 (4.97-5.59) | 1.87x |
| EBS, asyncpg from 2 processes × 5 connections | 10 | 3.98 (3.70-4.47) | 3.93 (3.48-4.26) | 1.01x |

The 16 GB row stands in for the October boxes, which had 15 GiB and showed 0.5-0.7x. The
kernel's default dirty limits are a share of memory, so that box throttled sooner. The
October harness itself (`pgbench_compare.py`, not in this repo) gives 0.77x on this box.

What the backends were doing, as shares of backend samples on EBS with 10 connections:

| | fastpg | asyncpg (1 process) | asyncpg (2 processes) |
|---|---:|---:|---:|
| waiting for the relation extension lock (`Lock:extend`) | 70-75% | 29-40% | 63% |
| extending the file (`IO:DataFileExtend`) | 8% | 5-6% | 8% |
| running | 10-15% | 15-16% | 14% |
| waiting for client data mid-COPY | 0.1% | 4-5% | 4% |
| idle between statements | 4-6% | 34-44% | 10% |

`perf trace` of `fallocate` over 5 s on EBS showed:

| | fastpg | asyncpg |
|---|---:|---:|
| average `fallocate` per backend | 0.6-2.2 ms | 0.4-1.0 ms |
| longest `fallocate` | about 105 ms | 26-41 ms |
| `writeback:balance_dirty_pages` throttle events | 82 | 0 |

## The open questions

- **Concurrency 1 or 10?** On tmpfs fastpg wins at both. On EBS it wins at 1 (1.10x, noisy)
  and is level-to-behind at 10 (0.95x). Single fastpg runs at 10 connections scatter from
  3.2M to 4.8M rows/s; asyncpg's stay between 3.8M and 4.2M.
- **COPY TO or COPY FROM?** Only COPY FROM can be compared. fastpg has `copy_in()` and no
  COPY TO STDOUT; the query methods refuse it (`native/src/copy_check.rs`).
- **Where does the extra Postgres time go?** It is spent off-CPU, waiting for the relation
  extension lock while its holder waits on `fallocate`. CPU per row is equal: on tmpfs at
  10 connections, machine CPU minus client CPU is 0.46 µs/row for fastpg and 0.45 µs/row for
  asyncpg. The table is also equal, at 93.1 bytes/row for both. A CPU profile cannot see lock
  waits, which is why October's `perf record -a` showed the same hot symbols for both. Its
  78% vs 66% "Postgres share" was a share of busy samples, and asyncpg's client uses 3x the
  CPU per COPY (1.8 ms vs 0.55 ms). A symbolized profile was therefore not taken.
- **Message sizes, round trips, format, Nagle?** None of these. Both drivers send binary COPY.
  fastpg sends one CopyData message per 4,096 rows (about 300 KB). A backend waits for
  fastpg's data 0.1% of the time mid-COPY, and 4-5% for asyncpg's (21% at 1 connection).

## Conclusion

The October COPY result measured the EBS volume and the kernel's writeback, not the driver.
asyncpg looked better because its client caps how fast Postgres writes: about 40% of its
backends sit idle, so fewer of them queue on the extension lock. When asyncpg is driven
equally hard from two processes, it lands in the same 3.5-4.5M rows/s band as fastpg.

There is no fix inside fastpg. To compare drivers, put PGDATA on tmpfs, as `task db-up`
does, or give writes room, with provisioned gp3 throughput or larger dirty and `max_wal_size`
limits. Otherwise, label COPY at 10 connections as storage-bound.

Two things were not checked:

- Whether x86_64 with the same disk and memory shows the same pattern. The mechanism is not
  arm64-specific, but that is unverified.
- The row fetches. On this box the October harness gave fastpg 1.14x on `pg_type` and 1.10x on
  `generate_series`, against 0.84-0.90x in October. That is one run only.
