#!yeet
"""What the client backends do during a COPY run: pg_stat_activity sampled every `interval`.

Each sample counts every client backend (but this one) by state and wait event; `active CPU`
means running (no wait event). `active Client:ClientRead` mid-COPY is the backend waiting for
the client's next bytes; `idle` is the gap between statements. Prints one WAITS line with the
shares of backend-samples.
"""

import asyncio
import time
from collections import Counter

import asyncpg


async def main(
    *,
    seconds: float = 8.0,
    delay: float = 0.0,
    interval: float = 0.005,
    dsn: str = "postgresql://perf-test:perf-test@127.0.0.1:5432/perf-test",
    label: str = "",
) -> None:
    await asyncio.sleep(delay)
    conn = await asyncpg.connect(dsn)
    states: Counter[str] = Counter()
    samples = 0
    until = time.monotonic() + seconds
    while time.monotonic() < until:
        rows = await conn.fetch(
            "SELECT state, coalesce(wait_event_type || ':' || wait_event, 'CPU') AS wait"
            " FROM pg_stat_activity"
            " WHERE backend_type = 'client backend' AND pid <> pg_backend_pid()",
        )
        for row in rows:
            states[f"{row['state']} {row['wait']}"] += 1
        samples += 1
        await asyncio.sleep(interval)
    await conn.close()
    total = max(sum(states.values()), 1)
    shares = " | ".join(f"{name} {count / total:.1%}" for name, count in states.most_common(10))
    print(
        f"WAITS {label} {samples} samples, {total / max(samples, 1):.1f} backends: {shares}",
        flush=True,
    )
