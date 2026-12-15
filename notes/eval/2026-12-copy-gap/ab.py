#!yeet
"""Alternating rounds of copy_bench.py, fastpg and asyncpg (the order flips every round), each
run with waits.py sampling pg_stat_activity over its measured window. Run on the box."""

import subprocess
from typing import Literal


def main(
    *,
    rounds: int = 3,
    concurrency: int = 10,
    rows: int = 10_000,
    seconds: float = 10.0,
    warmup: float = 2.0,
    checkpoint: bool = False,
    first: Literal["fastpg", "asyncpg"] = "fastpg",
) -> None:
    second = "asyncpg" if first == "fastpg" else "fastpg"
    for index in range(rounds):
        order = (first, second) if index % 2 == 0 else (second, first)
        for driver in order:
            waits = subprocess.Popen(
                ["yeet", "./waits.py", "--label", f"{driver} c={concurrency}"]
                + ["--delay", f"{warmup + 1.5}", "--seconds", f"{seconds - 3}"],
            )
            bench = ["yeet", "./copy_bench.py", "--driver", driver]
            bench += ["--concurrency", f"{concurrency}", "--rows", f"{rows}"]
            bench += ["--seconds", f"{seconds}", "--warmup", f"{warmup}"]
            subprocess.run(bench + (["--checkpoint"] if checkpoint else []), check=True)
            waits.wait()
