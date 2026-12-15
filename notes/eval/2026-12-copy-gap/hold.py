#!yeet
"""Hold one arm64 spot instance (bench/aws.py's m9g.2xlarge) for hands-on runs, then tear down.

Reuses bench/aws.py's Fleet: its key pair, security group, spot launch and teardown, and the
teardown's check that nothing is left. Once the instance is set up, writes its IP to
<ssh-dir>/ip (ssh as ec2-user with <ssh-dir>/id_ed25519) and holds it until <ssh-dir>/stop
exists or --minutes pass. The instance shuts itself down (and so terminates) 10 minutes after
that, in case this process dies first.

    PYTHONPATH=bench uv run yeet ./notes/eval/2026-12-copy-gap/hold.py --ssh-dir <new dir>
"""

import asyncio
import datetime as dt
import logging
import math
import signal
import time
from pathlib import Path

import aws

logger = logging.getLogger("hold")


def _setup_script() -> str:
    """Docker, perf and uv on Amazon Linux 2023; the Python environment the runs use."""
    return r"""
set -euo pipefail
sudo dnf install -y -q docker perf strace sysstat
sudo systemctl start docker
curl -LsSf https://astral.sh/uv/0.13.0/install.sh | UV_NO_MODIFY_PATH=1 sh
sudo docker pull -q postgres:18-trixie
~/.local/bin/uv run --no-project --python 3.14 --with fastpg==0.2.2 --with asyncpg==0.32.0 \
    --with uvloop --with yeetr==2026.10.29 python -c 'import fastpg, asyncpg; print("env ok")'
"""


async def _hold(fleet: aws.Fleet, box: aws.Box, *, stop: Path, minutes: float) -> None:
    deadline = time.monotonic() + minutes * 60
    checked = time.monotonic()
    while not stop.exists() and time.monotonic() < deadline:
        await asyncio.sleep(5)
        if time.monotonic() - checked > 60:
            await fleet._check_alive(box)
            checked = time.monotonic()
    logger.info("stop file or deadline reached")


async def main(*, ssh_dir: Path, minutes: float = 90.0) -> None:
    run_id = dt.datetime.now(dt.UTC).strftime("%Y%m%d-%H%M%S")
    ssh_dir.mkdir(parents=True)
    fleet = aws.Fleet(
        run_id=run_id,
        version="",
        ref="",
        bench_args=[],
        max_retries=0,
        output_dir=ssh_dir,
        ssh_dir=ssh_dir,
        slots=asyncio.Semaphore(1),
    )
    piece = aws.Piece(
        arch="arm64",
        index=1,
        of=1,
        workloads=[],
        estimate_s=minutes * 60,
        result_dir=ssh_dir,
    )
    record = aws.Attempt(
        arch="arm64",
        piece=1,
        attempt=1,
        instance_type=aws.MACHINES["arm64"].instance_type,
    )
    task = asyncio.current_task()
    assert task is not None
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        loop.add_signal_handler(sig, task.cancel)
    try:
        await fleet.prepare(["arm64"])
        box = await fleet._launch(piece, record)
        await fleet._wait_running(box)
        await fleet._wait_ssh(piece, box)
        await fleet._ssh(box, f"sudo shutdown -h +{math.ceil(minutes) + 10}")
        rc, out, err = await fleet._ssh(box, "bash -s", stdin=_setup_script().encode())
        (ssh_dir / "setup.log").write_bytes(out + err)
        if rc != 0:
            msg = f"setup failed (exit {rc}), see {ssh_dir / 'setup.log'}"
            raise RuntimeError(msg)
        (ssh_dir / "ip").write_text(box.ip)
        logger.info("ready: ssh -i %s ec2-user@%s", ssh_dir / "id_ed25519", box.ip)
        await _hold(fleet, box, stop=ssh_dir / "stop", minutes=minutes)
    except asyncio.CancelledError:
        task.uncancel()
        logger.warning("interrupted")
    finally:
        await fleet.teardown()
        fleet.write_record()
