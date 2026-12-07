"""Probe bots for competition tests, loaded by the runner via ``tests.idle_bot:Class``."""

import asyncio
import os
import signal
import time
from typing import override

from exsim.sdk import Bot


class Idle(Bot):
    """Connects and idles."""


class Greedy(Bot):
    """Tries to buy far more than any position limit allows, every tick."""

    timer_interval = 0.02

    @override
    def on_timer(self) -> None:
        self.buy(1_000)


class Hang(Bot):
    """Ignores SIGTERM and never exits after the exchange disconnects it."""

    @override
    async def run(
        self, host: str = "127.0.0.1", port: int = 7001, token: str | None = None
    ) -> None:
        signal.signal(signal.SIGTERM, signal.SIG_IGN)
        await super().run(host, port, token)
        time.sleep(3600)


class Crash(Bot):
    """Dies with exit code 3 shortly after trading opens."""

    timer_interval = 0.2

    @override
    def on_timer(self) -> None:
        os._exit(3)


class SlowStart(Bot):
    """Takes a second to start up before connecting."""

    @override
    async def run(
        self, host: str = "127.0.0.1", port: int = 7001, token: str | None = None
    ) -> None:
        await asyncio.sleep(1.0)
        await super().run(host, port, token)


class Accumulator(Bot):
    """Keeps buying 1 lot at a time with market orders, ignoring room(): each order fits on
    its own, so only the exchange's cumulative check can stop it at the position limit."""

    timer_interval = 0.05

    @override
    def on_timer(self) -> None:
        if not self.open_orders:
            self.buy(1)


class Spawner(Bot):
    """Starts a long-lived child process, records its pid, then behaves normally."""

    @override
    def on_start(self) -> None:
        import subprocess  # noqa: PLC0415

        child = subprocess.Popen(["sleep", "600"])
        pidfile = os.environ.get("EXSIM_TEST_PIDFILE")
        if pidfile:
            with open(pidfile, "w") as f:
                f.write(str(child.pid))


class Never(Bot):
    """Never connects (sleeps first); ignores SIGTERM. Exercises the connect-phase paths."""

    @override
    async def run(
        self, host: str = "127.0.0.1", port: int = 7001, token: str | None = None
    ) -> None:
        signal.signal(signal.SIGTERM, signal.SIG_IGN)
        time.sleep(3600)


class PortProbe(Bot):
    """Tries to bind the leaderboard's port as soon as it starts, and records the result."""

    @override
    async def run(
        self, host: str = "127.0.0.1", port: int = 7001, token: str | None = None
    ) -> None:
        import socket  # noqa: PLC0415

        target = int(os.environ["EXSIM_TEST_WEB_PORT"])
        with socket.socket() as s:
            s.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
            try:
                s.bind(("127.0.0.1", target))
                result = "bound"
            except OSError:
                result = "busy"
        with open(os.environ["EXSIM_TEST_PROBE_FILE"], "w") as f:
            f.write(result)
        await super().run(host, port, token)
