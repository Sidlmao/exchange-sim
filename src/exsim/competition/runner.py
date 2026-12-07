"""Run a timed competition: exchange in this process, each bot in its own subprocess."""

from __future__ import annotations

import asyncio
import contextlib
import errno
import fcntl
import json
import logging
import os
import secrets
import signal
import sys
import time
from collections.abc import Awaitable, Callable
from dataclasses import asdict, dataclass, field, replace
from pathlib import Path
from typing import IO, Any

from exsim.bots import BOTS
from exsim.bots.__main__ import TOKEN_ENV
from exsim.competition.leaderboard import ConsistencyReport, check_consistency
from exsim.protocol.messages import NAME_PATTERN
from exsim.server.exchange import Exchange, ExchangeConfig, Standing
from exsim.server.server import ExchangeServer, ServerConfig

log = logging.getLogger(__name__)

REAP_TIMEOUT = 5.0
"""Seconds bots get, all together, to exit after the server closes before being killed."""


@dataclass(frozen=True, slots=True)
class BotSpec:
    """One competitor: a strategy (registry name or ``module:Class``) and a unique name."""

    kind: str
    name: str
    seed: int | None = None


@dataclass(frozen=True, slots=True)
class CompetitionConfig:
    """Everything needed to run one session."""

    bots: tuple[BotSpec, ...]
    duration: float = 60.0
    exchange: ExchangeConfig = field(default_factory=ExchangeConfig)
    host: str = "127.0.0.1"
    port: int = 7001
    connect_timeout: float = 15.0
    """Seconds to wait for every bot to connect before giving up."""
    log_dir: Path | None = None
    """Where bot logs and ``results.json`` go. ``None`` discards bot output."""


@dataclass(frozen=True, slots=True)
class BotOutcome:
    """How a bot's process fared."""

    name: str
    kind: str
    ever_connected: bool
    exit_code: int | None


@dataclass(frozen=True, slots=True)
class CompetitionResult:
    """Final standings plus diagnostics."""

    standings: list[Standing]
    consistency: ConsistencyReport
    bots: list[BotOutcome]
    duration: float
    messages_in: int
    total_trades: int


class CompetitionError(Exception):
    """The competition could not run (bad setup, port in use, bots failed to connect)."""


def validate(config: CompetitionConfig) -> None:
    """Reject configurations that can't work, before anything is started.

    Raises ``ValueError`` with a message meant for the person running the competition.
    """
    if not config.bots:
        raise ValueError("at least one bot is required")
    if config.duration <= 0:
        raise ValueError(f"duration must be positive, got {config.duration}")
    # Case-insensitive: names become log file names, and macOS filesystems ignore case.
    names = [b.name.casefold() for b in config.bots]
    duplicates = sorted({b.name for b in config.bots if names.count(b.name.casefold()) > 1})
    if duplicates:
        raise ValueError(
            f"bot names must be unique; duplicated: {duplicates} (use kind=name to rename)"
        )
    for b in config.bots:
        # Names become log file names and protocol identities: same rule as the exchange.
        if not NAME_PATTERN.fullmatch(b.name):
            raise ValueError(f"invalid bot name {b.name!r}: must match {NAME_PATTERN.pattern}")
        if ":" not in b.kind and b.kind not in BOTS:
            raise ValueError(
                f"unknown bot kind {b.kind!r}: choose from {sorted(BOTS)} or module:Class"
            )


class Competition:
    """Orchestrates server, bot processes, and the session clock.

    ``on_listening`` is called once the exchange is listening, before any bot is spawned
    (the CLI reserves the web leaderboard's port there, so no bot can take it first).
    ``on_started`` is awaited once every bot is connected, just before trading opens (the
    CLI announces the run and starts serving the leaderboard).
    """

    def __init__(
        self,
        config: CompetitionConfig,
        on_started: Callable[[ExchangeServer], Awaitable[None]] | None = None,
        on_listening: Callable[[ExchangeServer], None] | None = None,
    ) -> None:
        validate(config)
        self.config = config
        # Closed roster: each bot gets its own random token, so a bot can't log in under
        # another's name by mistake or squat a name. This guards against confusion between
        # cooperating programs, not against a hostile bot running as the same OS user:
        # such a process could read its neighbours' environments or kill them.
        self._tokens = {b.name: secrets.token_hex(16) for b in config.bots}
        self.exchange = Exchange(replace(config.exchange, bot_tokens=self._tokens))
        self.server = ExchangeServer(
            self.exchange, ServerConfig(host=config.host, port=config.port)
        )
        self._on_started = on_started
        self._on_listening = on_listening
        self._procs: dict[str, asyncio.subprocess.Process] = {}
        self._logs: list[IO[bytes]] = []
        self._lock: IO[bytes] | None = None  # exclusive lock on the log dir while running
        self.result: CompetitionResult | None = None
        """Set the moment the session closes (standings are final then), before shutdown."""

    async def run(self) -> CompetitionResult:
        """Run the whole session and return the final result.

        Always cleans up: the server is stopped and every bot's process group is killed if
        it hasn't exited, on success, error, or cancellation of this task. (Turning SIGINT,
        SIGTERM and SIGHUP into a single cancellation is the caller's job; the CLI does it,
        see ``exsim.cli``. Plain ``asyncio.run`` handles only the first Ctrl-C that way.)
        Results are written as soon as the session closes, so an interrupt during shutdown
        doesn't lose a completed session.
        """
        try:
            # Lock first (non-destructive): a log dir in use by another competition is
            # refused without touching it. Then bind; only then clear old artifacts, so a
            # run that fails on the port still replaces stale results with a failure record.
            self._lock_log_dir()
            await self._start_server()
            self._prepare_log_dir()
            if self._on_listening is not None:
                self._on_listening(self.server)
            await self._spawn_bots()
            await self._wait_for_bots()
            if self._on_started is not None:
                await self._on_started(self.server)
            started = time.monotonic()
            self.server.open_session()
            log.info("session open for %.0fs", self.config.duration)
            await asyncio.sleep(self.config.duration)
            # Closing freezes the mark and cancels all resting orders, so the standings
            # are final from here on, whatever the bots do next.
            self.server.close_session()
            standings = self.exchange.standings()
            self.result = CompetitionResult(
                standings=standings,
                consistency=check_consistency(standings, self.config.exchange.position_limit),
                bots=[],
                duration=time.monotonic() - started,
                messages_in=self.server.messages_in,
                total_trades=self.exchange.trade_count,
            )
            self._write_results(self.result)
        except BaseException as exc:
            if isinstance(exc, KeyboardInterrupt | asyncio.CancelledError):
                log.warning("interrupted: stopping bots (up to %gs)...", REAP_TIMEOUT)
            try:
                if self.result is None:
                    self._write_failure(exc)
            finally:
                await self._shutdown()
            raise
        await self._shutdown()  # also writes the final results, now including bot outcomes
        return self.result

    async def _start_server(self) -> None:
        try:
            await self.server.start()
        except OSError as exc:
            hint = ""
            if exc.errno == errno.EADDRINUSE:
                hint = "; is another exchange running? Try --port 0 for any free port"
            raise CompetitionError(
                f"cannot listen on {self.config.host}:{self.config.port}: "
                f"{exc.strerror or exc}{hint}"
            ) from exc

    # ----------------------------------------------------------------------------------
    # Processes
    # ----------------------------------------------------------------------------------

    async def _spawn_bots(self) -> None:
        port = self.server.port
        for spec in self.config.bots:
            cmd = [
                sys.executable,
                "-m",
                "exsim.bots",
                spec.kind,
                f"--name={spec.name}",  # "=" form: a name like "-r" isn't read as an option
                "--host",
                self.config.host,
                "--port",
                str(port),
            ]
            if spec.seed is not None:
                cmd += ["--seed", str(spec.seed)]
            out: int | IO[bytes] = asyncio.subprocess.DEVNULL
            if self.config.log_dir is not None:
                try:
                    f = self._log_path(spec.name).open("wb")
                except OSError as exc:
                    raise CompetitionError(f"cannot write bot log: {exc}") from exc
                self._logs.append(f)
                out = f
            # The token goes in the environment, not argv: argv is visible to every local
            # user through `ps`. Each bot gets its own process group so that it, and
            # anything it spawns, can be killed together.
            env = {**os.environ, TOKEN_ENV: self._tokens[spec.name]}
            self._procs[spec.name] = await asyncio.create_subprocess_exec(
                *cmd,
                stdin=asyncio.subprocess.DEVNULL,
                stdout=out,
                stderr=out,
                env=env,
                start_new_session=True,
            )

    async def _wait_for_bots(self) -> None:
        expected = {b.name for b in self.config.bots}
        deadline = time.monotonic() + self.config.connect_timeout
        while not expected <= set(self.server.connected_bots):
            dead = sorted(n for n, p in self._procs.items() if p.returncode is not None)
            if dead:
                raise CompetitionError(
                    f"bot process(es) exited during startup: {dead}{self._log_hint(dead)}"
                )
            if time.monotonic() > deadline:
                missing = sorted(expected - set(self.server.connected_bots))
                raise CompetitionError(
                    f"bots did not connect within {self.config.connect_timeout:g}s: "
                    f"{missing}{self._log_hint(missing)}"
                )
            await asyncio.sleep(0.05)

    async def _shutdown(self) -> list[BotOutcome]:
        """Stop the server, then reap every bot under one shared deadline.

        Nested ``finally`` blocks so that a further interrupt at any await still reaches the
        process-group kill and closes the log files.
        """
        try:
            with contextlib.suppress(Exception):
                await self.server.stop()
        finally:
            outcomes: list[BotOutcome] = []
            try:
                outcomes = await self._reap_bots()
            finally:
                if self.result is not None:
                    # Final write, with bot outcomes, while the log-dir lock is still held.
                    # In a finally: even if the reap wait was interrupted (bots were killed),
                    # record who connected and how each exited (None: killed, not yet reaped).
                    self.result = replace(self.result, bots=outcomes or self._outcomes())
                    self._write_results(self.result)
                for f in self._logs:
                    f.close()
                self._logs.clear()
                if self._lock is not None:
                    self._lock.close()  # releases the flock
                    self._lock = None
        return outcomes

    async def _reap_bots(self) -> list[BotOutcome]:
        """Give bots ``REAP_TIMEOUT`` seconds together to exit, then kill every bot's group.

        The kill is in a ``finally`` so that an interrupt during the wait can't skip it, and
        it targets every group, not just bots still running: a bot that exited cleanly may
        have left children behind.
        """
        procs = list(self._procs.values())
        if not procs:
            return self._outcomes()
        waits = [asyncio.ensure_future(p.wait()) for p in procs]
        try:
            await asyncio.wait(waits, timeout=REAP_TIMEOUT)
        finally:
            for p in procs:
                with contextlib.suppress(ProcessLookupError, PermissionError):
                    os.killpg(p.pid, signal.SIGKILL)
        await asyncio.wait(waits)
        return self._outcomes()

    def _outcomes(self) -> list[BotOutcome]:
        return [
            BotOutcome(
                spec.name,
                spec.kind,
                spec.name in self.exchange.accounts,
                self._procs[spec.name].returncode if spec.name in self._procs else None,
            )
            for spec in self.config.bots
        ]

    # ----------------------------------------------------------------------------------
    # Files
    # ----------------------------------------------------------------------------------

    def _log_path(self, name: str) -> Path:
        assert self.config.log_dir is not None
        return self.config.log_dir / f"{name}.log"

    def _log_hint(self, names: list[str]) -> str:
        if self.config.log_dir is None:
            return " (bot output was discarded; pass a log dir to see why)"
        return "; see " + ", ".join(str(self._log_path(n)) for n in names)

    def _lock_log_dir(self) -> None:
        """Create the log dir and take an exclusive ``flock`` on ``<log_dir>/.lock``.

        Held for the whole run, so two competitions can't share a directory and clobber
        each other's logs and results. Nothing in the directory is changed.
        """
        log_dir = self.config.log_dir
        if log_dir is None:
            return
        try:
            log_dir.mkdir(parents=True, exist_ok=True)
            lock = (log_dir / ".lock").open("wb")
        except OSError as exc:
            raise CompetitionError(f"cannot use log dir {log_dir}: {exc}") from exc
        try:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except OSError:
            lock.close()
            raise CompetitionError(
                f"log dir {log_dir} is in use by another running competition; "
                "use a different --log-dir"
            ) from None
        self._lock = lock

    def _prepare_log_dir(self) -> None:
        """Remove this run's would-be artifacts from a previous run (lock already held).

        Only ``results.json`` and ``<bot name>.log`` for the configured bots are removed;
        anything else in the directory is left alone.
        """
        log_dir = self.config.log_dir
        if log_dir is None:
            return
        try:
            (log_dir / "results.json").unlink(missing_ok=True)
            for spec in self.config.bots:
                self._log_path(spec.name).unlink(missing_ok=True)
            # Fail now, with a clear message, rather than half way through spawning bots.
            probe = log_dir / ".exsim-write-test"
            probe.write_bytes(b"")
            probe.unlink()
        except OSError as exc:
            raise CompetitionError(f"cannot use log dir {log_dir}: {exc}") from exc

    def _write_json(self, payload: dict[str, Any]) -> None:
        # Losing the results file (log dir deleted mid-run, disk full) must never stop the
        # shutdown that reaps bots, or replace the run's real outcome with an OSError. And
        # never write into a log dir this run doesn't hold the lock on.
        if self.config.log_dir is not None and self._lock is not None:
            path = self.config.log_dir / "results.json"
            try:
                path.write_text(json.dumps(payload, indent=2) + "\n")
            except OSError as exc:
                log.warning("could not write %s: %s", path, exc)

    def _write_results(self, result: CompetitionResult) -> None:
        self._write_json(
            {
                "status": "completed",
                "units": "prices, cash and P&L in integer cents",
                "duration": round(result.duration, 3),
                "messages_in": result.messages_in,
                "total_trades": result.total_trades,
                "consistency": {**asdict(result.consistency), "ok": result.consistency.ok},
                "standings": [asdict(s) for s in result.standings],
                "bots": [asdict(b) for b in result.bots],
            }
        )

    def _write_failure(self, exc: BaseException) -> None:
        interrupted = isinstance(exc, KeyboardInterrupt | asyncio.CancelledError)
        self._write_json(
            {
                "status": "interrupted" if interrupted else "failed",
                "error": str(exc) or type(exc).__name__,
            }
        )
