"""Tests for leaderboard formatting, consistency checks, the runner, and the CLI."""

from __future__ import annotations

import asyncio
import contextlib
import dataclasses
import json
import os
import queue
import shutil
import signal
import socket
import subprocess
import sys
import threading
import time
from collections.abc import Callable
from pathlib import Path

import httpx
import pytest

from exsim.cli import main, parse_bot
from exsim.competition.leaderboard import check_consistency, dollars, format_leaderboard
from exsim.competition.runner import (
    REAP_TIMEOUT,
    BotSpec,
    Competition,
    CompetitionConfig,
    CompetitionError,
)
from exsim.server.exchange import ExchangeConfig, Standing
from exsim.server.server import ExchangeServer

REPO_ROOT = Path(__file__).resolve().parent.parent


@pytest.fixture(autouse=True)
def _importable_test_bots(monkeypatch: pytest.MonkeyPatch) -> None:
    """Bot subprocesses load ``tests.idle_bot:X``; make that importable from any cwd."""
    existing = os.environ.get("PYTHONPATH")
    monkeypatch.setenv("PYTHONPATH", str(REPO_ROOT) + (os.pathsep + existing if existing else ""))


def standing(name: str, pos: int, cash: int, mark: int = 100) -> Standing:
    return Standing(name, pos, cash, mark, cash + pos * mark, 1, abs(pos), True, abs(pos))


class TestLeaderboard:
    @pytest.mark.parametrize(
        ("ticks", "text"),
        [(0, "$0.00"), (5, "$0.05"), (-1234, "-$12.34"), (123_456_789, "$1,234,567.89")],
    )
    def test_dollars(self, ticks: int, text: str) -> None:
        assert dollars(ticks) == text

    def test_table(self) -> None:
        table = format_leaderboard([standing("alpha", 2, -150), standing("b", -2, 150)])
        lines = table.splitlines()
        assert lines[0] == "Leaderboard (mark $1.00)"
        assert lines[1].split() == ["#", "Bot", "P&L", "Position", "Cash", "Trades", "Volume"]
        assert lines[3].split() == ["1", "alpha", "$0.50", "+2", "-$1.50", "1", "2"]
        assert lines[4].split() == ["2", "b", "-$0.50", "-2", "$1.50", "1", "2"]

    def test_empty_table(self) -> None:
        assert "no bots" in format_leaderboard([])

    def test_consistency(self) -> None:
        ok = check_consistency([standing("a", 2, -150), standing("b", -2, 150)], 5)
        unwound = Standing("a", 0, 0, 100, 0, 2, 12, True, peak_position=6)
        assert not check_consistency([unwound], 5).ok  # breach mid-session still fails
        assert ok.ok
        assert "OK" in ok.describe()
        assert not check_consistency([standing("a", 2, -150), standing("b", -1, 150)], 5).ok
        assert not check_consistency([standing("a", 6, -600), standing("b", -6, 600)], 5).ok
        assert check_consistency([], 5).ok


def test_parse_bot() -> None:
    assert parse_bot("momentum", 0) == BotSpec("momentum", "momentum", 1)
    assert parse_bot("random=r2", 3) == BotSpec("random", "r2", 4)


class TestCompetition:
    @pytest.mark.parametrize(
        ("bots", "duration", "fragment"),
        [
            ((BotSpec("random", "x"), BotSpec("momentum", "x")), 1.0, "unique"),
            ((BotSpec("random", "Bot"), BotSpec("momentum", "bot")), 1.0, "unique"),
            ((), 1.0, "at least one"),
            ((BotSpec("random", "../escaped"),), 1.0, "invalid bot name"),
            ((BotSpec("random", "a/b"),), 1.0, "invalid bot name"),
            ((BotSpec("random", "x" * 33),), 1.0, "invalid bot name"),
            ((BotSpec("nope", "x"),), 1.0, "unknown bot kind"),
            ((BotSpec("random", "x"),), 0.0, "duration must be positive"),
            ((BotSpec("random", "x"),), -5.0, "duration must be positive"),
        ],
    )
    def test_config_validation(
        self, bots: tuple[BotSpec, ...], duration: float, fragment: str
    ) -> None:
        with pytest.raises(ValueError, match=fragment):
            Competition(CompetitionConfig(bots=bots, duration=duration))

    async def test_full_run_with_example_bots(self, tmp_path: Path) -> None:
        bots = (
            BotSpec("random", "r", 1),
            BotSpec("market_maker", "mm", 2),
            BotSpec("momentum", "mom", 3),
            BotSpec("mean_reversion", "mr", 4),
        )
        config = CompetitionConfig(
            bots=bots, duration=3.0, port=0, log_dir=tmp_path, exchange=ExchangeConfig()
        )
        started: list[list[str]] = []

        async def on_started(server: object) -> None:
            started.append(list(server.connected_bots))  # type: ignore[attr-defined]

        result = await Competition(config, on_started=on_started).run()
        assert started == [["mm", "mom", "mr", "r"]]
        assert result.consistency.ok
        assert result.total_trades > 0
        assert {b.name for b in result.bots} == {"r", "mm", "mom", "mr"}
        assert all(b.ever_connected and b.exit_code == 0 for b in result.bots), result.bots
        assert 2.9 < result.duration < 4.0
        saved = json.loads((tmp_path / "results.json").read_text())
        assert saved["consistency"]["ok"] is True
        # Regression: the final write (with bot outcomes) used to be skipped.
        assert {b["name"]: (b["ever_connected"], b["exit_code"]) for b in saved["bots"]} == {
            n: (True, 0) for n in ("r", "mm", "mom", "mr")
        }
        assert [s["name"] for s in saved["standings"]] == [s.name for s in result.standings]
        assert (tmp_path / "mm.log").exists()

    async def test_cumulative_position_limit_enforced(self) -> None:
        """Small orders that each fit, but add up past the limit, must be stopped."""
        config = CompetitionConfig(
            bots=(BotSpec("tests.idle_bot:Accumulator", "acc"), BotSpec("market_maker", "mm")),
            duration=3.0,
            port=0,
            exchange=ExchangeConfig(position_limit=7),
        )
        competition = Competition(config)
        result = await competition.run()
        acc = competition.exchange.accounts["acc"]
        assert acc.trades > 0  # it really did accumulate...
        assert acc.peak_position == 7  # ...right up to the limit, and no further
        assert acc.rejects_by_reason.get("position_limit", 0) > 0  # ...and was stopped there
        assert result.consistency.ok

    async def test_position_limit_enforced_against_greedy_bot(self) -> None:
        config = CompetitionConfig(
            bots=(BotSpec("tests.idle_bot:Greedy", "greedy"), BotSpec("market_maker", "mm")),
            duration=2.0,
            port=0,
            exchange=ExchangeConfig(position_limit=7),
        )
        competition = Competition(config)
        result = await competition.run()
        assert result.consistency.ok
        assert result.consistency.max_abs_position <= 7
        assert competition.exchange.accounts["greedy"].rejects > 0

    async def test_unimportable_bot_fails_fast_and_points_at_log(self, tmp_path: Path) -> None:
        config = CompetitionConfig(
            bots=(BotSpec("no_such_module:Bot", "x"),),
            duration=1.0,
            port=0,
            connect_timeout=10,
            log_dir=tmp_path,
        )
        with pytest.raises(CompetitionError, match=r"exited during startup.*x\.log"):
            await Competition(config).run()
        assert "ModuleNotFoundError" in (tmp_path / "x.log").read_text()
        failure = json.loads((tmp_path / "results.json").read_text())
        assert failure["status"] == "failed"

    async def test_previous_results_never_left_stale(self, tmp_path: Path) -> None:
        (tmp_path / "results.json").write_text('{"status": "completed"}')
        (tmp_path / "x.log").write_text("from a previous run")
        (tmp_path / "unrelated.log").write_text("not ours")
        config = CompetitionConfig(
            bots=(BotSpec("no_such_module:Bot", "x"),), duration=1.0, port=0, log_dir=tmp_path
        )
        with pytest.raises(CompetitionError):
            await Competition(config).run()
        assert "previous run" not in (tmp_path / "x.log").read_text()
        assert json.loads((tmp_path / "results.json").read_text())["status"] == "failed"
        # Regression: every *.log in the directory used to be deleted.
        assert (tmp_path / "unrelated.log").read_text() == "not ours"

    async def test_log_dir_that_is_a_file_is_a_setup_error(self, tmp_path: Path) -> None:
        blocker = tmp_path / "file"
        blocker.write_text("x")
        config = CompetitionConfig(
            bots=(BotSpec("random", "r"),), duration=1.0, port=0, log_dir=blocker
        )
        with pytest.raises(CompetitionError, match="cannot use log dir"):
            await Competition(config).run()

    async def test_port_in_use_is_a_clear_error(self) -> None:
        with socket.socket() as busy:
            busy.bind(("127.0.0.1", 0))
            busy.listen()
            port = busy.getsockname()[1]
            config = CompetitionConfig(bots=(BotSpec("random", "r"),), duration=1.0, port=port)
            with pytest.raises(CompetitionError, match="--port 0"):
                await Competition(config).run()

    async def test_hung_bots_are_killed_together(self) -> None:
        """Regression: stragglers were reaped one by one, 5 s each."""
        config = CompetitionConfig(
            bots=(
                BotSpec("tests.idle_bot:Hang", "h1"),
                BotSpec("tests.idle_bot:Hang", "h2"),
                BotSpec("tests.idle_bot:Hang", "h3"),
            ),
            duration=0.5,
            port=0,
        )
        started = time.monotonic()
        result = await Competition(config).run()
        elapsed = time.monotonic() - started
        assert elapsed < 0.5 + REAP_TIMEOUT + 3  # one shared deadline, not 3 x 5 s
        assert all(b.exit_code == -signal.SIGKILL for b in result.bots), result.bots

    async def test_children_of_bots_are_killed_even_if_bot_exits_cleanly(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Regression: only still-running bots had their process group killed."""
        pidfile = tmp_path / "child.pid"
        monkeypatch.setenv("EXSIM_TEST_PIDFILE", str(pidfile))
        config = CompetitionConfig(
            bots=(BotSpec("tests.idle_bot:Spawner", "spawner"),), duration=0.5, port=0
        )
        try:
            result = await Competition(config).run()
            assert result.bots[0].exit_code == 0  # the bot itself exited normally
            child = int(pidfile.read_text())
            assert not _alive(child), "bot's child process survived the competition"
        finally:
            if pidfile.exists():
                with contextlib.suppress(ProcessLookupError):
                    os.kill(int(pidfile.read_text()), signal.SIGKILL)

    async def test_bot_crashing_mid_session_is_reported(self) -> None:
        config = CompetitionConfig(
            bots=(BotSpec("tests.idle_bot:Crash", "crash"), BotSpec("market_maker", "mm")),
            duration=1.5,
            port=0,
        )
        result = await Competition(config).run()
        outcome = {b.name: b for b in result.bots}
        assert outcome["crash"].exit_code == 3
        assert outcome["crash"].ever_connected
        assert outcome["mm"].exit_code == 0
        assert result.consistency.ok

    async def test_slow_but_alive_bot_is_waited_for(self) -> None:
        config = CompetitionConfig(
            bots=(BotSpec("tests.idle_bot:SlowStart", "slow"),),
            duration=0.5,
            port=0,
            connect_timeout=10,
        )
        result = await Competition(config).run()
        assert result.bots[0].ever_connected
        assert result.bots[0].exit_code == 0

    async def test_connect_timeout(self) -> None:
        config = CompetitionConfig(
            bots=(BotSpec("tests.idle_bot:Idle", "idle"),),
            duration=1.0,
            port=0,
            connect_timeout=0.0,
        )
        with pytest.raises(CompetitionError, match="did not connect within"):
            await Competition(config).run()


def test_cli_compete(capsys: pytest.CaptureFixture[str], tmp_path: Path) -> None:
    with pytest.raises(SystemExit) as info:
        cli_main(
            [
                "compete",
                "--duration",
                "1.5",
                "--port",
                "0",
                "--bot",
                "market_maker=mm",
                "--bot",
                "random=noise",
                "--log-dir",
                str(tmp_path),
            ]
        )
    assert info.value.code == 0
    out = capsys.readouterr().out
    assert "consistency OK" in out
    banner, _, board = out.partition("Final leaderboard")
    assert "127.0.0.1:0" not in banner  # the banner shows the real, bound port
    rows = [line.split() for line in board.splitlines()[3:5]]
    assert sorted(r[1] for r in rows) == ["mm", "noise"]


@pytest.mark.parametrize(
    ("args", "fragment"),
    [
        (["--bot", "random", "--bot", "random"], "unique"),
        (["--bot", "random=../x"], "invalid bot name"),
        (["--bot", "nope"], "unknown bot kind"),
    ],
)
def test_cli_setup_errors_exit_2_without_traceback(
    capsys: pytest.CaptureFixture[str], args: list[str], fragment: str
) -> None:
    with pytest.raises(SystemExit) as info:
        cli_main(["compete", "--duration", "1", "--port", "0", "--log-dir", "", *args])
    assert info.value.code == 2
    err = capsys.readouterr().err
    assert fragment in err
    assert "Traceback" not in err


@pytest.mark.parametrize("args", [["compete", "--bogus"], ["compete", "--duration", "-5"]])
def test_cli_rejects_bad_args(args: list[str]) -> None:
    with pytest.raises(SystemExit) as info:
        main(args)
    assert info.value.code == 2


def _no_web(argv: list[str]) -> list[str]:
    """Tests don't serve the web leaderboard unless they ask for it (it defaults to :8000)."""
    if argv and argv[0] in ("compete", "server") and "--web-port" not in argv:
        return [argv[0], "--web-port", "0", *argv[1:]]
    return argv


def cli_main(argv: list[str]) -> None:
    main(_no_web(argv))


def _cli(*args: str, ignore: tuple[signal.Signals, ...] = ()) -> list[str]:
    """Command line running the exsim CLI in a fresh interpreter.

    Sets every signal disposition explicitly, so tests don't depend on how pytest itself
    was started (a background job inherits SIGINT ignored, which the CLI rightly keeps).
    ``ignore`` simulates nohup / shell background jobs.
    """
    lines = ["import signal"]
    for sig in (signal.SIGINT, signal.SIGTERM, signal.SIGHUP):
        if sig in ignore:
            lines.append(f"signal.signal({int(sig)}, signal.SIG_IGN)")
        elif sig is signal.SIGINT:
            lines.append(f"signal.signal({int(sig)}, signal.default_int_handler)")
        else:
            lines.append(f"signal.signal({int(sig)}, signal.SIG_DFL)")
    lines += ["from exsim.cli import main", "main()"]
    return [sys.executable, "-c", "\n".join(lines), *_no_web(list(args))]


def _alive(pid: int) -> bool:
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return False
    # A zombie still "exists"; ask ps whether it is really running.
    state = subprocess.run(
        ["ps", "-o", "stat=", "-p", str(pid)], capture_output=True, text=True, check=False
    )
    return bool(state.stdout.strip()) and not state.stdout.strip().startswith("Z")


class _Runner:
    """Runs `exsim compete` in a subprocess; always cleans up its bots, even on failure."""

    def __init__(
        self,
        tmp_path: Path,
        *args: str,
        kind: str = "Hang",
        ignore: tuple[signal.Signals, ...] = (),
    ) -> None:
        self.tmp_path = tmp_path
        # Unique per test process. No leading "-": pgrep would parse it as an option, fail,
        # print nothing, and make every "is it still running?" check vacuously pass.
        self.marker = f"hang{os.getpid()}x"
        self.proc = subprocess.Popen(
            _cli(
                "compete",
                "--port",
                "0",
                "--log-dir",
                str(tmp_path),
                "--bot",
                f"tests.idle_bot:{kind}=hang{os.getpid()}x",
                *args,
                ignore=ignore,
            ),
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
        )
        self.lines: queue.Queue[str] = queue.Queue()
        threading.Thread(target=self._pump, daemon=True).start()

    def _pump(self) -> None:
        assert self.proc.stdout is not None
        for line in self.proc.stdout:
            self.lines.put(line)

    def wait_for(self, text: str, timeout: float = 30) -> None:
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            try:
                if text in self.lines.get(timeout=0.1):
                    return
            except queue.Empty:
                continue
        pytest.fail(f"{text!r} never appeared")

    def wait_until(self, cond: Callable[[], bool], timeout: float = 30) -> None:
        deadline = time.monotonic() + timeout
        while not cond():
            if time.monotonic() > deadline:
                pytest.fail("condition never became true")
            time.sleep(0.05)

    def results_status(self) -> str | None:
        try:
            status: str = json.loads((self.tmp_path / "results.json").read_text())["status"]
        except (OSError, ValueError, KeyError):
            return None
        return status

    def finish(self, timeout: float) -> tuple[str, str]:
        """Wait for exit; return (all stdout seen, stderr)."""
        assert self.proc.stderr is not None
        self.proc.wait(timeout=timeout)
        err = self.proc.stderr.read()
        time.sleep(0.1)  # let the pump thread drain the last lines
        out = []
        while not self.lines.empty():
            out.append(self.lines.get())
        return "".join(out), err

    def hang_bot_running(self) -> bool:
        found = subprocess.run(
            ["pgrep", "-f", self.marker], capture_output=True, text=True, check=False
        )
        assert found.returncode in (0, 1), f"pgrep failed: {found.stderr}"
        return bool(found.stdout.strip())

    def cleanup(self) -> None:
        if self.proc.poll() is None:
            self.proc.kill()
        subprocess.run(["pkill", "-9", "-f", self.marker], check=False)


def test_sigterm_exits_130_and_reaps_bots(tmp_path: Path) -> None:
    """Regression: Ctrl-C/SIGTERM exited 0 silently (or left hung bots running)."""
    run = _Runner(tmp_path, "--duration", "60", "--bot", "market_maker=mm")
    try:
        run.wait_for("Trading for")
        run.proc.send_signal(signal.SIGTERM)
        _, err = run.finish(timeout=REAP_TIMEOUT + 10)
        assert run.proc.returncode == 130
        assert "interrupted before the session finished" in err
        assert json.loads((tmp_path / "results.json").read_text())["status"] == "interrupted"
        assert not run.hang_bot_running()
    finally:
        run.cleanup()


def test_sigint_mid_session(tmp_path: Path) -> None:
    run = _Runner(tmp_path, "--duration", "60")
    try:
        run.wait_for("Trading for")
        run.proc.send_signal(signal.SIGINT)
        run.finish(timeout=REAP_TIMEOUT + 10)
        assert run.proc.returncode == 130
        assert not run.hang_bot_running()
    finally:
        run.cleanup()


@pytest.mark.parametrize("sig", [signal.SIGINT, signal.SIGTERM])
def test_interrupt_during_reap_keeps_results_and_kills_bots(
    tmp_path: Path, sig: signal.Signals
) -> None:
    """Regression: an interrupt while waiting for a hung bot leaked it and lost the results."""
    run = _Runner(tmp_path, "--duration", "0.5")
    try:
        run.wait_for("Trading for")
        # Results are written when the session closes; shutdown (the hung-bot wait) follows.
        run.wait_until(lambda: run.results_status() == "completed")
        run.proc.send_signal(sig)
        out, err = run.finish(timeout=REAP_TIMEOUT + 10)
        assert run.proc.returncode == 130
        assert "results above are final" in err
        assert "Final leaderboard" in out
        saved = json.loads((tmp_path / "results.json").read_text())
        assert saved["status"] == "completed"
        # Regression: an interrupted reap used to leave "bots": [].
        assert [b["ever_connected"] for b in saved["bots"]] == [True]
        assert not run.hang_bot_running()
    finally:
        run.cleanup()


def test_cli_exit_1_when_accounting_check_fails(
    capsys: pytest.CaptureFixture[str], monkeypatch: pytest.MonkeyPatch
) -> None:
    def broken(standings: list[Standing], limit: int) -> object:
        return dataclasses.replace(check_consistency(standings, limit), cash_sum=1)

    monkeypatch.setattr("exsim.competition.runner.check_consistency", broken)
    with pytest.raises(SystemExit) as info:
        cli_main(
            ["compete", "--duration", "0.5", "--port", "0", "--log-dir", "", "--bot", "random"]
        )
    assert info.value.code == 1
    assert "consistency FAILED" in capsys.readouterr().out


def test_cli_port_range_and_busy_server_port(capsys: pytest.CaptureFixture[str]) -> None:
    with pytest.raises(SystemExit) as info:
        cli_main(["compete", "--port", "70000"])
    assert info.value.code == 2
    with socket.socket() as busy:
        busy.bind(("127.0.0.1", 0))
        busy.listen()
        with pytest.raises(SystemExit) as info:
            cli_main(["server", "--port", str(busy.getsockname()[1])])
    assert info.value.code == 2
    assert "cannot listen" in capsys.readouterr().err


def test_server_mode_ctrl_c_exits_0(tmp_path: Path) -> None:
    proc = subprocess.Popen(
        _cli("server", "--port", "0"),
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
    )
    try:
        assert proc.stdout is not None
        assert "listening" in proc.stdout.readline()
        proc.send_signal(signal.SIGINT)
        out, err = proc.communicate(timeout=10)
        assert proc.returncode == 0
        assert "Final leaderboard" in out
        assert "interrupted" not in err
    finally:
        if proc.poll() is None:
            proc.kill()


# ------------------------------------------------------------------------------------------
# Regressions from the third milestone 4 review
# ------------------------------------------------------------------------------------------


@pytest.mark.parametrize("sig", [signal.SIGTERM, signal.SIGINT])
def test_second_signal_during_shutdown_still_reaps(tmp_path: Path, sig: signal.Signals) -> None:
    """Regression: a second SIGTERM while waiting for a hung bot leaked it."""
    run = _Runner(tmp_path, "--duration", "60", "--bot", "market_maker=mm")
    try:
        run.wait_for("Trading for")
        run.proc.send_signal(sig)
        time.sleep(1.0)  # now inside the reap wait
        run.proc.send_signal(sig)
        run.finish(timeout=REAP_TIMEOUT + 10)
        assert run.proc.returncode == 130
        assert not run.hang_bot_running()
    finally:
        run.cleanup()


def test_sighup_reaps_bots(tmp_path: Path) -> None:
    """Regression: closing the terminal (SIGHUP) skipped all cleanup."""
    run = _Runner(tmp_path, "--duration", "60")
    try:
        run.wait_for("Trading for")
        run.proc.send_signal(signal.SIGHUP)
        run.finish(timeout=REAP_TIMEOUT + 10)
        assert run.proc.returncode == 130
        assert not run.hang_bot_running()
        assert json.loads((tmp_path / "results.json").read_text())["status"] == "interrupted"
    finally:
        run.cleanup()


def test_interrupt_during_connect_phase(tmp_path: Path) -> None:
    logs = tmp_path
    run = _Runner(tmp_path, "--duration", "60", "--connect-timeout", "60", kind="Never")
    try:
        # The bot's log exists once it has been spawned; it will never connect.
        run.wait_until(lambda: any(logs.glob("hang*.log")))
        assert run.proc.poll() is None
        run.proc.send_signal(signal.SIGINT)
        _, err = run.finish(timeout=REAP_TIMEOUT + 10)
        assert run.proc.returncode == 130
        assert "stopping bots" in err
        assert not run.hang_bot_running()
    finally:
        run.cleanup()


def test_log_dir_deleted_mid_run_still_reaps(tmp_path: Path) -> None:
    """Regression: failing to write the failure record skipped shutdown."""
    logs = tmp_path / "logs"
    run = _Runner(logs, "--duration", "60")
    try:
        run.wait_for("Trading for")
        shutil.rmtree(logs)
        run.proc.send_signal(signal.SIGINT)
        _, err = run.finish(timeout=REAP_TIMEOUT + 10)
        assert run.proc.returncode == 130
        assert "Traceback" not in err
        assert not run.hang_bot_running()
    finally:
        run.cleanup()


@pytest.mark.parametrize("flag", ["--position-limit", "--max-open-orders", "--reference-price"])
def test_cli_rejects_nonpositive_exchange_settings(flag: str) -> None:
    with pytest.raises(SystemExit) as info:
        cli_main(["compete", flag, "0"])
    assert info.value.code == 2


# ------------------------------------------------------------------------------------------
# Regressions from the fourth milestone 4 review
# ------------------------------------------------------------------------------------------


def test_sigterm_works_when_sigint_is_ignored(tmp_path: Path) -> None:
    """Regression: as a shell background job (SIGINT ignored) SIGTERM did nothing."""
    run = _Runner(tmp_path, "--duration", "60", ignore=(signal.SIGINT,))
    try:
        run.wait_for("Trading for")
        run.proc.send_signal(signal.SIGTERM)
        run.finish(timeout=REAP_TIMEOUT + 10)
        assert run.proc.returncode == 130
        assert not run.hang_bot_running()
    finally:
        run.cleanup()


def test_nohup_ignored_sighup_is_respected(tmp_path: Path) -> None:
    """Regression: the SIGHUP handler overrode nohup and ended long runs on disconnect."""
    run = _Runner(tmp_path, "--duration", "60", ignore=(signal.SIGHUP,))
    try:
        run.wait_for("Trading for")
        run.proc.send_signal(signal.SIGHUP)
        time.sleep(1.0)
        # Still running, and not shutting down: an interrupted run would already have
        # written {"status": "interrupted"} (it does so before the up-to-5 s reap).
        assert run.proc.poll() is None
        assert run.results_status() is None
        run.proc.send_signal(signal.SIGTERM)
        run.finish(timeout=REAP_TIMEOUT + 10)
        assert run.proc.returncode == 130
        assert not run.hang_bot_running()
    finally:
        run.cleanup()


def test_burst_of_interrupts_cannot_skip_cleanup(tmp_path: Path) -> None:
    """Regression: 4-5 rapid SIGINTs could escape asyncio's handler and leak bots."""
    run = _Runner(tmp_path, "--duration", "60", "--bot", "market_maker=mm")
    try:
        run.wait_for("Trading for")
        for _ in range(6):
            run.proc.send_signal(signal.SIGINT)
            time.sleep(0.002)
        _, err = run.finish(timeout=REAP_TIMEOUT + 10)
        assert run.proc.returncode == 130
        assert "already stopping" in err
        assert "Traceback" not in err
        assert not run.hang_bot_running()
        assert run.results_status() == "interrupted"
    finally:
        run.cleanup()


def test_server_mode_sigterm_exits_0() -> None:
    proc = subprocess.Popen(
        _cli("server", "--port", "0"),
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
    )
    try:
        assert proc.stdout is not None
        assert "listening" in proc.stdout.readline()
        proc.send_signal(signal.SIGTERM)
        out, _ = proc.communicate(timeout=10)
        assert proc.returncode == 0
        assert "Final leaderboard" in out
    finally:
        if proc.poll() is None:
            proc.kill()


@pytest.mark.skipif(os.geteuid() == 0, reason="root can write to a read-only directory")
def test_unwritable_log_dir_is_a_setup_error(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    locked = tmp_path / "locked"
    locked.mkdir()
    locked.chmod(0o555)
    try:
        with pytest.raises(SystemExit) as info:
            cli_main(["compete", "--duration", "1", "--port", "0", "--log-dir", str(locked)])
        assert info.value.code == 2
        err = capsys.readouterr().err
        assert "Traceback" not in err
        assert "log dir" in err
    finally:
        locked.chmod(0o755)


def test_cli_rejects_nan_duration() -> None:
    with pytest.raises(SystemExit) as info:
        cli_main(["compete", "--duration", "nan"])
    assert info.value.code == 2


def test_bot_command_reports_refused_connection_cleanly() -> None:
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        port = s.getsockname()[1]  # nothing listens here once closed
    proc = subprocess.run(
        _cli("bot", "random", "--name", "r", "--port", str(port)),
        capture_output=True,
        text=True,
        timeout=30,
        check=False,
    )
    assert proc.returncode != 0
    assert "cannot connect" in proc.stderr
    assert "Traceback" not in proc.stderr


# ------------------------------------------------------------------------------------------
# Regressions from the fifth milestone 4 review
# ------------------------------------------------------------------------------------------


def test_signal_still_stops_run_when_terminal_is_gone(tmp_path: Path) -> None:
    """Regression: the handler printed before cancelling; with stderr gone the print raised
    and no signal could stop the process."""
    marker = f"gone{os.getpid()}x"
    proc = subprocess.Popen(
        _cli(
            "compete",
            "--duration",
            "60",
            "--port",
            "0",
            "--log-dir",
            str(tmp_path),
            "--bot",
            f"tests.idle_bot:Hang={marker}",
        ),
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
    )
    try:
        assert proc.stdout is not None
        assert proc.stderr is not None
        assert "Trading for" in proc.stdout.readline()
        proc.stdout.close()  # the terminal goes away: writes now fail with EPIPE
        proc.stderr.close()
        proc.send_signal(signal.SIGHUP)
        proc.wait(timeout=REAP_TIMEOUT + 10)
        assert proc.returncode == 130  # not 120: a dead stderr must not change the code
        found = subprocess.run(["pgrep", "-f", marker], capture_output=True, text=True, check=False)
        assert found.returncode in (0, 1)
        assert not found.stdout.strip(), "hung bot survived"
    finally:
        if proc.poll() is None:
            proc.kill()
        subprocess.run(["pkill", "-9", "-f", marker], check=False)


async def test_second_competition_cannot_clobber_a_running_ones_logs(tmp_path: Path) -> None:
    """Regression: a second run on the same defaults deleted the first run's logs."""
    first = Competition(
        CompetitionConfig(
            bots=(BotSpec("market_maker", "mm"),), duration=2.0, port=0, log_dir=tmp_path
        )
    )
    task = asyncio.create_task(first.run())
    deadline = time.monotonic() + 15
    while not (first.server.exchange.session_open or time.monotonic() > deadline):
        await asyncio.sleep(0.05)
    # Same port and log dir: refused by the lock before the dir (or the port) is touched.
    busy = CompetitionConfig(
        bots=(BotSpec("market_maker", "mm"),),
        duration=1.0,
        port=first.server.port,
        log_dir=tmp_path,
    )
    with pytest.raises(CompetitionError, match="in use by another running competition"):
        await Competition(busy).run()
    assert (tmp_path / "mm.log").exists()
    # Free port, same log dir: refused by the lock.
    shared = CompetitionConfig(
        bots=(BotSpec("market_maker", "mm"),), duration=1.0, port=0, log_dir=tmp_path
    )
    with pytest.raises(CompetitionError, match="in use by another running competition"):
        await Competition(shared).run()
    assert (tmp_path / "mm.log").exists()
    # Neither refused run wrote a failure record into the directory it doesn't own.
    assert not (tmp_path / "results.json").exists()
    result = await task
    assert result.consistency.ok
    assert json.loads((tmp_path / "results.json").read_text())["status"] == "completed"


async def test_session_stays_closed_until_every_bot_connects() -> None:
    seen: list[bool] = []

    async def on_started(server: ExchangeServer) -> None:
        seen.append(server.exchange.session_open)

    config = CompetitionConfig(
        bots=(BotSpec("random", "r"), BotSpec("tests.idle_bot:SlowStart", "slow")),
        duration=0.5,
        port=0,
    )
    competition = Competition(config, on_started=on_started)
    result = await competition.run()
    assert seen == [False]  # all connected, session not yet open
    assert result.consistency.ok


def test_prepare_log_dir_removes_only_this_runs_stale_artifacts(tmp_path: Path) -> None:
    for name in ("results.json", "r.log", "other.log"):
        (tmp_path / name).write_text("stale")
    competition = Competition(
        CompetitionConfig(bots=(BotSpec("random", "r"),), duration=1.0, log_dir=tmp_path)
    )
    competition._lock_log_dir()
    competition._prepare_log_dir()
    try:
        assert not (tmp_path / "results.json").exists()
        assert not (tmp_path / "r.log").exists()
        assert (tmp_path / "other.log").read_text() == "stale"
    finally:
        assert competition._lock is not None
        competition._lock.close()


def test_module_class_bot_defaults_to_class_name() -> None:
    assert parse_bot("tests.idle_bot:Idle", 0) == BotSpec("tests.idle_bot:Idle", "Idle", 1)


def test_exit_code_reflects_result_when_stdout_reader_leaves(tmp_path: Path) -> None:
    """Regression: `exsim compete | head -1` exited 120 although the run succeeded."""
    proc = subprocess.Popen(
        _cli(
            "compete",
            "--duration",
            "1.5",
            "--port",
            "0",
            "--log-dir",
            str(tmp_path),
            "--bot",
            "market_maker=mm",
        ),
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
    )
    try:
        assert proc.stdout is not None
        assert "Trading for" in proc.stdout.readline()
        proc.stdout.close()  # like `| head -1` exiting after the banner
        _, err = proc.communicate(timeout=30)
        assert proc.returncode == 0, err
        assert json.loads((tmp_path / "results.json").read_text())["status"] == "completed"
    finally:
        if proc.poll() is None:
            proc.kill()


async def test_port_failure_replaces_stale_results_with_failure_record(tmp_path: Path) -> None:
    """A run that can't bind still owns its (unlocked) log dir: stale results are replaced."""
    (tmp_path / "results.json").write_text('{"status": "completed"}')
    with socket.socket() as busy:
        busy.bind(("127.0.0.1", 0))
        busy.listen()
        config = CompetitionConfig(
            bots=(BotSpec("random", "r"),),
            duration=1.0,
            port=busy.getsockname()[1],
            log_dir=tmp_path,
        )
        with pytest.raises(CompetitionError, match="cannot listen"):
            await Competition(config).run()
    assert json.loads((tmp_path / "results.json").read_text())["status"] == "failed"


def test_interrupt_with_dead_stderr_pipe_exits_130(tmp_path: Path) -> None:
    """Regression: `exsim compete 2>&1 | tee log` + Ctrl-C exited 120 (tee died first)."""
    run = _Runner(tmp_path, "--duration", "60")
    try:
        run.wait_for("Trading for")
        assert run.proc.stderr is not None
        run.proc.stderr.close()
        run.proc.send_signal(signal.SIGINT)
        run.proc.wait(timeout=REAP_TIMEOUT + 10)
        assert run.proc.returncode == 130
        assert not run.hang_bot_running()
    finally:
        run.cleanup()


# ------------------------------------------------------------------------------------------
# Web leaderboard wiring (milestone 5)
# ------------------------------------------------------------------------------------------


def _free_port() -> int:
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        port: int = s.getsockname()[1]
        return port


def test_compete_serves_live_leaderboard(tmp_path: Path) -> None:
    web_port = _free_port()
    proc = subprocess.Popen(
        _cli(
            "compete",
            "--duration",
            "3",
            "--port",
            "0",
            "--web-linger",
            "0",
            "--web-port",
            str(web_port),
            "--log-dir",
            str(tmp_path),
            "--bot",
            "market_maker=mm",
            "--bot",
            "random=r",
        ),
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
    )
    try:
        assert proc.stdout is not None
        lines = [proc.stdout.readline() for _ in range(2)]
        url = lines[0].split("leaderboard: ")[1].strip()
        assert url.startswith(f"http://127.0.0.1:{web_port}/")
        assert len(url.rstrip("/").rsplit("/", 1)[1]) >= 20  # a random key in the path
        assert "Trading for" in lines[1]
        state = httpx.get(url + "api/state", timeout=5).json()
        assert state["session_open"] is True
        assert {r["name"] for r in state["standings"]} == {"mm", "r"}
        assert "api/state" in httpx.get(url, timeout=5).text
        # Without the key there is nothing to find.
        assert httpx.get(f"http://127.0.0.1:{web_port}/api/state", timeout=5).status_code == 404
        _, err = proc.communicate(timeout=60)
        assert proc.returncode == 0, err
    finally:
        if proc.poll() is None:
            proc.kill()


def test_busy_web_port_is_a_warning_not_a_failure(tmp_path: Path) -> None:
    with socket.socket() as busy:
        busy.bind(("127.0.0.1", 0))
        busy.listen()
        proc = subprocess.run(
            _cli(
                "compete",
                "--duration",
                "1",
                "--port",
                "0",
                "--web-port",
                str(busy.getsockname()[1]),
                "--log-dir",
                str(tmp_path),
                "--bot",
                "random=r",
            ),
            capture_output=True,
            text=True,
            timeout=60,
            check=False,
        )
    assert proc.returncode == 0, proc.stderr
    assert "leaderboard not started" in proc.stderr
    assert "Final leaderboard" in proc.stdout
    assert "final results for" not in proc.stdout  # no page, so no linger


def test_server_mode_serves_leaderboard() -> None:
    web_port = _free_port()
    proc = subprocess.Popen(
        _cli("server", "--port", "0", "--web-port", str(web_port)),
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
    )
    try:
        assert proc.stdout is not None
        url = proc.stdout.readline().split("leaderboard: ")[1].strip()
        assert "listening" in proc.stdout.readline()
        state = httpx.get(url + "api/state", timeout=5).json()
        assert state["session_open"] is True
        proc.send_signal(signal.SIGINT)
        proc.communicate(timeout=15)
        assert proc.returncode == 0
    finally:
        if proc.poll() is None:
            proc.kill()


def test_ctrl_c_with_leaderboard_is_handled_once(tmp_path: Path) -> None:
    """uvicorn must not capture SIGINT itself (it would re-raise it after shutdown and the
    CLI would report a second interrupt)."""
    proc = subprocess.Popen(
        _cli(
            "compete",
            "--duration",
            "60",
            "--port",
            "0",
            "--web-port",
            str(_free_port()),
            "--log-dir",
            str(tmp_path),
            "--bot",
            "market_maker=mm",
        ),
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
    )
    try:
        assert proc.stdout is not None
        assert "leaderboard" in proc.stdout.readline()
        assert "Trading for" in proc.stdout.readline()
        proc.send_signal(signal.SIGINT)
        _, err = proc.communicate(timeout=30)
        assert proc.returncode == 130
        assert "SIGINT: stopping" in err
        assert "already stopping" not in err
    finally:
        if proc.poll() is None:
            proc.kill()


def test_leaderboard_shows_the_close_and_final_pnl(tmp_path: Path) -> None:
    """Regression: the page stopped at the close, so viewers never saw the final results."""
    web_port = _free_port()
    proc = subprocess.Popen(
        _cli(
            "compete",
            "--duration",
            "2",
            "--port",
            "0",
            "--web-port",
            str(web_port),
            "--web-linger",
            "30",
            "--log-dir",
            str(tmp_path),
            "--bot",
            "market_maker=mm",
            "--bot",
            "random=r",
        ),
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
    )
    try:
        assert proc.stdout is not None
        url = proc.stdout.readline().split("leaderboard: ")[1].strip()
        lines = []
        while "final results for" not in (line := proc.stdout.readline()):
            assert line, "process ended without lingering"
            lines.append(line)
        assert any("Final leaderboard" in ln for ln in lines)  # printed before the linger
        state = httpx.get(url + "api/state", timeout=5).json()
        saved = json.loads((tmp_path / "results.json").read_text())
        assert state["session_open"] is False
        assert state["mark"] == saved["standings"][0]["mark"]  # the closing mark
        assert {r["name"]: r["pnl"] for r in state["standings"]} == {
            r["name"]: r["pnl"] for r in saved["standings"]
        }
        proc.send_signal(signal.SIGINT)  # ending the linger early...
        proc.communicate(timeout=15)
        assert proc.returncode == 0  # ...doesn't turn a finished run into "interrupted"
    finally:
        if proc.poll() is None:
            proc.kill()


def test_squatted_web_port_is_refused_not_hijacked(tmp_path: Path) -> None:
    """Regression: with a wildcard bind, a process holding 127.0.0.1:port received the
    printed URL's requests, private key included. The page now binds 127.0.0.1 itself."""
    with socket.socket() as squatter:
        squatter.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        squatter.bind(("127.0.0.1", 0))
        squatter.listen()
        port = squatter.getsockname()[1]
        proc = subprocess.run(
            _cli(
                "compete",
                "--duration",
                "1",
                "--port",
                "0",
                "--web-port",
                str(port),
                "--log-dir",
                str(tmp_path),
                "--bot",
                "random=r",
            ),
            capture_output=True,
            text=True,
            timeout=60,
            check=False,
        )
    assert proc.returncode == 0, proc.stderr
    assert "leaderboard not started" in proc.stderr
    assert "leaderboard: http" not in proc.stdout


def test_wildcard_web_host_warns(tmp_path: Path) -> None:
    proc = subprocess.run(
        _cli(
            "compete",
            "--duration",
            "1",
            "--port",
            "0",
            "--web-port",
            str(_free_port()),
            "--web-host",
            "0.0.0.0",
            "--web-linger",
            "0",
            "--log-dir",
            str(tmp_path),
            "--bot",
            "random=r",
        ),
        capture_output=True,
        text=True,
        timeout=60,
        check=False,
    )
    assert proc.returncode == 0, proc.stderr
    assert "wildcard" in proc.stderr


@pytest.mark.parametrize("value", ["nan", "-1", "inf"])
def test_web_linger_validated(value: str) -> None:
    with pytest.raises(SystemExit) as info:
        cli_main(["compete", "--web-linger", value])
    assert info.value.code == 2


def test_web_port_equal_to_exchange_port_only_disables_the_page(tmp_path: Path) -> None:
    """Regression: binding the page first made `--port 8000` (= default web port) fatal."""
    port = _free_port()
    proc = subprocess.run(
        _cli(
            "compete",
            "--duration",
            "1",
            "--port",
            str(port),
            "--web-port",
            str(port),
            "--log-dir",
            str(tmp_path),
            "--bot",
            "random=r",
        ),
        capture_output=True,
        text=True,
        timeout=60,
        check=False,
    )
    assert proc.returncode == 0, proc.stderr
    assert "leaderboard not started" in proc.stderr
    assert "consistency OK" in proc.stdout


def test_web_port_is_reserved_before_any_bot_starts(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    web_port = _free_port()
    probe = tmp_path / "probe.txt"
    monkeypatch.setenv("EXSIM_TEST_WEB_PORT", str(web_port))
    monkeypatch.setenv("EXSIM_TEST_PROBE_FILE", str(probe))
    proc = subprocess.run(
        _cli(
            "compete",
            "--duration",
            "0.5",
            "--port",
            "0",
            "--web-port",
            str(web_port),
            "--web-linger",
            "0",
            "--log-dir",
            str(tmp_path / "logs"),
            "--bot",
            "tests.idle_bot:PortProbe=probe",
        ),
        capture_output=True,
        text=True,
        timeout=60,
        check=False,
    )
    assert proc.returncode == 0, proc.stderr
    assert probe.read_text() == "busy"  # the bot found the page's port already taken


def test_hostname_web_host_binds_and_prints_a_literal_address(tmp_path: Path) -> None:
    proc = subprocess.run(
        _cli(
            "compete",
            "--duration",
            "0.5",
            "--port",
            "0",
            "--web-port",
            str(_free_port()),
            "--web-host",
            "localhost",
            "--web-linger",
            "0",
            "--log-dir",
            str(tmp_path),
            "--bot",
            "random=r",
        ),
        capture_output=True,
        text=True,
        timeout=60,
        check=False,
    )
    assert proc.returncode == 0, proc.stderr
    url = next(ln for ln in proc.stdout.splitlines() if ln.startswith("leaderboard: "))
    assert "localhost" not in url
    assert ("127.0.0.1" in url) or ("[::1]" in url)


@pytest.mark.parametrize("host", ["127.0.0.1", "0.0.0.0"])
def test_page_never_takes_the_exchange_port(tmp_path: Path, host: str) -> None:
    """Regression: on macOS, with --host 0.0.0.0, the page's 127.0.0.1 bind succeeded on the
    exchange's port and swallowed every local bot connection (the run failed, exit 2)."""
    port = _free_port()
    proc = subprocess.run(
        _cli(
            "compete",
            "--duration",
            "1",
            "--host",
            host,
            "--port",
            str(port),
            "--web-port",
            str(port),
            "--connect-timeout",
            "10",
            "--log-dir",
            str(tmp_path),
            "--bot",
            "random=r",
        ),
        capture_output=True,
        text=True,
        timeout=60,
        check=False,
    )
    assert proc.returncode == 0, proc.stderr
    assert "exchange's port" in proc.stderr
    assert "consistency OK" in proc.stdout


def test_malformed_web_host_is_only_a_warning(tmp_path: Path) -> None:
    proc = subprocess.run(
        _cli(
            "compete",
            "--duration",
            "0.5",
            "--port",
            "0",
            "--web-port",
            str(_free_port()),
            "--web-host",
            "x" * 64 + ".invalid",
            "--log-dir",
            str(tmp_path),
            "--bot",
            "random=r",
        ),
        capture_output=True,
        text=True,
        timeout=60,
        check=False,
    )
    assert proc.returncode == 0, proc.stderr
    assert "leaderboard not started" in proc.stderr


def test_cli_warns_about_bots_that_left_before_the_close(
    capsys: pytest.CaptureFixture[str], tmp_path: Path
) -> None:
    with pytest.raises(SystemExit) as info:
        cli_main(
            [
                "compete",
                "--duration",
                "1.5",
                "--port",
                "0",
                "--log-dir",
                str(tmp_path),
                "--bot",
                "tests.idle_bot:Crash=crash",
                "--bot",
                "market_maker=mm",
            ]
        )
    assert info.value.code == 0
    out = capsys.readouterr().out
    assert "bot crash had disconnected before the close" in out
