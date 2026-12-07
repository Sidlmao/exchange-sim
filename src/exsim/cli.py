"""Command line entry point: ``exsim compete | server | bot``."""

from __future__ import annotations

import argparse
import asyncio
import contextlib
import logging
import math
import os
import signal
import sys
import traceback
from collections.abc import Awaitable, Callable
from pathlib import Path

from exsim.bots import BOTS
from exsim.competition.leaderboard import format_leaderboard
from exsim.competition.runner import (
    BotSpec,
    Competition,
    CompetitionConfig,
    CompetitionError,
    CompetitionResult,
)
from exsim.server.exchange import Exchange, ExchangeConfig
from exsim.server.server import ExchangeServer, ServerConfig

DEFAULT_BOTS = ("random", "market_maker", "momentum", "mean_reversion")

EXIT_OK = 0
EXIT_INCONSISTENT = 1
"""The session ran but an accounting check failed."""
EXIT_SETUP = 2
"""The session could not run: bad arguments, port in use, bots failed to start."""
EXIT_INTERNAL = 3
"""An unexpected error (a bug); bots have still been reaped."""
EXIT_INTERRUPTED = 130
"""Ctrl-C or SIGTERM (128 + SIGINT, the shell convention)."""


def _port(text: str) -> int:
    value = int(text)
    if not 0 <= value <= 65_535:
        raise argparse.ArgumentTypeError(f"must be 0-65535, got {text}")
    return value


def _positive_int(text: str) -> int:
    value = int(text)
    if value <= 0:
        raise argparse.ArgumentTypeError(f"must be a positive integer, got {text}")
    return value


def _positive_float(text: str) -> float:
    value = float(text)
    if not (value > 0 and math.isfinite(value)):  # also rejects nan
        raise argparse.ArgumentTypeError(f"must be positive, got {text}")
    return value


def parse_bot(text: str, index: int) -> BotSpec:
    """Parse ``kind`` or ``kind=name`` into a ``BotSpec`` (seeded by position).

    Without ``=name``, a registry kind is its own name and ``package.module:ClassName``
    is named ``ClassName``.
    """
    kind, _, name = text.partition("=")
    return BotSpec(kind=kind, name=name or kind.rpartition(":")[2], seed=index + 1)


def _exchange_args(p: argparse.ArgumentParser) -> None:
    p.add_argument("--host", default="127.0.0.1", help="interface to listen on")
    p.add_argument("--port", type=_port, default=7001, help="0 picks any free port")
    p.add_argument(
        "--position-limit", type=_positive_int, default=100, help="max |position| per bot"
    )
    p.add_argument(
        "--max-open-orders", type=_positive_int, default=50, help="max resting orders per bot"
    )
    p.add_argument("--reference-price", type=_positive_int, default=10_000, help="in cents")


def _exchange_config(args: argparse.Namespace) -> ExchangeConfig:
    return ExchangeConfig(
        position_limit=args.position_limit,
        max_open_orders=args.max_open_orders,
        reference_price=args.reference_price,
        token=getattr(args, "token", None),
    )


async def _compete(args: argparse.Namespace) -> int:
    _handle_signals()
    bots = tuple(parse_bot(b, i) for i, b in enumerate(args.bots or DEFAULT_BOTS))
    config = CompetitionConfig(
        bots=bots,
        duration=args.duration,
        exchange=_exchange_config(args),
        host=args.host,
        port=args.port,
        log_dir=Path(args.log_dir) if args.log_dir else None,
        connect_timeout=args.connect_timeout,
    )
    try:
        competition = Competition(config, on_started=_announce(bots, config.duration))
    except ValueError as exc:
        say(f"error: {exc}", err=True)
        return EXIT_SETUP
    try:
        result = await competition.run()
    except (CompetitionError, OSError) as exc:
        say(f"competition failed: {exc}", err=True)
        return EXIT_SETUP
    except asyncio.CancelledError:
        # Ctrl-C / SIGTERM. Bots have been reaped by now. If the session had already
        # closed, its results are final and were saved, so show them.
        if competition.result is not None:
            _print_result(competition.result, config.log_dir)
            say("\ninterrupted during shutdown; results above are final", err=True)
        else:
            say("\ninterrupted before the session finished; no results", err=True)
        raise
    _print_result(result, config.log_dir)
    return EXIT_OK if result.consistency.ok else EXIT_INCONSISTENT


def say(*parts: object, err: bool = False) -> None:
    """Print a line for the user, surviving a closed terminal or pipe.

    All CLI output goes through here. If the stream is gone (``| head``, ``| tee`` killed
    by the same Ctrl-C, a closed terminal), swallowing the ``BrokenPipeError`` is not
    enough: the unwritten text stays buffered, Python's final flush at exit fails again,
    and the exit status becomes 120. So the stream's file descriptor is pointed at
    /dev/null (as the Python docs recommend for SIGPIPE), and the exit code still reports
    what actually happened.
    """
    stream = sys.stderr if err else sys.stdout
    try:
        print(*parts, file=stream, flush=True)
    except (OSError, ValueError):
        with contextlib.suppress(OSError, ValueError):
            os.dup2(os.open(os.devnull, os.O_WRONLY), stream.fileno())


def _print_result(result: CompetitionResult, log_dir: Path | None) -> None:
    say()
    say(format_leaderboard(result.standings, title="Final leaderboard"))
    say()
    say(f"{result.total_trades} trades, {result.messages_in} messages in {result.duration:.1f}s")
    say(result.consistency.describe())
    for b in result.bots:
        if not b.ever_connected or b.exit_code != 0:
            say(f"warning: bot {b.name} connected={b.ever_connected} exit_code={b.exit_code}")
    if log_dir is not None:
        say(f"results and bot logs: {log_dir}/")


def _announce(
    bots: tuple[BotSpec, ...], duration: float
) -> Callable[[ExchangeServer], Awaitable[None]]:
    async def announce(server: ExchangeServer) -> None:
        names = ", ".join(f"{b.name} ({b.kind})" for b in bots)
        say(
            f"exchange on {server.config.host}:{server.port}; {len(bots)} bots "
            f"connected: {names}. Trading for {duration:g}s..."
        )

    return announce


async def _serve(args: argparse.Namespace) -> int:
    _handle_signals()
    exchange = Exchange(_exchange_config(args))
    server = ExchangeServer(exchange, ServerConfig(host=args.host, port=args.port))
    try:
        await server.start()
    except OSError as exc:
        say(f"cannot listen on {args.host}:{args.port}: {exc.strerror or exc}", err=True)
        return EXIT_SETUP
    server.open_session()
    say(f"exchange listening on {args.host}:{server.port}; Ctrl-C to stop")
    try:
        await asyncio.Event().wait()
    except asyncio.CancelledError:
        pass  # Ctrl-C / SIGTERM is how a server is meant to stop
    finally:
        server.close_session()
        say(format_leaderboard(exchange.standings(), title="Final leaderboard"))
        await server.stop()
    return EXIT_OK


def _handle_signals() -> None:
    """Make SIGINT, SIGTERM and SIGHUP all mean "stop cleanly", exactly once.

    The handlers run as ordinary event-loop callbacks (``loop.add_signal_handler``), never
    in the middle of other code. The first signal cancels the main task, whose cleanup
    stops the server and reaps every bot; any further signals only print a note, so a
    burst of Ctrl-Cs can never interrupt that cleanup half way. (Reaping is bounded by
    ``REAP_TIMEOUT``; SIGKILL remains the user's escape hatch.)

    A signal inherited as *ignored* stays ignored: that is how ``nohup`` protects a run
    from SIGHUP, and how shells start background jobs (SIGINT ignored).
    """
    loop = asyncio.get_running_loop()
    task = asyncio.current_task()
    assert task is not None
    stopping = False

    def on_signal(sig: signal.Signals) -> None:
        nonlocal stopping
        first = not stopping
        if first:
            stopping = True
            task.cancel()  # first, so nothing below can prevent it
        # The terminal may be gone (that's often why SIGHUP arrived): a failed print must
        # not raise out of the handler.
        note = "stopping..." if first else "already stopping, please wait..."
        say(f"{sig.name}: {note}", err=True)

    for sig in (signal.SIGINT, signal.SIGTERM, signal.SIGHUP):
        if signal.getsignal(sig) is signal.SIG_IGN:
            continue
        loop.add_signal_handler(sig, on_signal, sig)


def main(argv: list[str] | None = None) -> None:
    """Parse arguments and dispatch to a subcommand."""
    parser = argparse.ArgumentParser(prog="exsim", description="Exchange simulator")
    sub = parser.add_subparsers(dest="command", required=True)

    compete = sub.add_parser(
        "compete",
        help="run a timed competition between bots",
        formatter_class=argparse.ArgumentDefaultsHelpFormatter,
    )
    _exchange_args(compete)
    compete.add_argument("--duration", type=_positive_float, default=60.0, help="seconds")
    compete.add_argument(
        "--bot",
        dest="bots",
        action="append",
        help=f"kind[=name]; repeatable. kinds: {', '.join(BOTS)} or module:Class. "
        "Default: one of each example bot.",
    )
    compete.add_argument("--log-dir", default="runs/latest", help="'' to disable")
    compete.add_argument(
        "--connect-timeout",
        type=_positive_float,
        default=15.0,
        help="seconds to wait for all bots to connect",
    )

    serve = sub.add_parser(
        "server",
        help="run the exchange until interrupted",
        formatter_class=argparse.ArgumentDefaultsHelpFormatter,
    )
    _exchange_args(serve)
    serve.add_argument("--token", default=None, help="shared secret bots must send in hello")

    sub.add_parser("bot", help="run one bot (same as python -m exsim.bots)", add_help=False)

    args, rest = parser.parse_known_args(argv)
    if args.command == "bot":
        from exsim.bots.__main__ import main as bot_main  # noqa: PLC0415

        bot_main(rest, prog="exsim bot")
        return
    if rest:
        parser.error(f"unrecognized arguments: {' '.join(rest)}")
    logging.basicConfig(level=logging.WARNING, format="%(asctime)s %(name)s %(message)s")
    runner = _compete if args.command == "compete" else _serve
    try:
        code = asyncio.run(runner(args))
    except Exception:
        say(traceback.format_exc(), err=True)
        code = EXIT_INTERNAL
    except (KeyboardInterrupt, asyncio.CancelledError):
        # Only reachable before _handle_signals() runs, or via the compete path re-raising
        # its cancellation once cleanup is done.
        code = EXIT_OK if args.command == "server" else EXIT_INTERRUPTED
    sys.exit(code)
