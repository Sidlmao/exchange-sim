"""Run one bot: ``python -m exsim.bots <kind> --name NAME [--host H] [--port P] [--seed S]``.

``kind`` is a key of ``exsim.bots.BOTS`` or ``module:ClassName`` for your own bot.
"""

from __future__ import annotations

import argparse
import asyncio
import importlib
import inspect
import logging
import os

from exsim.bots import BOTS
from exsim.sdk import Bot, ConnectionRejectedError

TOKEN_ENV = "EXSIM_TOKEN"
"""Environment variable a bot reads its token from when ``--token`` is not given."""


def load_bot_class(kind: str) -> type[Bot]:
    """Resolve a registry name or ``package.module:ClassName`` to a ``Bot`` subclass."""
    if kind in BOTS:
        return BOTS[kind]
    module_name, sep, class_name = kind.partition(":")
    if not sep:
        raise SystemExit(f"unknown bot {kind!r}; choose from {sorted(BOTS)} or module:Class")
    cls = getattr(importlib.import_module(module_name), class_name)
    if not (isinstance(cls, type) and issubclass(cls, Bot)):
        raise SystemExit(f"{kind} is not a Bot subclass")
    return cls


def make_bot(cls: type[Bot], name: str, seed: int | None) -> Bot:
    """Instantiate ``cls``, passing ``seed`` only if its constructor accepts one.

    Checking the signature (rather than catching ``TypeError``) means a ``TypeError`` raised
    by a bug inside a user's ``__init__`` is reported, not silently retried without a seed.
    """
    if "seed" in inspect.signature(cls).parameters:
        return cls(name, seed=seed)  # type: ignore[call-arg]
    return cls(name)


def main(argv: list[str] | None = None, prog: str | None = None) -> None:
    """Parse arguments and run the bot until the exchange closes the connection."""
    parser = argparse.ArgumentParser(prog=prog, description=__doc__)
    parser.add_argument("kind")
    parser.add_argument("--name", required=True)
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=7001)
    parser.add_argument("--seed", type=int, default=None)
    parser.add_argument("--token", default=None, help=f"or set ${TOKEN_ENV}")
    args = parser.parse_args(argv)
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(name)s %(message)s")
    bot = make_bot(load_bot_class(args.kind), args.name, args.seed)
    token = args.token if args.token is not None else os.environ.get(TOKEN_ENV)
    try:
        asyncio.run(bot.run(args.host, args.port, token))
    except (OSError, ConnectionRejectedError) as exc:
        raise SystemExit(f"{args.name}: cannot connect to {args.host}:{args.port}: {exc}") from None
    except KeyboardInterrupt:
        pass


if __name__ == "__main__":
    main()
