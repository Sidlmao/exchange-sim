# PLAN

An exchange simulator with a trading-bot competition, in Python 3.12. The aim is a small,
correct, well-tested system with measured performance, not a large feature list.

## Architecture

```
                 ┌────────────────────────── exchange process (one asyncio loop) ──────────────────────────┐
                 │                                                                                          │
 bot process ──TCP──▶ server.connection ──▶ server.exchange.Exchange ──▶ engine.MatchingEngine (OrderBook)  │
 bot process ──TCP──▶   (framing, auth,      (accounts, risk checks,      (pure, deterministic, no I/O)     │
 bot process ──TCP──▶    per-client queue)    client-id mapping, P&L)                                       │
                 │            ▲                         │                                                   │
                 │            └──── fills / acks / market data fan-out ◀┘                                   │
                 │                                                                                          │
                 │   web.app (FastAPI, same loop) ── reads Exchange snapshot ──▶ browser polls /api/state   │
                 └──────────────────────────────────────────────────────────────────────────────────────────┘
```

Layers, from the inside out. Each layer only depends on the ones inside it.

| Layer | Package | Responsibility | I/O? |
|---|---|---|---|
| Engine | `exsim.engine` | Limit order book, price-time matching, returns event lists | No |
| Protocol | `exsim.protocol` | Length-prefixed JSON framing, typed message parsing and validation | No (pure encode/decode) |
| Exchange | `exsim.server.exchange` | Accounts, positions, cash, position limits, client order ids, mark-to-market | No |
| Server | `exsim.server.server` | asyncio TCP server, sessions, outbound queues, market-data broadcast | Yes |
| SDK | `exsim.sdk` | Async client and `Bot` base class with callbacks | Yes |
| Bots | `exsim.bots` | Four example strategies | via SDK |
| Competition | `exsim.competition` | Starts server, spawns bots as subprocesses, timed session, leaderboard | Yes |
| Web | `exsim.web` | FastAPI app + one HTML page showing P&L and the book | Yes |

Key constraint: everything that decides an outcome (matching, risk, P&L) lives in pure,
synchronous code that is tested without sockets. The asyncio layers only move bytes.

## Milestones

1. **Engine.** Order types (limit, market), cancels, partial fills, price-time priority,
   self-trade prevention, depth snapshots. Unit tests plus hypothesis property tests: book
   never crossed, fills never exceed order quantity, positions sum to zero, price-time
   priority holds (checked against a naive reference model).
2. **Server and protocol.** Framing, message schema (documented in `docs/PROTOCOL.md`),
   the pure `Exchange` (auth, accounts, risk), and the asyncio TCP server with market data.
   Tests over real sockets on localhost.
3. **Bot SDK and example bots.** `ExchangeClient` + `Bot` base class; random trader, market
   maker, momentum, mean reversion. Integration tests run bots against a live server.
4. **Competition runner.** Starts the server, spawns bots as subprocesses, runs a fixed
   session, enforces position limits (pre-trade), prints the leaderboard. CLI entry point.
5. **Leaderboard.** FastAPI app sharing the server's event loop; one static HTML page polling
   a JSON endpoint.
6. **Benchmarks and docs.** Engine throughput and per-op p50/p99 latency, server throughput
   with 10 concurrent clients; results in `BENCHMARKS.md`; README with diagram and quickstart.

## Process per milestone

1. `pytest`, `ruff check`, `ruff format --check`, `mypy --strict` all green.
2. A fresh review subagent reads the milestone's code and tests cold and reports issues.
3. Fix everything, add a regression test per bug, repeat from 1.
4. Commit when a review pass finds nothing significant.

Design decisions and rejected alternatives are recorded in `DECISIONS.md` as they are made.
