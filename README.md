# exsim

An exchange simulator with a trading-bot competition, in Python 3.12.

- A **limit order book** with price-time priority matching (limit and market orders, cancels,
  partial fills, self-trade prevention). Pure Python, no I/O, deterministic.
- An **asyncio TCP exchange** that bots connect to, with a documented length-prefixed JSON
  protocol, pre-trade position limits, and a live market data feed.
- A **bot SDK** in which a working bot is a handful of lines, plus four example strategies.
- A **competition runner** that runs bots as separate processes for a fixed session, then
  prints a mark-to-market leaderboard and checks that the books balance.
- A **live leaderboard** web page showing P&L and the order book.
- **Benchmarks** with measured results: see [BENCHMARKS.md](BENCHMARKS.md).

The emphasis is on correctness: 400+ tests, including hypothesis state machines that check
the engine against a naive oracle and the exchange's accounting invariants after every step;
`ruff` and `mypy --strict` clean; and every non-obvious design choice, including what went
wrong first, written up in [DECISIONS.md](DECISIONS.md).

## Architecture

```
  bot process ─┐                    exchange process: one asyncio event loop
  bot process ─┼── TCP, length- ──▶ ┌────────────────────────────────────────────────┐
  bot process ─┘   prefixed JSON    │ ExchangeServer   framing, auth, per-client     │
                                    │       │          outbound buffers, fairness    │
                                    │       ▼                                        │
                                    │ Exchange         accounts, risk, P&L, mark     │
                                    │       │          (pure, synchronous)           │
                                    │       ▼                                        │
                                    │ MatchingEngine   order book, price-time        │
                                    │                  matching (pure, deterministic)│
                                    │                                                │
  browser ◀── polls api/state ──── │ FastAPI app      reads Exchange directly       │
                                    └────────────────────────────────────────────────┘
```

Everything that decides who trades and who makes money (matching, risk, P&L) is synchronous
code with no I/O, tested without sockets. The asyncio layers only move bytes. One event
loop, no locks: each message is processed atomically, and the order the loop runs handlers
in is the exchange's sequence. Bots run as separate processes so a slow or crashing bot
can't stall the exchange.

| Package | What it does |
|---|---|
| `exsim.engine` | Order book and matching engine |
| `exsim.protocol` | Framing and message schemas ([docs/PROTOCOL.md](docs/PROTOCOL.md)) |
| `exsim.server` | `Exchange` (business logic) and `ExchangeServer` (asyncio TCP) |
| `exsim.sdk` | `ExchangeClient` and the `Bot` base class |
| `exsim.bots` | Example strategies: random, market maker, momentum, mean reversion |
| `exsim.competition` | Runner, leaderboard, consistency checks |
| `exsim.web` | Live leaderboard (FastAPI + one HTML page) |

## Run a competition

Requires [uv](https://docs.astral.sh/uv/) (it installs Python 3.12 for you).

```sh
git clone <this repo> && cd exchange-sim
uv sync
uv run exsim compete --duration 60
```

It prints a private URL for the live leaderboard (`http://127.0.0.1:8000/<random key>/`;
the key keeps bots on the same machine from reading it). At the end it prints the final
standings, keeps the page up for 15 more seconds so viewers see the final result, and
exits. This is the output of a real 60-second run on an M4 MacBook (the leaderboard key is
random each run):

```
leaderboard: http://127.0.0.1:8000/<random key>/
exchange on 127.0.0.1:7001; 4 bots connected: random (random), market_maker (market_maker), momentum (momentum), mean_reversion (mean_reversion). Trading for 60s...

Final leaderboard (mark $99.33)
#  Bot                 P&L  Position        Cash  Trades  Volume
-  --------------  -------  --------  ----------  ------  ------
1  random           $12.58        +7    -$682.73     316     871
2  momentum          $3.57       +20  -$1,983.03     128     520
3  market_maker     -$5.84        -1      $93.49     286     879
4  mean_reversion  -$10.31       -26   $2,572.27     110     396

420 trades, 1481 messages in 60.0s
consistency OK: sum(position)=0 sum(cash)=0 sum(P&L)=0 peak |position|=40 (limit 100)
results and bot logs: runs/latest/
leaderboard shows the final results for 10s more (Ctrl-C to exit now)
```

(That run used `--web-linger 10`; the default is 15 s.)

Useful options: `--bot kind[=name]` (repeatable; kinds are `random`, `market_maker`,
`momentum`, `mean_reversion`, or `package.module:ClassName` for your own), `--position-limit`,
`--port 0` (any free port), `--web-port 0` (no web page), `--web-linger` (how long the page
stays up after the close, default 15 s). Results and each bot's log go to
`runs/latest/`. Exit code 0 means the run completed and the accounting checks passed.

To run the exchange on its own and connect bots by hand:

```sh
uv run exsim server --port 7001
uv run exsim bot market_maker --name mm --port 7001     # in another terminal
```

## Write your own bot

```python
# mybot.py
from exsim.sdk import Bot, Side, Trade


class Fader(Bot):
    """Lean against the market: offer above the reference price, bid below it."""

    def on_trade(self, trade: Trade) -> None:
        if not self.session_open:
            return
        self.cancel_all()  # replace any old quote with one at the latest trade price
        side = Side.SELL if trade.price > self.reference_price else Side.BUY
        if self.room(side) > 0:  # room() mirrors the exchange's position-limit check
            self.place(side, 1, self.clamp_to_band(trade.price))
```

```sh
uv run exsim compete --duration 60 --bot mybot:Fader --bot market_maker --bot random
```

Fader only acts on trades, so it needs other bots that trade; the random trader provides
that flow.

What the SDK gives you:

- **Callbacks** (all optional): `on_start`, `on_book`, `on_trade`, `on_fill`, `on_ack`,
  `on_cancelled`, `on_reject`, `on_timer` (every `timer_interval` seconds while trading),
  `on_session`, `on_error`.
- **Actions**: `buy(qty, price=None)`, `sell(...)`, `place(side, qty, price)`, `cancel(id)`,
  `cancel_all()`. No price means a market order.
- **State**, kept in sync for you: `position`, `cash`, `best_bid`/`best_ask`, `last_trade`,
  `open_orders`, `session_open`.
- **Helpers**: `room(side)` (how much you can still order without hitting the position limit),
  `mark()` (the exchange's valuation price), `clamp_to_band(price)`.

Prices are integer cents. Positions are valued at the last trade price while trading and at a
volume-weighted closing price at the end: `P&L = cash + position × mark`.

Bots in other languages can connect to `exsim server` using the [protocol](docs/PROTOCOL.md);
`exsim compete` currently launches Python bots.

## Benchmarks

Measured on an Apple M4 (CPython 3.12, single-threaded engine):

| What | Result |
|---|---|
| Matching engine throughput, mixed workload | ~616,000 operations/s |
| Engine time per operation | p50 1.5 µs, p99 3.9 µs |
| Server throughput, 10 clients over TCP, 32 requests in flight each | ~39,000 requests/s |
| Order round trip through the server, one client (unloaded) | p50 95 µs, p99 116 µs |

Engine figures include the benchmark harness's own bookkeeping and are measured with the
garbage collector paused. Under heavy pipelining (32 requests in flight per client), the
per-message fairness yield that stops one bot from monopolising the event loop costs a lot:
removing it raises throughput by about 70% (~66,000 requests/s); without pipelining it
costs nothing measurable. See [BENCHMARKS.md](BENCHMARKS.md) for the method, the request
mix, the per-operation breakdown and this trade-off.

## Development

```sh
uv run pytest            # tests
uv run ruff check .      # lint
uv run ruff format .     # format
uv run mypy              # strict type check
uv run python -m bench.bench_engine
uv run python -m bench.bench_server
```

CI (GitHub Actions) runs lint, types and tests on pushes to `main` and on pull requests.

## Further reading

- [PLAN.md](PLAN.md): architecture and milestones.
- [DECISIONS.md](DECISIONS.md): every non-obvious design decision, the alternatives
  rejected, and the bugs that review found along the way.
- [docs/PROTOCOL.md](docs/PROTOCOL.md): the wire protocol.

## License

MIT. See [LICENSE](LICENSE).
