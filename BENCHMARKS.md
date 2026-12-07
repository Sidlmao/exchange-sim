# Benchmarks

Every number here was measured on one machine, on 2026-12-07, by the scripts in `bench/`.
The measured results are not estimated or extrapolated; the last section ("What would make
it faster") is clearly labelled as expectation. Rerun them to get numbers for your machine:

```sh
uv run python -m bench.bench_engine --ops 500000 --repeats 5
uv run python -m bench.bench_server --clients 10 --orders 20000 --window 32   # throughput
uv run python -m bench.bench_server --clients 1  --orders 5000  --window 1    # unloaded latency
uv run python -m bench.bench_server --clients 10 --orders 3000  --window 1    # 10 clients, 1 in flight each
```

**Machine:** Apple M4 (10 cores), 16 GB RAM, macOS 26.7.3, CPython 3.12.16 (no JIT, no
free-threading). Not an isolated benchmark host: the load average from other applications
was about 3 before the runs (rising to about 6 while the server benchmark ran its 11
processes), so treat differences of a few percent as noise.

## Summary

| What | Result |
|---|---|
| Matching engine throughput (single thread, mixed workload) | **~616,000 operations/s** (median of 5) |
| Engine time per operation, all types | **p50 1.5 µs, p99 3.9 µs** |
| Exchange server throughput, 10 clients over TCP, 32 requests in flight each (mix below) | **~39,000 requests/s** (3 runs: 38,548 / 39,176 / 38,972) |
| Order round trip through the server, one client (unloaded) | **p50 95 µs, p99 116 µs** |

## 1. Matching engine (`bench/bench_engine.py`)

Calls `MatchingEngine` directly: no network, no protocol, no exchange layer.

**Workload.** 500,000 pre-generated operations (seed 7), 10 owners, a mid price drifting
slowly from 10,000 ticks:

- 55% limit orders, priced mostly passive with a tail that crosses (so some trade, most rest)
- 30% cancels of a random live order
- 15% market orders, 1-5 lots

In the benchmarked run this produced **160,115 fills** and **17,985 self-trade-prevention
cancels** (random owners often meet their own resting orders), and about 1,450 orders rest
at the end. Market orders never ran out of liquidity (0 unfilled cancels).

**Throughput.** Every operation run back to back, garbage collector disabled during the
timed loop, after a warm-up pass. Five repeats: best **618,686**, median **616,451**
operations/s. A second, independent invocation gave best 624,433 / median 622,688.

**Time per operation.** A separate pass times each call with `time.perf_counter_ns`; the
operation is classified from its events *after* the clock stops. The timer's own overhead
(median of two back-to-back calls) is **42 ns** and is *not* subtracted. All operations
together: **p50 1.54 µs, p99 3.92 µs**.

| Operation (classified by what happened) | Count | p50 (µs) | p99 (µs) | p99.9 (µs) | mean (µs) |
|---|---:|---:|---:|---:|---:|
| limit: rests | 224,655 | 1.46 | 2.12 | 3.67 | 1.50 |
| cancel | 150,457 | 1.62 | 2.46 | 3.33 | 1.68 |
| market: fills | 65,098 | 1.75 | 4.04 | 5.17 | 2.04 |
| limit: trades fully | 37,384 | 2.50 | 5.17 | 6.42 | 2.45 |
| market: self-trade cancelled | 7,628 | 1.08 | 1.46 | 2.62 | 1.10 |
| limit: self-trade cancelled | 5,032 | 1.08 | 1.50 | 1.83 | 1.11 |
| limit: trades, then rests | 4,420 | 2.96 | 5.21 | 7.08 | 3.10 |
| limit: self-trade cancelled after fills | 2,938 | 2.33 | 4.75 | 6.08 | 2.59 |
| market: self-trade cancelled after fills | 2,387 | 2.29 | 3.75 | 5.50 | 2.39 |
| cancel (unknown id) | 1 | 4.50 | 4.50 | 4.50 | 4.50 |

("self-trade cancelled" without "after fills" means the order was stopped before any
fill; "limit: rests" means it rested without trading.)

**What these numbers include.** Each operation goes through the benchmark's small harness,
which keeps a list of live order ids so cancels target real orders; that bookkeeping is in
every figure above, so the engine alone is somewhat faster. Each engine call also builds
and returns its event objects (`OrderAccepted`, `Fill`, ...), which is real work a caller
pays for.

**Reading it.** About 1.5 µs is a few hundred bytecodes of CPython: a dict lookup, a list
`pop`/`bisect`, a few object allocations. Operations that trade cost more because each fill
allocates a `Fill` event and may remove a price level; an order stopped by self-trade
prevention before any fill is the cheapest path. The garbage collector was disabled, so
the p99.9 tail is not collection pauses.

## 2. Exchange server (`bench/bench_server.py`)

End to end over localhost TCP: framing, JSON parsing, schema validation, risk checks,
matching, building replies, and market data fan-out to every client.

**Setup.** The exchange runs in its own process, as in a competition, but with limits
raised so they don't interfere: position limit 10^9, 10^6 open orders, and a
1,000,000-frame outbound buffer per client (defaults: 100, 50 and 10,000). Each client
is a separate process, so client-side parsing never competes with the server's event loop.
Clients authenticate, wait at a shared barrier, then each sends new limit orders (priced
around the mid, so some trade) alternating with cancels of one of its own older orders.
Every client reads all server traffic, including market data broadcast to all.

**Request mix.** Half the requests are new orders (all acked). The other half are cancels:
about half find the order still resting (`cancelled`), the other half find it already
filled or removed by self-trade prevention and get a `reject: unknown_order`. Those rejects
are answered by the exchange layer without touching the engine, so roughly **a quarter of
the requests are cheap**. In the throughput runs: 200,000 acks, ~102,000 cancelled,
~98,000 rejected, out of 400,000.

### Throughput: 10 clients, up to 32 requests in flight each

Each client sent 20,000 orders and 20,000 cancels: 400,000 requests in total, every one
answered.

| Run | Requests/s | Wall time | Frames delivered to clients | Order RTT p50 / p99 |
|---|---:|---:|---:|---:|
| 1 | 38,548 | 10.38 s | 1,986,548 | 8.2 / 9.2 ms |
| 2 | 39,176 | 10.21 s | 1,983,388 | 8.1 / 9.7 ms |
| 3 | 38,972 | 10.26 s | 1,982,788 | 8.1 / 9.4 ms |

The server delivers about 5 frames per request: the reply, plus top-of-book and trade
updates broadcast to all 10 clients (conflated when a client falls behind, see D14).

The ~8 ms round trip here is **queueing, not processing**: 10 clients × 32 in flight =
320 outstanding requests, and at ~39,000/s each waits about 320 / 39,000 ≈ 8.2 ms
(Little's law).

### Latency

| Configuration | Requests/s | Order RTT p50 | p99 | mean | samples |
|---|---:|---:|---:|---:|---:|
| **1 client, 1 request in flight (unloaded)** | 8,669 | **95 µs** | **116 µs** | 98 µs | 5,000 |
| 10 clients, 1 request in flight each | 26,822 | 342 µs | 498 µs | 341 µs | 30,000 |

The **unloaded** figure is the cost of one order on an otherwise idle exchange: two
localhost TCP hops, the client's and the server's event loops, JSON both ways, validation,
risk checks and matching. One caveat: a single client is a single account, so its orders
that would cross are stopped by self-trade prevention and nothing trades in this
configuration; the fill, fill-report and trade-broadcast path isn't in this figure (it is in
the multi-client runs). The engine itself is ~1.5 µs of it (section 1); the rest is networking,
parsing and the asyncio machinery around it.

The 10-client row is *not* an unloaded number: it keeps the server busy. With only one
request per connection there is little to batch per read and write, so the server's
ceiling at this depth is lower than the ~39,000/s it reaches with pipelining, and each
order mostly waits behind the other clients' (10 outstanding / 26,822 per second ≈ 373 µs,
Little's law again). It shows what a bot sees in a busy competition.

### The price of fairness

D13 adds `await asyncio.sleep(0)` before every frame a connection reads, so a bot that
pipelines thousands of messages can't monopolise the event loop (a test proves that
without it a flooding client starves the others). To measure what that costs, the benchmarks
were rerun against a scratch copy of the code with that one line removed:

| Configuration | With the per-frame yield (shipped) | Without it |
|---|---|---|
| 10 clients, 32 in flight each (3 runs) | 38,548 / 39,176 / 38,972 req/s | 66,750 / 65,317 / 65,860 req/s |
| 10 clients, 1 in flight each | 26,822 req/s | 27,097 req/s |
| 1 client, unloaded: order RTT p50 / p99 | 95 / 116 µs | 92 / 116 µs |

**The yield only costs anything under heavy pipelining.** With 32 requests in flight per
client, removing it raises throughput by about 70% (put the other way, the yield costs
about 41% of the no-yield peak). With one request in flight, or a single client, the
difference is within noise. Part of that gap is not the yield itself: without
it, clients fall behind in bursts, more book updates are conflated, and the server sends
fewer frames (4.1 per request against 5.0). The yield is kept because the server is a
competition venue: one bot must not be able to delay everyone else's orders.

## What would make it faster (expectations, not measurements)

None of these are implemented or measured; the ordering is a judgement.

1. **Batching the fairness yield**: yield every *N* frames, or only when a connection's read
   buffer is still non-empty. The measured bounds are 39,000 requests/s (yield every frame)
   and 66,000 (never), so a batched yield should land between them, with unfairness bounded
   by *N* messages.
2. **Binary encoding instead of JSON** for orders and market data, and **uvloop** in place of
   the default asyncio loop. Both target the per-request overhead that dominates the
   unloaded round trip; a profile would show which matters more.
3. **Moving the engine out of CPython** (Rust or C++ behind the same `MatchingEngine` API).
   This should cut engine time substantially, but the engine (~1.5 µs) is a small part of a
   ~95 µs round trip, so it would barely move the server numbers.
