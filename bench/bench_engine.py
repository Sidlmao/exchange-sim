"""Matching engine micro-benchmark: throughput and per-operation latency.

Replays a deterministic, pre-generated workload against ``MatchingEngine`` (no I/O, no
protocol). Two passes over identical workloads:

1. Throughput: run every operation back to back and divide by wall time.
2. Latency: time each operation individually with ``perf_counter_ns``. Per-call timer
   overhead is measured and reported separately (it is not subtracted).

Workload (seeded): 10 owners; 55% limit orders priced around a slowly drifting mid
(some cross and trade, most rest), 30% cancels of a random live order, 15% market orders.

Usage: ``uv run python -m bench.bench_engine [--ops N] [--seed S] [--json]``
"""

from __future__ import annotations

import argparse
import gc
import json
import math
import random
import statistics
import time
from dataclasses import dataclass
from typing import Literal

from exsim.engine import (
    CancelReason,
    Event,
    Fill,
    MatchingEngine,
    OrderCancelled,
    OrderRested,
    Side,
)

type OpKind = Literal["limit", "market", "cancel"]


@dataclass(frozen=True, slots=True)
class Op:
    """One pre-generated engine call."""

    kind: OpKind
    owner: str
    side: Side
    price: int
    quantity: int
    cancel_index: int  # for cancels: index into the list of live order ids at that moment


def generate(n: int, seed: int) -> list[Op]:
    """Build a deterministic list of ``n`` operations."""
    rng = random.Random(seed)
    owners = [f"bot{i}" for i in range(10)]
    mid = 10_000.0
    ops: list[Op] = []
    for _ in range(n):
        mid += rng.gauss(0, 0.05)
        r = rng.random()
        owner = rng.choice(owners)
        side = Side.BUY if rng.random() < 0.5 else Side.SELL
        if r < 0.55:
            # Mostly passive: buys below mid, sells above, with a tail that crosses.
            offset = int(abs(rng.gauss(0, 6))) - 1
            price = round(mid) - offset if side is Side.BUY else round(mid) + offset
            ops.append(Op("limit", owner, side, price, rng.randint(1, 10), 0))
        elif r < 0.85:
            ops.append(Op("cancel", owner, side, 0, 0, rng.randrange(1 << 30)))
        else:
            ops.append(Op("market", owner, side, 0, rng.randint(1, 5), 0))
    return ops


class Runner:
    """Applies ops to an engine, tracking live orders so cancels target real ones."""

    def __init__(self) -> None:
        self.engine = MatchingEngine()
        self.live: list[tuple[int, str]] = []  # (order_id, owner); may hold dead ids

    def apply(self, op: Op) -> list[Event]:
        """Run one op and return the engine's events (the only part that is timed)."""
        e = self.engine
        if op.kind == "limit":
            events = e.submit_limit(op.owner, op.side, op.price, op.quantity)
            last = events[-1]
            if isinstance(last, OrderRested):
                self.live.append((last.order_id, op.owner))
            return events
        if op.kind == "market":
            return e.submit_market(op.owner, op.side, op.quantity)
        # Cancel a (probably) live order chosen by index; swap-remove keeps this O(1).
        while self.live:
            i = op.cancel_index % len(self.live)
            order_id, owner = self.live[i]
            self.live[i] = self.live[-1]
            self.live.pop()
            if e.get_order(order_id) is not None:
                return e.cancel(order_id, owner)
        return e.cancel(0, op.owner)


def classify(kind: OpKind, events: list[Event]) -> str:
    """Label an operation by what actually happened (computed outside the timed region)."""
    fills = any(isinstance(x, Fill) for x in events)
    stp = any(isinstance(x, OrderCancelled) and x.reason is CancelReason.SELF_TRADE for x in events)
    if kind == "cancel":
        return "cancel" if isinstance(events[-1], OrderCancelled) else "cancel (unknown id)"
    if stp:
        return f"{kind}: self-trade cancelled" + (" after fills" if fills else "")
    if kind == "market":
        return "market: fills" if fills else "market: no liquidity"
    rests = isinstance(events[-1], OrderRested)
    if fills:
        return "limit: trades, then rests" if rests else "limit: trades fully"
    return "limit: rests"


def run_throughput(ops: list[Op]) -> tuple[float, int]:
    """Return (seconds, resting orders at end)."""
    runner = Runner()
    apply = runner.apply
    gc.collect()
    gc.disable()
    try:
        start = time.perf_counter()
        for op in ops:
            apply(op)
        elapsed = time.perf_counter() - start
    finally:
        gc.enable()
    return elapsed, len(runner.engine)


def run_latency(ops: list[Op]) -> tuple[dict[str, list[int]], dict[str, int]]:
    """Return nanosecond timings per op label, and event counts from the same run."""
    runner = Runner()
    apply = runner.apply
    clock = time.perf_counter_ns
    buckets: dict[str, list[int]] = {}
    counts = {"fills": 0, "self_trade_cancels": 0, "unfilled_cancels": 0}
    gc.collect()
    gc.disable()
    try:
        for op in ops:
            t0 = clock()
            events = apply(op)
            t1 = clock()
            buckets.setdefault(classify(op.kind, events), []).append(t1 - t0)
            for x in events:
                if isinstance(x, Fill):
                    counts["fills"] += 1
                elif isinstance(x, OrderCancelled) and x.reason is CancelReason.SELF_TRADE:
                    counts["self_trade_cancels"] += 1
                elif isinstance(x, OrderCancelled) and x.reason is CancelReason.UNFILLED:
                    counts["unfilled_cancels"] += 1
    finally:
        gc.enable()
    return buckets, counts


def timer_overhead(samples: int = 200_000) -> int:
    """Median cost of two back-to-back ``perf_counter_ns`` calls, in ns."""
    clock = time.perf_counter_ns
    deltas = []
    for _ in range(samples):
        t0 = clock()
        deltas.append(clock() - t0)
    return int(statistics.median(deltas))


def pct(values: list[int], q: float) -> float:
    """Nearest-rank percentile ``q`` in [0, 100]."""
    s = sorted(values)
    k = max(0, min(len(s) - 1, math.ceil(q / 100 * len(s)) - 1))  # rank ceil(q*n/100)
    return float(s[k])


def main() -> None:
    """Run both passes and print a Markdown report (or JSON)."""
    parser = argparse.ArgumentParser()
    parser.add_argument("--ops", type=int, default=500_000)
    parser.add_argument("--seed", type=int, default=7)
    parser.add_argument("--repeats", type=int, default=5)
    parser.add_argument("--json", action="store_true")
    args = parser.parse_args()

    ops = generate(args.ops, args.seed)
    run_throughput(ops[: min(len(ops), 50_000)])  # warm-up
    runs = [run_throughput(ops) for _ in range(args.repeats)]
    times = [t for t, _ in runs]
    best, median = min(times), statistics.median(times)
    buckets, counts = run_latency(ops)
    overhead = timer_overhead()
    all_lat = [v for vs in buckets.values() for v in vs]

    result = {
        "ops": args.ops,
        "repeats": args.repeats,
        "throughput_best_ops_per_s": args.ops / best,
        "throughput_median_ops_per_s": args.ops / median,
        "resting_at_end": runs[0][1],
        "timer_overhead_ns": overhead,
        "latency_ns": {
            label: {
                "count": len(v),
                "p50": pct(v, 50),
                "p99": pct(v, 99),
                "p999": pct(v, 99.9),
                "mean": statistics.fmean(v),
            }
            for label, v in sorted(buckets.items(), key=lambda kv: -len(kv[1]))
        },
        "all_latency_ns": {"p50": pct(all_lat, 50), "p99": pct(all_lat, 99)},
        "events": counts,
    }
    if args.json:
        print(json.dumps(result, indent=2))
        return
    print(f"ops: {args.ops:,}  repeats: {args.repeats}  resting at end: {runs[0][1]:,}")
    print(
        f"throughput: best {result['throughput_best_ops_per_s']:,.0f} ops/s, "
        f"median {result['throughput_median_ops_per_s']:,.0f} ops/s"
    )
    print(f"timer overhead (not subtracted): {overhead} ns")
    print(
        f"all operations: p50 {result['all_latency_ns']['p50'] / 1000:.2f} µs, "
        f"p99 {result['all_latency_ns']['p99'] / 1000:.2f} µs"
    )
    print(
        f"events in the latency pass: {counts['fills']:,} fills, "
        f"{counts['self_trade_cancels']:,} self-trade cancels, "
        f"{counts['unfilled_cancels']:,} unfilled market-order cancels\n"
    )
    print("| Operation | Count | p50 (µs) | p99 (µs) | p99.9 (µs) | mean (µs) |")
    print("|---|---:|---:|---:|---:|---:|")
    for label, s in result["latency_ns"].items():
        print(
            f"| {label} | {s['count']:,} | {s['p50'] / 1000:.2f} | {s['p99'] / 1000:.2f} "
            f"| {s['p999'] / 1000:.2f} | {s['mean'] / 1000:.2f} |"
        )


if __name__ == "__main__":
    main()
