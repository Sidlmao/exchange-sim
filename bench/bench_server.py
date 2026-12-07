"""End-to-end server benchmark: N concurrent clients over localhost TCP.

The exchange runs in its own process (exactly as in a competition). Each client runs in
its own process too, so client-side work doesn't run on the server's event loop (they do
share the machine's cores with each other and with whatever else is running). Every client:

* connects and authenticates,
* waits at a shared barrier so all clients start together,
* keeps up to ``--window`` requests in flight, alternating new limit orders (priced around
  the mid, so some trade) with cancels of its own older orders,
* records the send-to-reply latency of every new order (``ack`` or ``reject``),
* reads *all* server traffic, including the market data broadcast to every client.

Reported: aggregate requests/s handled by the server (orders + cancels, timed from the
start barrier until the driver has every client's result, which is a few milliseconds after
the last reply), the reply mix, and order round-trip latency percentiles.

Usage: ``uv run python -m bench.bench_server [--clients 10] [--orders 20000] [--json]``
"""

from __future__ import annotations

import argparse
import asyncio
import json
import math
import multiprocessing as mp
import os
import random
import socket
import statistics
import struct
import sys
import time
from multiprocessing.queues import Queue
from multiprocessing.synchronize import Barrier, Event
from typing import Any

from exsim.protocol.framing import encode_frame
from exsim.server.exchange import Exchange, ExchangeConfig
from exsim.server.server import ExchangeServer, ServerConfig

HEADER = struct.Struct(">I")
SEND_TIMEOUT = 30.0
"""Seconds a client waits for an in-flight slot before giving up (a lost reply can't hang)."""


# ------------------------------------------------------------------------------------------
# Server process
# ------------------------------------------------------------------------------------------


def serve(port: int, ready: Event) -> None:
    """Run an exchange with limits high enough not to interfere with the benchmark."""

    async def main() -> None:
        ex = Exchange(
            ExchangeConfig(position_limit=10**9, max_open_orders=10**6, reference_price=10_000)
        )
        server = ExchangeServer(ex, ServerConfig(port=port, outbound_queue_size=1_000_000))
        await server.start()
        server.open_session()
        ready.set()
        await asyncio.Event().wait()

    asyncio.run(main())


# ------------------------------------------------------------------------------------------
# Client process
# ------------------------------------------------------------------------------------------


def client(
    index: int, port: int, orders: int, window: int, barrier: Barrier, out: Queue[dict[str, Any]]
) -> None:
    """Run one benchmark client and put its results (or its error) on ``out``."""
    try:
        out.put(asyncio.run(_client(index, port, orders, window, barrier)))
    except BaseException as exc:  # report it to the driver instead of dying silently
        out.put({"error": f"client {index}: {type(exc).__name__}: {exc}"})
        raise


async def _client(
    index: int, port: int, orders: int, window: int, barrier: Barrier
) -> dict[str, Any]:
    reader, writer = await asyncio.open_connection("127.0.0.1", port, limit=1 << 22)
    writer.write(encode_frame({"type": "hello", "name": f"bench{index}"}))
    await writer.drain()
    await asyncio.get_running_loop().run_in_executor(None, barrier.wait)

    rng = random.Random(index)
    sent_at: dict[int, int] = {}
    latencies: list[int] = []
    replies = 0
    frames = 0
    reply_types: dict[str, int] = {}
    in_flight = asyncio.Semaphore(window)
    done = asyncio.Event()
    total_requests = orders * 2  # each order is followed (later) by a cancel attempt

    async def read_loop() -> None:
        nonlocal replies, frames
        buf = b""
        while replies < total_requests:
            chunk = await reader.read(1 << 20)
            if not chunk:
                break
            buf += chunk
            pos = 0
            now = time.perf_counter_ns()
            while len(buf) - pos >= 4:
                (n,) = HEADER.unpack_from(buf, pos)
                if len(buf) - pos - 4 < n:
                    break
                body = buf[pos + 4 : pos + 4 + n]
                pos += 4 + n
                frames += 1
                # Cheap classification without a full JSON parse on the hot path.
                if body.startswith(b'{"type":"ack"') or body.startswith(b'{"type":"reject"'):
                    msg = json.loads(body)
                    coid = msg.get("client_order_id")
                    if coid is not None and coid in sent_at and coid % 2 == 0:
                        latencies.append(now - sent_at.pop(coid))
                    kind = msg["type"] if msg["type"] == "ack" else f"reject:{msg['reason']}"
                    reply_types[kind] = reply_types.get(kind, 0) + 1
                    replies += 1
                    in_flight.release()
                elif body.startswith(b'{"type":"cancelled"'):
                    msg = json.loads(body)
                    if msg["reason"] == "user":
                        reply_types["cancelled"] = reply_types.get("cancelled", 0) + 1
                        replies += 1
                        in_flight.release()
            buf = buf[pos:]
        done.set()

    reader_task = asyncio.create_task(read_loop())
    start = time.perf_counter()
    for k in range(orders):
        coid = 2 * k  # even ids: new orders; cancels target an older even id
        side = "buy" if rng.random() < 0.5 else "sell"
        offset = int(abs(rng.gauss(0, 4))) - 1
        price = 10_000 - offset if side == "buy" else 10_000 + offset
        await asyncio.wait_for(in_flight.acquire(), SEND_TIMEOUT)
        sent_at[coid] = time.perf_counter_ns()
        writer.write(
            encode_frame(
                {
                    "type": "new_order",
                    "client_order_id": coid,
                    "side": side,
                    "order_type": "limit",
                    "price": price,
                    "quantity": rng.randint(1, 5),
                }
            )
        )
        await asyncio.wait_for(in_flight.acquire(), SEND_TIMEOUT)
        target = 2 * max(0, k - 20)
        writer.write(encode_frame({"type": "cancel", "client_order_id": target}))
        if k % 32 == 0:
            await writer.drain()
    await writer.drain()
    try:
        await asyncio.wait_for(done.wait(), 60)
    finally:
        elapsed = time.perf_counter() - start
        reader_task.cancel()
        writer.close()
    return {
        "requests": total_requests,
        "replies": replies,
        "frames": frames,
        "elapsed": elapsed,
        "latencies": latencies,
        "reply_types": reply_types,
    }


# ------------------------------------------------------------------------------------------
# Driver
# ------------------------------------------------------------------------------------------


def free_port() -> int:
    """Ask the OS for an unused TCP port."""
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        port: int = s.getsockname()[1]
        return port


def pct(values: list[int], q: float) -> float:
    """Nearest-rank percentile ``q`` in [0, 100]."""
    s = sorted(values)
    k = max(0, min(len(s) - 1, math.ceil(q / 100 * len(s)) - 1))  # rank ceil(q*n/100)
    return float(s[k])


def run(clients: int, orders: int, window: int) -> dict[str, Any]:
    """Run one benchmark and return aggregate results."""
    ctx = mp.get_context("spawn")
    port = free_port()
    ready = ctx.Event()
    server = ctx.Process(target=serve, args=(port, ready), daemon=True)
    server.start()
    if not ready.wait(15):
        raise RuntimeError("server did not start")
    barrier = ctx.Barrier(clients + 1)
    out = ctx.Queue()
    procs = [
        ctx.Process(target=client, args=(i, port, orders, window, barrier, out), daemon=True)
        for i in range(clients)
    ]
    for p in procs:
        p.start()
    try:
        barrier.wait(timeout=60)
        t0 = time.perf_counter()
        results = [out.get(timeout=300) for _ in procs]
        errors = [r["error"] for r in results if "error" in r]
        if errors:
            raise RuntimeError("; ".join(errors))
        wall = time.perf_counter() - t0
    finally:
        for p in procs:
            p.join(5)
            if p.is_alive():
                p.terminate()
        server.terminate()
        server.join(5)

    replies = sum(r["replies"] for r in results)
    lat = [v for r in results for v in r["latencies"]]
    mix: dict[str, int] = {}
    for r in results:
        for k, v in r["reply_types"].items():
            mix[k] = mix.get(k, 0) + v
    return {
        "clients": clients,
        "orders_per_client": orders,
        "window": window,
        "requests": sum(r["requests"] for r in results),
        "replies": replies,
        "frames_received": sum(r["frames"] for r in results),
        "wall_seconds": wall,
        "requests_per_second": replies / wall,
        "reply_mix": dict(sorted(mix.items(), key=lambda kv: -kv[1])),
        "order_rtt_us": {
            "p50": pct(lat, 50) / 1000,
            "p99": pct(lat, 99) / 1000,
            "mean": statistics.fmean(lat) / 1000,
            "samples": len(lat),
        },
    }


def main() -> None:
    """Parse arguments, run, and print a report."""
    parser = argparse.ArgumentParser()
    parser.add_argument("--clients", type=int, default=10)
    parser.add_argument("--orders", type=int, default=20_000, help="new orders per client")
    parser.add_argument("--window", type=int, default=32, help="max requests in flight per client")
    parser.add_argument("--json", action="store_true")
    args = parser.parse_args()
    result = run(args.clients, args.orders, args.window)
    if args.json:
        print(json.dumps(result, indent=2))
        return
    r = result
    print(
        f"{r['clients']} clients x {r['orders_per_client']:,} orders (+ as many cancels), "
        f"window {r['window']}, cpus {os.cpu_count()}, python {sys.version.split()[0]}"
    )
    print(
        f"replies {r['replies']:,}/{r['requests']:,} in {r['wall_seconds']:.2f}s -> "
        f"{r['requests_per_second']:,.0f} requests/s; "
        f"{r['frames_received']:,} frames delivered to clients"
    )
    print("reply mix: " + ", ".join(f"{k} {v:,}" for k, v in r["reply_mix"].items()))
    lat = r["order_rtt_us"]
    print(
        f"order round trip (send -> ack): p50 {lat['p50']:.0f} µs, p99 {lat['p99']:.0f} µs, "
        f"mean {lat['mean']:.0f} µs ({lat['samples']:,} samples)"
    )


if __name__ == "__main__":
    main()
