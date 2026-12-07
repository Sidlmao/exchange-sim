# DECISIONS

Each entry: what was chosen, what was rejected, and why. Written to be defended in an
interview, so each one names the trade-off rather than just the choice.

---

## Engine

### D1. Integer ticks for prices, integer units for quantities

**Chosen:** prices are `int` ticks (1 tick = $0.01 in the competition), quantities are `int`.

**Rejected:** `float` (rounding: `0.1 + 0.2 != 0.3`, so two prices that should be equal can
compare unequal and land in different levels); `Decimal` (correct but 10-50x slower per
operation and unnecessary when there is a fixed minimum tick).

**Why:** real venues have a minimum tick, so integer ticks are exact by construction. It also
makes P&L exact: cash is a sum of `price * quantity` integers, so "total P&L across all bots is
zero" can be checked with `==`, not `math.isclose`.

### D2. Book structure: sorted price ladder + dict of levels + intrusive linked list per level

**Chosen:**
- Per side, `dict[price, PriceLevel]` for O(1) access to a level, plus a sorted `list` of keys
  where the *best* price is always last. Bids are keyed by `price`, asks by `-price`, so the
  same "best is at `[-1]`" code works for both sides.
- Each `PriceLevel` is an intrusive doubly linked list of `RestingOrder` nodes (each order has
  `prev`/`next` pointers), with a cached `total_quantity`.
- A global `dict[order_id, RestingOrder]` index, plus a per-owner index.

| Operation | Cost |
|---|---|
| Best bid/ask | O(1) |
| Add order at an existing level | O(1) |
| Add order at a new level | O(log L) search + O(L) memmove, L = number of distinct prices |
| Cancel | O(1) lookup + O(1) unlink; if that empties a non-best level, O(log L) + O(L) to drop the price |
| Match one maker | O(1) |
| Remove the best level after it is consumed | O(1) (`list.pop()`) |
| Cancel all of one owner's orders | k single cancels (no sort: the per-owner dict is insertion ordered, so already in arrival order); worst case O(k·L) if each empties a non-best level |

**Rejected:**
- *Heap per side with lazy deletion.* O(log n) insert, but cancels leave stale entries that
  must be skipped later, best-price lookups need cleanup loops, and depth snapshots require a
  sort. More code paths, worse worst-case behaviour.
- *`sortedcontainers.SortedDict`.* Good, but a third-party dependency for a structure that a
  bisected list handles well at this size. L (distinct prices) is in the tens to hundreds,
  and `list.insert` on a few hundred ints is a sub-microsecond memmove.
- *Balanced tree (red-black / AVL) in pure Python.* O(log L) everything, but each node is a
  Python object and each comparison is interpreted bytecode; for small L it is slower than a
  C-implemented list memmove.
- *`collections.deque` per level.* O(1) append/popleft, but cancelling from the middle is
  O(n) (`deque.remove` scans). Cancels are the most common message type on real venues
  (most orders are cancelled, not filled), so this is the operation to optimise.
- *Insertion-ordered `dict` per level as the FIFO.* O(1) delete, but CPython leaves deleted
  slots as tombstones, so repeatedly reading the first item after deletions from the front
  degrades until the dict resizes. The behaviour depends on an implementation detail.
- *Lazy cancel (mark the order dead, skip it when matching).* O(1) cancel, but every
  aggregate (level quantity, "is this level empty?", depth) must account for dead entries,
  which is a common source of bugs.

**Why:** the intrusive list gives true O(1) for the three hot operations (add at back, match
at front, cancel from anywhere) with no special cases.

### D3. Matching rules

- **Price-time priority.** Best price first, then earliest arrival. Arrival order is the order
  of insertion into the level's linked list; each resting order also stores a monotonically
  increasing `sequence` number so tests can check priority directly.
- **Trade price = maker's price.** The resting order set the price; the aggressor gets any
  price improvement. This is the standard continuous double auction rule.
- **Partial fills keep priority.** A resting order that is partly filled stays at the head of
  its queue (`PriceLevel.reduce` changes quantity in place).
- **Market orders never rest.** Any unfilled remainder is cancelled with reason `UNFILLED`
  (immediate-or-cancel semantics). A resting market order has no price, so it could not be
  placed in a price-ordered book anyway.
- **No price collars on market orders.** A market order can sweep the whole side. Acceptable
  in a simulator; a real venue would add protection bands. The exchange layer's position
  limit bounds how much a single bot can sweep.

### D4. Self-trade prevention: cancel the incoming order ("cancel newest")

**Chosen:** if the next maker to match belongs to the same owner as the incoming order,
matching stops and the incoming order's remaining quantity is cancelled with reason
`SELF_TRADE`. Fills against other owners that happened before that point stand.

**Rejected:**
- *No STP.* A bot trading with itself creates fake volume and moves "last trade price" with no
  economic change. In a competition, a bot could paint the tape to mislead momentum bots.
- *Cancel resting ("cancel oldest").* Silently removes the bot's own quotes, which surprises
  a market maker that sends an aggressive hedge. It also changes the book behind other
  participants' backs.
- *Cancel both.* Most disruptive.
- *Skip over own orders and keep matching deeper.* Breaks price-time priority for everyone
  else (the incoming order would trade at worse prices while a better one, its own, sits in
  the book) and leaves a crossed book if the remainder rests.

**Why:** cancel-newest only affects the order that caused the conflict, never leaves the book
crossed, and is a mode real venues offer (e.g. "expire taker").

### D5. The engine returns events instead of calling callbacks

**Chosen:** every command returns `list[Event]` (`OrderAccepted`, `Fill`, `OrderRested`,
`OrderCancelled`, `OrderRejected`) in the order they happened.

**Rejected:** observer callbacks or an internal event bus.

**Why:** a plain return value keeps the engine a pure state machine. Tests compare event
lists with `==`; the property tests compare the engine's list against a reference model's;
the exchange layer turns events into network messages; benchmarks can discard them. No
re-entrancy questions (a callback that submits an order while the engine is mid-match).

### D6. The engine assigns order ids

Engine order ids are sequential integers from 1, consumed by every submission including
rejected ones. Clients use their own `client_order_id`, mapped by the exchange layer (see
server decisions). This keeps the engine's ids dense, unique, and replayable, and means the
engine never has to validate client-supplied ids.

### D7. Single instrument

One `MatchingEngine` is one instrument. A multi-symbol venue is a `dict[symbol, engine]`
and adds nothing to the matching logic, but it adds a field to every message and complicates
P&L. Left out deliberately.

### D8. Testing strategy: model-based property testing against a naive oracle

**Chosen:** a `hypothesis` `RuleBasedStateMachine` sends random sequences of limit orders,
market orders, invalid orders, cancels (of live, dead and never-issued ids) and mass cancels
to both the engine and `tests/reference_book.py`, a ~120-line implementation that keeps a
flat list and *sorts all candidates by (price, arrival)* on every match. After every step the
two event lists must be identical, and invariants are checked: book not crossed, filled
quantity never exceeds order quantity, every order's quantity is exactly accounted for as
filled + resting + cancelled, every fill is against an order the test independently saw rest
on the other side and prints at that order's price within the taker's limit, cached
aggregates and order views match the book's contents and the reference's, and resting
orders are in priority order. (Positions and cash summing to zero is also asserted, but
honestly that holds by construction per fill; it guards the test's bookkeeping, not the
engine.)

**Limitation:** the oracle encodes the same written spec, including the contested choices
(validate quantity before price, cancel-newest STP, sequence assigned only when an order
rests). Matching it proves the engine implements *the spec*, not that the spec is right, so
each of those choices also has example tests with hand-written expected outcomes
(`TestSpecChoices`, `TestSelfTradePrevention` in `tests/test_engine.py`). Order sequence
numbers are compared against the reference's independently assigned ones.

A second machine (`WideEngineMachine`) reruns the same rules with prices near 10^7 and
quantities up to ~10^6, to catch bugs that only show at large magnitudes.

**Why:** invariant checks alone cannot catch "matched the right price but the wrong order at
that price". Comparing against an oracle that is obviously correct by reading does. The
narrow price band (95-105) and four owners make crossing, sweeping, queuing and self-trade
conflicts frequent.

**Checked that the tests can fail:** deliberate mutations (matching the newest order in a
level instead of the oldest; printing large fills one tick off the maker price; storing the
leftover instead of the original quantity on a resting order; hard-coding the side in order
views) are each caught. The last two survived the first version of the suite and were found
by the milestone review; the suite was strengthened until they failed. The first, third and
fourth are caught by example tests as well as the property suite; the second (a magnitude-
dependent mispricing) only by the property suite.

### D9. Wrong argument types raise `TypeError`; bad values produce `OrderRejected`

`Side` is a `StrEnum`, so the plain string `"buy"` compares *equal* to `Side.BUY` but is not
*identical* to it. The engine uses `is` checks in its hot path, so a raw string used to be
treated as a sell and rest on the wrong side of the book (found in review). Similarly, `bool`
is a subclass of `int` and floats/NaN compare in surprising ways. The submit methods now check
`isinstance(side, Side)` and `type(x) is int` up front.

The same gate covers `owner` (must be `str`: a second review found that a non-string owner
could fail mid-match after fills were applied, leaving the book half-updated), and `cancel`,
`cancel_all` and `depth` check their arguments too. All checks run *before* any state changes.

The split is deliberate: a wrong *type* is a bug in the caller (the protocol layer has already
validated types), so it raises and does not consume an order id. A wrong *value* (zero
quantity) is something a client can legitimately send, so it is a market event with a reason
code. The checks cost four type comparisons per order. The read-only queries (`get_order`,
`orders_of`, `resting_orders`, `open_quantity`) check their arguments the same way: a raw
`"buy"` passed to `resting_orders` used to silently return the asks.

---

## Protocol and server

### D10. Wire format: 4-byte length prefix + JSON object

**Chosen:** `uint32` big-endian length, then a UTF-8 JSON object. Max frame 64 KiB.

**Rejected:**
- *Newline-delimited JSON.* Simpler, but the reader must scan for the delimiter, and a
  client that never sends a newline makes the server buffer without bound unless a separate
  limit is added. A length prefix gives the size up front, so oversize frames are refused
  from the 4-byte header alone, before any body is read.
- *Binary (struct-packed / SBE / FIX).* Much smaller and faster to parse, and what real
  venues use for market data. But bots would need a codec to say anything, and messages
  would be unreadable in a packet capture. For a competition where bots are ~30 lines of
  Python, readability wins. The framing layer is separate from message encoding, so the body
  format could be swapped without touching the server loop.
- *WebSocket / HTTP.* Adds a handshake, masking, and a dependency for no benefit between
  processes on one machine.

### D11. Strict schema validation from dataclass annotations

**Chosen:** each message is a frozen dataclass. `parse_*_message` walks its fields and
checks every value against the annotation: `type(v) is int` (rejects `true` and `5.0`),
ranges and patterns from field metadata, enums by value, unknown fields rejected. Errors name
the field (`"quantity: must be between 1 and 1000000"`) and carry `client_order_id` when it
could be read, so the bot can tie the reject to its order.

**Rejected:** *pydantic* (is installed via FastAPI, but its default "lax" mode coerces `"5"`
to `5` and `5.0` to `5`; strict mode works but hides the rules behind a framework), and
*hand-written per-message validators* (the same checks repeated nine times, with drift
between the docs and the code).

**Why strict:** a lenient exchange teaches bots to send sloppy messages. Rejecting a typo'd
field name catches a bot bug immediately, instead of an order silently going in with a
default.

### D12. Exchange logic is a pure, synchronous class; the server only moves bytes

`Exchange` owns accounts, risk checks, client-to-engine id mapping, and turning engine
events into messages. It returns an `Outbox` (a list of `(recipient, message)` pairs) and
never touches a socket. `ExchangeServer` parses frames, calls `Exchange`, and enqueues the
outbox.

**Why:** every rule that moves money is tested synchronously, including a hypothesis state
machine that drives random order flow (including orders outside the price band),
disconnects, cancel-alls and session close/reopen through it and checks after every step:
position limits, zero-sum position and cash, id-map consistency, contiguous market data
`seq`, the per-order message lifecycle, and that the live mark equals the price of the last
`trade` message the test itself observed. (It also
asserts zero-sum P&L, but that holds for any mark; see D18 for why mark correctness needs
its own tests.)
Socket tests then only need to show that bytes get routed correctly.

### D13. Concurrency model: one asyncio event loop, no locks

**Chosen:** a single thread runs the event loop. Each connection has a reader task and a
writer task. The reader parses a frame and calls `Exchange.handle()`, which is synchronous
and never awaits, so each message is processed atomically. The order in which the loop runs
handlers is the exchange's sequencing.

**Rejected:**
- *Thread per client + a lock around the engine.* The GIL already serialises Python
  bytecode, so threads add lock overhead and context switches but no parallelism for this
  CPU-bound work. Lock ordering bugs become possible.
- *A single "sequencer" task fed by an `asyncio.Queue` from all readers.* This is closer to
  how real matching engines are built (one input journal, one consumer). In one asyncio
  process it adds a queue hop per message and buys nothing, because calling
  `Exchange.handle()` inline is already serialised. It would be the right shape if the engine
  moved to its own process or core.
- *multiprocessing.* Would need the book to live in one process anyway; the IPC cost would
  exceed the matching cost.

**Fairness:** `StreamReader.readexactly()` returns without yielding when data is already
buffered, so a bot pipelining thousands of orders could keep the loop to itself. The reader
does `await asyncio.sleep(0)` before each frame, valid or not, so connections take turns (round robin).
This costs one loop iteration per message; its effect on throughput is measured in
BENCHMARKS.md.

### D14. Bounded outbound buffers, conflated book updates; slow consumers are disconnected

Each connection's outbound frames go into a bounded buffer (10,000 slots by default; a
`deque` plus an `asyncio.Event`, see "Conflation" below). The writer task drains everything
buffered into one `writelines()` and then one `drain()`, so bursts become a single syscall.
If a bot stops reading, the kernel buffers fill, `drain()` blocks, the buffer fills, and the
server drops that bot. (No `error` frame:
the bot isn't reading, so it couldn't receive one; `slow_consumer` is a reserved code.)

**Rejected:** *awaiting `drain()` inline in the matching path* (one stuck client would stall
the exchange for everyone), and *unbounded queues* (one stuck client grows server memory
without limit). Dropping the slow client matches what real venues do with market data
connections that fall behind.

**Conflation.** A review showed the first version let one bot get *others* disconnected
for free: each place/cancel pair at the top of book broadcasts two `book` frames to every
bot, so a flood of them filled any slightly slow bot's queue. Now, if the newest frame
waiting for a client is a `book` update and another arrives, it **replaces** the waiting
one. Only the latest top of book matters, so a client that falls behind sees fewer book
updates (a gap in `seq`) rather than being dropped. Acks, fills, cancels and trades are
never conflated, because each one carries information the bot needs. This is how real
"conflated" market data feeds work. Conflation only merges *consecutive* book updates:
trading interleaves `trade` and `book` messages, so trade flow still takes about two
slots per trade per client. Filling a stalled bot's 10,000 slots that way costs the
attacker thousands of real trades, so it is no longer free, which was the point. The outbound buffer became a `deque` plus an
`asyncio.Event`, since `asyncio.Queue` can't replace its last item.

Broadcast frames (book, trade) are encoded once and the same `bytes` object is queued for
every client.

A dropped slow consumer gets no `error` frame (its queue is full and it isn't reading), and
its orders are cancelled *at the moment it is dropped*, inside the same dispatch, not later
when its reader task wakes up. Otherwise other bots' messages already queued on the loop
could trade against quotes the dropped bot can no longer manage.

### D19. Teardown that a hostile peer can't stall

The first review found that `stop()` could hang forever: a client that stops reading and
then half-closes its socket left its writer blocked in `drain()`, and the connection had
already been removed from the set `stop()` aborts. The rules now are:

- A connection stays registered until its handler has completely finished, so `stop()` can
  always find and abort it.
- Graceful close gives the writer `close_timeout` (1 s) to flush, then aborts.
- A cancelled or failed writer aborts the transport instead of awaiting `wait_closed()`,
  which never completes while unsent data is buffered.

Either of the first two fixes alone prevents the hang; a regression test reproduces it
(it fills the server's write buffer for a non-reading client past the 64 KiB high-water
mark, half-closes, and requires `stop()` to finish), and fails when both fixes are reverted.

Related hardening from the same review: deeply nested JSON (`RecursionError` in the parser)
is a normal invalid payload; client text echoed in errors is truncated, and frames are
encoded with `ensure_ascii=False`, so a reply can't exceed the frame limit; only in-range
`client_order_id`s are echoed; the fairness yield runs for invalid frames too (a client
pipelining garbage used to stall the loop for ~65 ms per 9,000 frames); at most 256
connections, of which at most 64 may be mid-handshake. When a 65th arrives, the **oldest**
pending connection is evicted. The first version refused the newcomer instead, and review
showed 16 idle sockets (reopened every 5 s) then locked out every bot, roster token or
not, including at startup. Evicting the oldest flips that: a real bot sends `hello` at once
and authenticates in well under a millisecond, so idle sockets are what get evicted. An
attacker would have to sustain a flood of new connections faster than bots can say hello,
which is a plain local denial of service and out of scope. A burst of *real* bots larger
than the cap, connecting within one round trip, could evict each other; the cap is 64
(well above any competition here) and the SDK retries briefly on `server_full` to cover
it. **Not implemented:** an idle timeout for authenticated connections. A silent
bot costs one socket and two idle tasks, which is acceptable for a local competition.

### D15. Engine order ids internally, client order ids on the wire

Bots choose `client_order_id`s (like FIX `ClOrdID`). The exchange keeps a two-way map per
account for **live** orders only, so a bot's id space is its own and ids can be reused once
an order is done. Requiring uniqueness only among live orders keeps memory bounded by open
orders, not by session length. Late messages for a finished order cannot be confused with a
new one using the same id, because TCP delivers in order and the old order's last message
(`fill` with `remaining: 0`, or `cancelled`) is sent before the id is free.

### D16. Pre-trade risk: worst-case position check

**Chosen:** an order is rejected if
`position + (resting quantity on that side) + (this order's quantity)` would exceed the
limit in absolute value. Market orders count at full quantity.

**Rejected:** *post-trade checks* (by then the limit is already breached; you can only
liquidate), and *checking only current position* (a bot could rest 10x its limit and get
filled on all of it).

**Why:** if every resting order filled, the position would still be inside the limit, so the
limit holds whatever the order of fills. The cost is conservatism: a market maker with
position 0 and limit 100 can quote at most 100 on each side. The property test asserts
`|position| <= limit` after every step of random flow.

### D17. Cancel-on-disconnect, accounts that survive reconnects, and a closed roster

Resting orders from a bot that disconnected would be stale quotes nobody manages, so they
are cancelled when the connection ends (standard venue behaviour). Position and cash are
*not* reset: a bot can't escape a losing position by reconnecting.

Because accounts survive reconnects, a **name is an identity that controls money**. With one
shared token, anyone holding it could log in as a disconnected rival and trade its account
into a loss, squat a name before its owner connects, or create unlimited accounts. So:

- `ExchangeConfig.bot_tokens` defines a **roster**: only listed names may connect, each with
  its own token (compared in constant time). The competition runner generates a random
  128-bit token per bot and passes it through the `EXSIM_TOKEN` environment variable, not
  argv, because argv is visible to other local users via `ps`.
- Without a roster, `max_accounts` (1,000) caps how many names can ever be created, and
  `max_connections` (256) caps sockets. A competitor can't grow server memory without limit.

### D18. Mark price: last trade while trading, VWAP of the last 200 units at close

**Chosen:** while the session is open the mark is the **last trade price** (the configured
reference price before the first trade). At close it is frozen at the **volume-weighted
average price of the last `closing_vwap_volume` (200) units traded** (floor; the oldest
trade in the window is weighted by the part of it that falls inside). If nothing traded in
that session, the close uses the live mark: the last trade (possibly from an earlier
session), else the reference price. Each `open_session` starts a fresh window. Limit orders must be within `price_band` (1,000 ticks = $10) of the current
mark. Quotes never move the mark.

This took three review rounds to get right, which is the most useful thing to know about it:

1. *Mid whenever both sides are quoted*, argued as "any order that moves the mid can be
   traded against, so moving it costs risk". False when one side is empty: a bot rested
   `sell 1 @ $10,000,000`, nobody would buy it, and the closing mid jumped to ~$5M, turning
   its short position into a ~$250M "profit".
2. *Mid only if the spread is ≤ 100 ticks, plus a price band around the mark.* Stops the
   far quote, but the next review found a bot could **walk** the mark with no counterparty
   at all: keep leapfrogging its own bid and ask, every pair inside the spread cap and the
   band, and the mid (and the band with it) follows. A probe moved the mark from $100 to
   $298.50 in 800 messages.
3. *Last trade / closing VWAP (current).* The underlying problem was that **quoting is free**:
   any mark built from the book can be steered by one participant. A trade cannot be
   produced alone: self-trade prevention (D4) blocks printing against yourself, and the
   per-bot roster (D17) stops one competitor running two names. Moving the last trade means
   actually buying higher (or selling lower) from someone else, which costs money. The
   closing VWAP covers the last 200 *units*, so a few last-second trades can't set the final
   mark either. (The window first counted 20 *trades*; review pointed out that 20 one-lot
   "dust" trades could then fill it for the cost of 20 lots. Counting volume means moving
   the close costs about as many lots as the window holds.)

**Rejected:** *mid with a minimum quote size or minimum resting time* (raises the cost of
walking but doesn't remove it); *a closing auction* (the most robust option real venues
use, but a whole second matching mode); *time-windowed VWAP* (depends on wall-clock time,
and the exchange layer is deliberately clock-free and deterministic; a volume window
replays identically).

**Remaining exposure, stated honestly:** a bot willing to pay can push the last few trades
by crossing the spread against real counterparties near the close ("marking the close").
The VWAP window and the position limit bound how much that can be worth.

**Why the zero-sum identity doesn't help here:** every position is valued at one mark, so
`sum(pnl) = sum(cash) + mark × sum(position) = 0` holds for *any* mark, manipulated or not.
It checks the accounting, not the fairness of the mark. That is why the first two designs
passed every invariant; the manipulation tests are separate and explicit
(`TestMarkManipulation`, `test_closing_mark_is_vwap_of_recent_trades`).

---

## Bot SDK and bots

### D20. Synchronous callbacks, sends buffered and flushed after each callback

**Chosen:** strategies override plain methods (`on_book`, `on_trade`, `on_fill`, `on_timer`,
...) and call `buy`/`sell`/`cancel` from them. Sending writes the frame into the transport
buffer immediately (no `await`); the SDK `drain()`s once after each callback returns.

**Rejected:** *async callbacks* (`async def on_book`). More flexible, but every bot author
then has to understand `await`, and a strategy that awaits mid-callback can observe its own
state changing underneath it. A synchronous callback runs to completion against a
consistent snapshot of position and book. The cost is that a strategy can't do slow I/O
inside a callback, which a trading bot shouldn't anyway.

### D21. The SDK keeps the bot's view of its own state

`Bot` tracks `position` and `cash` (taken from each `fill`, which carries the exchange's
authoritative post-trade values rather than accumulating deltas locally, so the bot can't
drift), top of book, last trade, and `open_orders`, including orders not yet acked and
market orders in flight. `room(side)` mirrors the exchange's worst-case risk check, so a
bot that sizes orders within `room` is never rejected for `position_limit`.

`cancel()` and `cancel_all()` move orders out of `open_orders` immediately, into
`pending_cancels`, which **still count toward `room()`** until the exchange confirms each
one (`cancelled`, a final fill, or an `unknown_order` reject of the cancel, which can only
arrive after the order's final fill). The first version dropped them from `room()` at
once; review showed that if an order had already filled at the exchange but the fill was
still in flight, the bot's position was stale *and* the order no longer counted, so `room()`
overstated what was safe and a requote could be rejected for `position_limit`. A
delayed-delivery loopback test, with that exact sequence pinned as a hypothesis `@example`,
now guards it.

`run()` resets per-connection state (open orders, book, last trade) every time it starts,
because the server cancels a bot's orders when it disconnects without being able to tell
it. Reusing one `Bot` instance to reconnect is therefore safe. A review found the first
version kept stale orders across reconnects, permanently shrinking `room()`.

`bind(sender, welcome)` attaches any object with `new_order`/`cancel`/`cancel_all`. `run()`
uses it with the real client; tests use it with a fake that records orders, or a loopback
into a real `Exchange`. A hypothesis test drives random orders through that loopback and
checks the bot's position, cash, open orders and `room()` against the exchange after every
step, with zero position-limit rejects.

`mark()` mirrors the exchange's mark (last trade, else reference) and `clamp_to_band()`
keeps prices inside the band *around the last mark the bot has seen*. That is not a hard
guarantee: the exchange checks each order against the mark when it processes it, and a
trade still in flight (including one caused by the bot's own earlier order in the same
callback) can move the band. An earlier version of this document claimed it was; review
found the market maker crossing the book with its bid, moving the mark, and getting its
own ask rejected. Strategies that rely on the band should not cross the book. `welcome` carries the exchange's last trade price so
`mark()` is right immediately after a (re)connect; before that field existed, a reconnected
bot centred on the reference price and could have every quote rejected by a narrow band. `fair_price()` is a separate strategy heuristic (the
mid if quoted), and is documented as *not* the exchange's mark.

A `reject` that names one of the bot's orders means that order is gone: in `open_orders` it
can only be the new order being refused (cancels move orders to `pending_cancels` first),
and in `pending_cancels` it is either a refused order or a cancel that found nothing.

**Cancel-then-replace without waiting:** the exchange processes one connection's messages
in order, so `cancel_all()` can clear `open_orders` and the bot can send new quotes at once.
By the time the exchange checks the new orders' risk, the old ones are already gone. This
gives a market maker one-round-trip requoting with no extra state machine.

### D22. Strategy exceptions are logged, not fatal

A bug in `on_trade` logs a traceback and the bot keeps running. In a competition, one
`ZeroDivisionError` on a rare message shouldn't knock a bot out of a 60-second session.
State updates (position, book) happen *before* the callback, so they are never skipped.

### D23. Example strategies

| Bot | Signal | Orders | Role in the market |
|---|---|---|---|
| `random` | Private belief: Gaussian random walk with a 5% per-tick pull toward the mark | Small limit orders near belief (biased to cross), 30% market orders; cancels its own orders that a new one would cross | Noise flow; its drifting belief makes trends for others to find |
| `market_maker` | Last trade, shifted by `0.1` tick per unit of inventory | Two-sided quotes, 2 ticks each side of center, requoted on its timer when the center moves, topped up when partly filled | Liquidity; inventory skew pulls it back toward flat |
| `momentum` | Fast (5) vs slow (20) moving average of trade prices | Market orders toward a target of ±30 | Trend follower |
| `mean_reversion` | Deviation of last trade from an EMA (α = 0.05) | Passive limit at the touch, target `-4 × deviation`, capped at ±40; left alone while unchanged, to keep queue priority | Fades moves; earns the spread when right |

**Why the market maker anchors on the last trade, not the mid:** the mid is usually its own
quotes. Anchoring there makes the inventory skew compound on every requote, so its quotes
walked away at ~10 ticks/s while it held inventory, dragging everyone's mark (found in
review; a test now feeds its own quotes back as the book and asserts they stay put).

Review also caught the random trader cancelling 10-20% of its own orders via self-trade
prevention (its crossing orders hit its own resting ones) and, with several instances,
beliefs drifting ~100 ticks apart and pinning positions at the limit. It now cancels its
own crossed orders first and anchors its belief to the mark. The market maker never crosses the book (its bid stays below the best ask and vice versa),
skips a side that has no in-band price that doesn't cross, and quotes only the
inventory-reducing side when the band squeezes bid and ask together. When its prices are unchanged it **tops up** each side to its target size with an extra
order at the same price, instead of cancelling and replacing. (A review found the
cancel-and-resize version churning every tick near the position limit: `room()`
conservatively counts the quote being replaced, so the new size flipped 5, 2, 5, 2...
Topping up never cancels, keeps queue priority, and converges.) It requotes only on its
timer, not inside `on_fill`: the exchange sends a fill *before* that trade's book
update, so at `on_fill` time the book is stale, and requoting from it re-bid straight into
an aggressor's remaining order (doubling inventory instead of reducing it). The SDK also
sets `last_trade` from each fill for the same reason: the trade's price is already the
exchange's mark when the fill arrives.

Each is 30-80 lines, mostly comments explaining the choices above; the `Joiner` example
in the `Bot` docstring shows a working bot in six (and has its own test). Each strategy is
unit tested deterministically by feeding messages into
`Bot.handle()` with a fake client that records orders. No sockets, no timing. The random
trader is seeded, so its order stream is reproducible.

---

## Competition

### D24. Bots run as separate processes

**Chosen:** the runner starts the exchange in its own process and launches each bot with
`python -m exsim.bots <kind> --name ...` as a subprocess, over real TCP on localhost.

**Rejected:** *bots as asyncio tasks in the exchange's event loop.* Simpler and faster to
start, but a bot that does heavy computation in a callback blocks the loop, which stalls the
exchange and every other bot. A crash or `sys.exit` in a bot could take the exchange down.
In-process bots are fine for tests (several tests do exactly that), but in a competition
the processes must be isolated. Separate processes also mean a bot can be written in any
language that speaks the protocol: against `exsim server` today. (`exsim compete` currently
launches Python bots, registry kinds or `module:Class`, because it hands each its roster
token.)

### D25. Session lifecycle, failure handling, and final standings

1. **Validate first.** Unique names matching the protocol's name rule (they also become log
   file names, so `../x` is refused rather than written outside the log dir), known bot
   kinds, positive duration, a port in 0-65535, a usable log dir, positive exchange
   settings. Names are compared case-insensitively, since they become log file names and
   macOS filesystems ignore case. Mistakes are a one-line
   error and exit code 2, never a traceback.
2. **Start**: take an exclusive `flock` on the log dir (another running competition's
   directory is refused without being touched), bind the port (a port in use is a clear
   error suggesting `--port 0`, and since this run holds the lock, its failure record
   replaces any stale results), clear this run's old artifacts, spawn bots, and wait until
   every bot is connected. Fail fast, naming the bot and its log file, if a process exits or
   the connect timeout passes. The session stays closed while bots connect, so nobody gets
   a head start. (`--connect-timeout`, default 15 s, for slow-starting bots.)
3. **Trade** for the duration.
4. **Close** the session. This freezes the closing mark and cancels all resting orders, so
   the standings are final the moment it returns, regardless of messages still in flight.
   **Results are written right here**, before shutdown starts, so an interrupt during
   shutdown can't lose a completed session.
5. **Shut down** (on success *and* on every failure path, including Ctrl-C, SIGTERM and a
   second interrupt during shutdown): stop the server, after which healthy bots exit on
   EOF (the server gives connections up to 1 s to flush first); wait for all bots **together**
for up to 5 s; then `SIGKILL` **every** bot's process
   group. Each bot runs in its own group, so anything it spawned dies with it, even if the
   bot itself exited cleanly. The kill sits in nested `finally` blocks, so cancellation at
   any await still reaches it.

   This step took five review rounds. The first version waited 5 s per bot in turn and
   leaked hung bots on SIGTERM; the second skipped the kill if interrupted during the wait,
   and only killed groups of bots still running, orphaning children of bots that exited;
   the third mapped SIGTERM to `KeyboardInterrupt`, which asyncio raises from inside its
   event loop, so a second SIGTERM escaped cleanup; the fourth re-raised SIGTERM/SIGHUP as
   SIGINT to reuse asyncio's handler, but that handler raises `KeyboardInterrupt` itself
   from the second SIGINT on (a burst of Ctrl-Cs leaked bots), does nothing when SIGINT is
   inherited as ignored (shell background jobs: SIGTERM was silently ignored), and
   overriding SIGHUP broke `nohup`.

   **Final design:** the CLI owns the signals. `loop.add_signal_handler` registers SIGINT,
   SIGTERM and SIGHUP; the handler runs as an ordinary loop callback, never in the middle
   of other code. The first signal cancels the main task (whose cleanup stops the server
   and reaps every bot); later signals only print "already stopping". A signal inherited
   as *ignored* is left ignored, which is how `nohup` and background jobs are meant to
   work. Writing `results.json` can't block shutdown: a write failure (log dir deleted
   mid-run, disk full) is logged and the reap still happens. A non-writable log dir is
   detected before any bot starts.

   A lesson from the tests: the "hung bot was killed" checks used `pgrep -f "--name …"`,
   and pgrep parsed the leading `--` as an option, failed, printed nothing, and so reported
   "not running" every time. Every leak assertion was vacuous until a mutation run showed
   the old code passing. The helper now asserts pgrep itself succeeded.

**Checks.** `sum(position) == 0`, `sum(cash) == 0`, `sum(P&L) == 0`, and **peak**
`|position| <= limit`. The exchange records each account's largest-ever absolute position,
so a breach that was unwound before the close still fails.

**Output that can't change the outcome.** All CLI output goes through one `say()` helper.
If the terminal or pipe is gone (`| head`, `| tee` killed by the same Ctrl-C, a closed SSH
session), it points that stream's file descriptor at `/dev/null` instead of letting the
`BrokenPipeError` (or Python's failed final flush, exit 120) replace the real exit code.

**Exit codes**, so a script can't mistake a broken run for a valid one:

| Code | Meaning |
|---|---|
| 0 | Completed, all checks passed |
| 1 | Completed, an accounting check failed |
| 2 | Could not run: bad arguments, port in use, a bot failed to start or connect |
| 3 | Unexpected internal error (a bug); bots are still reaped |
| 130 | Interrupted (SIGINT, SIGTERM or SIGHUP); bots are still reaped. If the session had already closed, its final results are printed and saved |

A bot that crashes mid-session doesn't invalidate the run (its account is still valued at
the close): status stays `completed`, exit code 0, and the CLI prints a warning with the
bot's exit code. `exsim server` is meant to be stopped with Ctrl-C, so there that exits 0
after printing the final leaderboard.

**Artifacts.** `runs/latest/results.json` and `runs/latest/<name>.log`. At the start of
every run, the old `results.json` and the `<name>.log` of each configured bot are deleted,
and nothing else (an earlier version deleted every `*.log` in the directory, which is wrong
for `--log-dir .`), and a failed or interrupted run
writes `{"status": "failed" | "interrupted", "error": ...}`, so the directory never shows a
previous run's results as if they were current. The one exception is deliberate: a run
refused because its log dir is locked by *another* running competition writes nothing,
since that directory belongs to the other run. (A run that fails only on the port holds its
own lock, so it does write its failure record.) A `.lock` file stays in the log dir (it is
what `flock` locks; harmless to delete between runs). `results.json` amounts are integer cents;
`bots[].ever_connected` says whether a bot logged in at all.

**Position limits** are enforced pre-trade by the exchange (D16), not by the runner. A test
runs a bot that buys 1 lot at a time with market orders, ignoring `room()`, against a
limit of 7: every order fits on its own, so only the exchange's cumulative check can stop
it, and the test asserts it traded up to a peak of exactly 7 and was then rejected.

**What the roster token does and doesn't protect.** It stops one bot connecting under
another's name by accident, or squatting a name. It is not a sandbox: all bots run as the
same OS user, so a hostile bot could read another's environment or kill it. Real isolation
would need separate users or containers.

---

## Leaderboard

### D26. FastAPI on the exchange's own event loop; the page polls a JSON endpoint

**Chosen:** the leaderboard is a FastAPI app served by uvicorn *as a task on the exchange
server's event loop*. `GET /<key>/api/state` builds a snapshot straight from the `Exchange`
object (standings, top-10 depth, last 20 trades, mark, session state); one static HTML
page fetches it every 500 ms and re-renders with plain DOM calls.

**Why the same loop:** the handlers are `async def` with no `await` inside, so each
snapshot runs start to finish on the loop thread between two exchange events, exactly like
the order handlers. It can never see the exchange halfway through processing an order (a
fill applied to the buyer but not yet the seller). No locks, no copying state across
threads or processes. The cost is that a slow request delays matching; a snapshot is a few
dozen small objects, so that is microseconds, and the page polls at 2 Hz.

**The `async def` is load-bearing.** The first version used plain `def` handlers, which
FastAPI silently runs in a thread pool. The snapshot then raced the event loop: review
caught snapshots where positions and P&L didn't sum to zero, and "dictionary changed size
during iteration" 500s. A test now asserts the snapshot runs on the main thread (that is the guard; a
second test that polls while trades churn is only a smoke test, since the race window is
too small to hit reliably).

**Binding the port ourselves.** uvicorn calls `sys.exit()` when it can't bind, which would
end the whole exchange process. `serve_in_background` binds the socket first and hands it
to uvicorn, so a busy port is an ordinary `OSError`. `WebServer.stop()` doesn't raise for
the web server's own failures (it runs on the exchange's shutdown path) but does pass on a
cancellation of its caller; the CLI prints a finished competition's results before
stopping the page, so a Ctrl-C at that moment can't turn a completed run into
"interrupted". Wildcard hosts (`::`, `""`) bind dual-stack so the printed
`http://127.0.0.1:…` URL works.

**Polling, defensively.** The page schedules the next request only after the previous one
finishes, aborts any request that takes over 2 s, checks the HTTP status, and dims the
tables while disconnected, so a slow or dead server can't pile up requests or show stale
data as if it were live.

**Rejected:**
- *WebSocket push.* Lower latency and no wasted requests, but needs per-client send
  queues, backpressure, and reconnect logic in the browser: the same problems the exchange
  server already solves, solved again for a human audience that can't see faster than
  ~2 updates a second anyway. Polling is stateless and trivially correct.
- *Web server in a separate process reading a shared store.* Needs a serialisation format
  and a store (or IPC) for no benefit at this scale.
- *A frontend framework.* One page, three tables and a sparkline. Plain JS with
  `textContent` (never `innerHTML`, which a test checks) means bot names can't inject
  markup, and there is no build step.

uvicorn's `serve()` normally installs its own SIGINT/SIGTERM handlers. A small subclass
disables that, so Ctrl-C belongs to the exchange process: it ends the competition and
prints the final leaderboard.

**A private URL.** The page shows far more than bots receive over the protocol: 10 levels
of depth, who traded with whom, and every rival's live position and P&L. Bots run on the
same machine, so an open page would let one bot trade on information the others don't
have (review caught this). The CLI
therefore serves it under a random 128-bit key in the path (`http://host:8000/<key>/`),
printed only to the runner's terminal; bots' output goes to log files, so they never see
it. (So don't `tee` the runner's own output into a place bots can read.)

The page binds a **specific literal** address, `--web-host` (default `127.0.0.1`, separate
from the exchange's `--host`; a hostname is resolved and the literal IP is both bound and
printed in the URL), and binds it **after the exchange is listening but before any bot is
spawned** (a runner hook, `on_listening`), so a bot can't pre-empt it. It also refuses
outright to use the exchange's port: on macOS a specific bind (`127.0.0.1:P`) succeeds next
to a wildcard listener (`0.0.0.0:P`), so with `--host 0.0.0.0 --port 8000` the page would
otherwise have silently taken every local bot connection away from the exchange (found in
review; Linux refuses that bind, macOS doesn't). Review showed why both
matter: on a wildcard bind (`0.0.0.0`/`::`), a same-user process can bind the more specific
`127.0.0.1:port` and receive the printed URL's requests, private key included, and bots
used to exist before the port was bound. A specific bind refuses a squatter (the page is
then simply not started, with a warning; the same happens if `--web-port` equals the
exchange's port); a wildcard `--web-host` still works for remote
viewing but prints a warning about exactly this. Every other path is a cheap 404 (about 0.1 ms) that never touches exchange state, and
uvicorn is capped at 32 concurrent connections, which bounds the work the page can put on
the exchange's loop at once. That caps concurrency, not request rate. Measured: a local process
flooding wrong-key requests over 8 keep-alive connections (~14k requests/s) raised a
protocol client's order-to-ack latency from 0.38 ms to 1.95 ms median, and holding 32
connections open makes the organiser's page answer 503. That is the same order of power a
bot already has by flooding the exchange protocol itself, which also has no rate limit; a
real venue would rate-limit both. (Same-user processes can't be fully sandboxed from each
other, see D25: this stops a bot finding or intercepting the page, not a bot that sets out
to read another process's memory.)

**Wiring.** `exsim compete` and `exsim server` serve the page on `--web-port` (default
8000; 0 disables). For a competition it starts once every bot is connected, just before
trading opens. After the close it stays up for `--web-linger` seconds (default 15) showing
the closed session and the final P&L at the closing mark; the first version stopped it
the instant the session closed, so a browser never saw the official result. The results
are printed before the linger starts, and Ctrl-C during it exits with the run's own code.
When the server finally goes away the page keeps showing "session closed: final results"
rather than marking the official result as stale. A busy web port is a warning, not a failed
competition: the leaderboard is a convenience, the results are what matter. A test checks
that Ctrl-C with the page running is handled once (uvicorn would otherwise capture SIGINT
itself and re-raise it after its own shutdown).
