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
