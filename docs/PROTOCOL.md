# Wire protocol

TCP, one connection per bot. Every message in both directions is one **frame**:

```
+----------------------+-------------------------------+
| length: uint32 (BE)  | body: `length` bytes of UTF-8 |
|                      | JSON, exactly one object      |
+----------------------+-------------------------------+
```

- `length` is 1 to 65,536. A length of zero, or larger than 65,536, is a framing error: the
  server sends `error` (`invalid_message`) and closes the connection, because the stream can
  no longer be split into frames reliably.
- The body must be UTF-8 JSON encoding one object with a string `"type"` field.
  `NaN`, `Infinity` and numbers too large to be finite (`1e400`) are rejected. After `hello`, a body that is not valid UTF-8 JSON
  (including absurdly deep nesting) or fails the schema gets a `reject` and the connection
  stays open, since framing is intact. *Before* a successful `hello`, any invalid first
  frame gets `error` and the connection is closed.
- All prices are integer ticks and all quantities integer units. A JSON number with a decimal
  point (`5.0`), or a boolean, is never accepted where an integer is expected.
- Unknown fields are rejected, so a typo like `"qty"` fails loudly instead of being ignored.

The tables below are written by hand from the dataclasses in
`src/exsim/protocol/messages.py`, which are the source of truth.

## Session flow

```
client                                   server
  | -- hello {name, token?} ------------->  |
  | <------------- welcome {...} ---------  |   or: error {...} then close
  | <------------- book {...} (snapshot) -  |
  | -- new_order {...} ------------------>  |
  | <------------- ack | reject ----------  |
  | <------------- fill ... / cancelled --  |   own order events
  | <------------- book / trade ----------  |   market data, to every bot
  | <------------- session {open} --------  |   trading opened / closed
```

- The first frame must be `hello`, within 5 seconds, or the server sends `error` and closes.
- The server accepts at most 256 connections and 1,000 distinct names; beyond that, `error`
  (`server_full`) and close. At most 64 connections may be waiting to send `hello`; when
  another arrives, the *oldest* waiting one gets `server_full` ("evicted: too many pending
  handshakes") and is closed. Send `hello` immediately after connecting.
- A bot name may be connected at most once at a time. The **account** (position, cash) is
  kept when a bot disconnects, so it can reconnect with the same name.
- **Names are only as strong as the tokens.** With a single shared `token`, anyone holding
  it can log in under any name that is not currently connected, and inherit that account.
  The competition runner therefore uses a **roster**: a separate random token per bot name,
  and names not on the roster are refused.
- **Cancel on disconnect:** when a connection ends, all of that bot's resting orders are
  cancelled.
- For any single order, messages arrive in this order: `ack` (or `reject`), then zero or more
  `fill`s, then at most one `cancelled`. Nothing follows a `fill` with `remaining: 0` or a
  `cancelled`. A limit order that is not fully filled and not cancelled is resting in the book.
- A `reject` never changes any order. If it carries the `client_order_id` of one of your live
  orders (for example `duplicate_client_order_id`, or a refused `cancel`), it refers to the
  refused *request*; the live order is unaffected. Use `ack` / `fill` / `cancelled`, which
  also carry the exchange's `order_id`, to track order state.

## Client to server

| type | fields | notes |
|---|---|---|
| `hello` | `name`: string matching `[A-Za-z0-9_-]{1,32}`; `token`: string (optional, max 128) | `token` is required if the server was started with one |
| `new_order` | `client_order_id`: int 0 to 2^53-1; `side`: `"buy"` or `"sell"`; `order_type`: `"limit"` or `"market"`; `quantity`: int 1 to 1,000,000; `price`: int 1 to 10^9 | `price` is required for limit orders and must be absent (or `null`) for market orders |
| `cancel` | `client_order_id`: int 0 to 2^53-1 | cancels one of your resting orders |
| `cancel_all` | | cancels all your resting orders; if you have none, there is no reply |

`client_order_id` is chosen by the bot and must be unique among **that bot's live orders**.
It can be reused once the earlier order is fully filled or cancelled.

## Server to client

| type | fields | when |
|---|---|---|
| `welcome` | `name`, `position_limit`, `max_open_orders`, `reference_price`, `price_band` (int or `null`), `last_trade` (int or `null`), `session_open` (bool), `position`, `cash` | after a successful `hello` |
| `ack` | `client_order_id`, `order_id` | the order entered the matching engine |
| `reject` | `reason`, `detail`, `client_order_id` (int or `null`) | request refused; nothing changed |
| `fill` | `client_order_id`, `order_id`, `side`, `price`, `quantity`, `remaining`, `position`, `cash` | your order traded; `remaining` is what is left of the order, `position`/`cash` are your account after this trade |
| `cancelled` | `client_order_id`, `order_id`, `remaining`, `reason` (`user`, `unfilled`, `self_trade`) | your order, or its unfilled rest, is gone |
| `book` | `seq`, `bid_price`, `bid_quantity`, `ask_price`, `ask_quantity` | top of book changed (prices are `null` when that side is empty) |
| `trade` | `seq`, `price`, `quantity`, `aggressor` (`buy`/`sell`) | a trade printed; `aggressor` is the incoming order's side |
| `session` | `open` (bool) | trading opened or closed; closing cancels all resting orders |
| `error` | `reason`, `detail` | fatal; the server closes the connection |

`seq` is a single counter shared by `book` and `trade`; the exchange increments it by 1 per
market data event, so a bot can put market data in order. The `book` snapshot sent after
`welcome` carries the current `seq` without incrementing it.

**Book updates are conflated.** If a client has a `book` update waiting to be sent and a
newer one arrives, the newer one replaces it: only the latest top of book is delivered. A
client that falls behind therefore sees **gaps in `seq`** where `book` updates were
skipped. Only *consecutive* book updates conflate: trading interleaves `trade` and `book`
messages, and each of those takes its own slot. `trade`, `ack`, `fill`, `cancelled` and `reject` are never skipped, so a gap is
always one or more superseded `book` updates.

### Price band and mark price

The **mark** values every position (`pnl = cash + position × mark`). While trading it is
the **last trade price** (the `reference_price` before the first trade). At session close
it is frozen at the **volume-weighted average price of the last 200 units traded in that
session** (the live mark if the session had no trades). Quotes never
move the mark: placing and cancelling orders is free, so a mark built from the book could
be steered by one bot without ever trading.

A limit order must be priced within `price_band` ticks (default 1,000, i.e. $10) of the
current mark, or it is rejected with `invalid_price`.

### Reject and error reasons

| reason | meaning |
|---|---|
| `invalid_message` | schema violation; `detail` names the field |
| `not_authenticated` | first message was not `hello`, or none arrived in time (error) |
| `already_authenticated` | a second `hello` on a live connection |
| `name_in_use` | another connection is logged in as that name (error) |
| `bad_token` | missing or wrong token, or (with a roster) a name not on it (error) |
| `session_closed` | orders are not accepted while the session is closed |
| `duplicate_client_order_id` | that id is already used by one of your live orders |
| `unknown_order` | cancel for an id that is not live |
| `position_limit` | if all your resting orders on that side plus this one filled, \|position\| would exceed the limit |
| `max_open_orders` | too many resting orders |
| `slow_consumer` | reserved: a client that stops reading until its outbound queue fills is disconnected *without* an `error` frame (it is not reading, so it could not receive one), and its orders are cancelled immediately |
| `invalid_price` | limit price more than `price_band` ticks away from the current mark (see "Price band and mark price" above) |
| `invalid_quantity` | engine-level value check; unreachable in practice because schema validation rejects these values first |
| `server_full` | too many connections, evicted while waiting to send `hello`, or no more accounts can be created (error) |

## Example

```json
-> {"type":"hello","name":"mm_1"}
<- {"type":"welcome","name":"mm_1","position_limit":100,"max_open_orders":50,"reference_price":10000,"price_band":1000,"last_trade":null,"session_open":true,"position":0,"cash":0}
<- {"type":"book","seq":0,"bid_price":null,"bid_quantity":0,"ask_price":null,"ask_quantity":0}
-> {"type":"new_order","client_order_id":1,"side":"buy","order_type":"limit","price":9999,"quantity":10}
<- {"type":"ack","client_order_id":1,"order_id":1}
<- {"type":"book","seq":1,"bid_price":9999,"bid_quantity":10,"ask_price":null,"ask_quantity":0}
```
