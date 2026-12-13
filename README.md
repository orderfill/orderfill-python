# orderfill

Trade your own MetaTrader account from anywhere, using canonical symbol names.

```python
import asyncio, os
from orderfill import OrderFill

async def main():
    client = OrderFill(token=os.environ["ORDERFILL_API_KEY"])
    account = await client.connect(login="12345678", password="...", server="Exness-MT5Trial9")
    order = await account.place_order("XAUUSD", "buy", 0.1)
    async for tick in account.ticks("EURUSD"):
        print(tick.bid, tick.ask)
        if tick.bid > 1.2:
            break
    await account.close_position(order.ticket)
    await client.close()

asyncio.run(main())
```

`connect` adds the account (the same login again is the same account), then waits until it
can trade, which takes 20-40 seconds on a cold start. A login the broker refuses raises
`OrderFillError` with code `login_failed` at once; running out of time (`timeout_ms`, default
120 000) raises `timeout`. `wait=False` returns without waiting.

The returned `ConnectedAccount` has every account method below, plus `account`, `notice`
(check it: a value means the account was saved but cannot connect yet), `created`, `state`,
`on("state", cb)` and live feeds:

```python
feed = account.ticks("XAUUSD")                  # or account.stream("positions" | "orders" | "executions" | "account")
feed.on(lambda tick: print(tick.bid))           # a callback, sync or async,
async for tick in feed: ...                     # or async for, or both
await feed.stop()                               # break does not stop a feed: stop it (or `async with feed:`)
```

Ticks, fills and balances arrive one item at a time (a busy reader keeps only the newest tick;
`latest=False` keeps every one, up to 1 000); positions and orders arrive as the whole open
set on each change, and again, current, after every reconnect. One WebSocket serves every feed
of the client, reconnects by itself (capped, jittered backoff), resubscribes everything, and is
closed by `await client.close()`. A feed ends on `stop()` or when the account is removed or its
login refused. `OrderFill(..., stale_after_ms=60_000)` resubscribes a tick feed that goes silent
while its account is ready; `stream_url=` points the socket elsewhere.

Errors are `OrderFillError`, with `.code`, `.hint`, `.retryable`. Besides the API's codes, `timeout`
(retryable) and `closed` (the client was closed) come from the SDK.

That last call is the point of this library. `XAUUSD` does not exist on Exness; their
symbol is `XAUUSDm`. Other brokers add `.p`, `.raw` or a prefix. You write `XAUUSD` and
OrderFill translates it against the symbols your account actually has, which is the
only list that is ever complete: availability differs between two accounts on the
*same* server, because it depends on the account's group.

```sh
pip install orderfill
```

Python 3.10+. Async throughout, on `httpx` and `websockets`. Fully typed.

## Things worth knowing

**Every call that changes the account carries an idempotency key.** The client makes one
if you do not. If a connection drops and it retries, the same key returns the first result
rather than acting twice. Pass your own stable `idempotency_key=` if you retry across
process restarts.

**Retries are only where they help.** Rate limits and server errors are retried with
backoff, honouring `Retry-After`. Refusals are not: the answer would not change.

**Errors carry a hint.** `OrderFillError.hint` says what to do. When a symbol is refused,
it names the call that lists the valid ones.

**Check `notice` when connecting an account.** A value means the account was saved but
cannot connect yet. Show it to your user.

**`ok=False` on an order result is the broker declining**, with its reason in `message`.
It is an answer, not an exception.

**The first call against an account takes 20–40 seconds** while its terminal starts.
The client's timeout allows for it.

## Advanced

Everything above is built from these. `client.account(account_id)` gives the same account
methods for an id you already know, without adding or waiting; `client.add_account(...)` saves
an account without waiting and returns `{account, notice, created}`.

### Orders over the live socket

Once `client.connect()` has opened the socket, a connected account sends its orders and
closes over it, which saves a round trip. If the socket is down or drops mid-call, the
same call goes over REST with the same idempotency key, so it is never placed twice. Pass
`transport="rest"` to `OrderFill(...)` to keep orders on REST. Reads always use REST.

### Watching an account directly

```python
from orderfill import OrderFillStream

stream = OrderFillStream(token=os.environ["ORDERFILL_API_KEY"])
stop = await stream.watch(account.id, "ticks", lambda quotes: print(quotes[0].bid), symbol="XAUUSD")
```

Streams: `positions`, `orders`, `executions`, `account`, and `ticks` (needs `symbol`).
Updates arrive as typed objects. Use this instead of polling: every poll is a round trip
and counts against your read limit, and a stream only speaks when something changed.

It reconnects with capped, jittered backoff and re-subscribes to everything it was
watching (a resubscribe that fails is retried; only a final error such as `not_found` ends the
watch). A rejected token is the one thing it does not retry; `await stream.open()` tries again.
A socket silent for 60 s is closed and reopened, and calls over it fail with `timeout`.
Watching one key twice shares one subscription. Use `await stream.close()` when done.

## Reference

Every method is an operation in the OrderFill API contract, under the same name as in
every official SDK, in Python's case.

**Brokers** (no key needed): `client.brokers.list(query)`, `.servers(slug)`, `.resolve(server)`.

**Accounts**

| Call | What it does |
|---|---|
| `client.connect(login=, password=, server=, platform="mt5", ...)` | Add an account and wait until it can trade; returns a `ConnectedAccount`. |
| `client.add_account(login=, password=, server=, ...)` | Add an account without waiting: `{account, notice, created}`. |
| `client.accounts()` | Accounts this key can act on. |
| `account.get()` / `account.disconnect()` | One account; remove it. |
| `account.capabilities()` | What its platform supports. Never connects the account. |
| `account.summary()` / `account.info()` | Balance, positions and orders; or just balance. |

`account` is what `connect` returned, or `client.account(account_id)`.

**Reading**

| Call | What it does |
|---|---|
| `account.positions()` / `account.orders()` | Open positions; working orders. |
| `account.executions(from_=, to=)` | Fills with commission, swap and fee; the last 24 hours by default. |
| `account.quote(symbol)` | Latest bid and ask. |
| `account.candles(symbol, timeframe, count=)` | The latest N candles, newest last; or `from_=`/`to=` for a range. Up to 5,000. |
| `account.margin_for(symbol, side, volume, price=)` | Margin an order would need. Needs only `read`. |
| `account.profit_for(symbol, side, volume, open=, close=)` | Profit between two prices: size a stop from a risk amount. Needs only `read`. |
| `account.order_history(from_=, to=)` | Finished orders (filled, cancelled, rejected, expired), newest last. |
| `account.health(wake=True)` | Connected to the broker and allowed to trade right now. `wake=False` answers without logging in. |
| `account.instruments()` | Digits, volume limits, and whether each symbol is tradable. |

**Symbols**: `account.symbols(q=, all=)`, `account.resolve_symbol(name)`,
`account.set_symbol_override(name, broker_symbol_or_None)`.

**Trading**: each takes `idempotency_key=`.

| Call | What it does |
|---|---|
| `account.place_order(symbol, side, volume, kind=, price=, stop_loss=, take_profit=, comment=, magic=)` | Market, limit or stop. |
| `account.check_order(...)` | What the broker would say, margin included. Needs only `read`. |
| `account.cancel_order(ticket)` | Cancel a working order. |
| `account.modify_position(ticket, stop_loss=, take_profit=)` | Move stops (price, `_pips` or `_percent`). |
| `account.close_position(ticket, volume=, percent=)` | Close all or part of a position. |
| `account.close_positions(symbol=, filter=, percent=)` | Bulk close; `filter` is `"profitable"` or `"losing"`. |
| `account.close_all` / `close_profitable` / `close_losing(symbol)` | The same, by filter. |
| `account.set_symbol_map({"XAUUSD": ["XAUUSDm", "GOLD"]})` | Your broker's spellings, tried in order. Also accepted by `connect()` and `add_account()` as `symbol_map=`. |
| `account.modify_order(ticket, price=, stop_loss=, take_profit=)` | Move a pending order. Anything left out is kept. |

A stop can be a price (`stop_loss`), a distance in pips (`stop_loss_pips`) or a percent of the entry price (`stop_loss_percent`); the same for `take_profit`. Give each stop one way only. A close can be by lots or by percent, not both.

```python
await account.place_order("XAUUSD", "buy", 0.1, stop_loss_pips=20, take_profit_percent=1)
await account.close_position(ticket, percent=50)  # half, rounded down to the lot step
```

**Team**: `client.team.get()`, `.mine()`, `.invite(email, role)`, `.revoke_invite(id)`,
`.accept(token)`, `.set_role(user_id, role)`, `.remove(user_id)`, `.invoices()`.
`client.keys.create/list/revoke` need a signed-in session: a key cannot manage keys.

## Examples

`examples/` has short programs: `first_order.py`, `close_the_losers.py`,
`watch_gold.py`, `every_symbol.py`.


## Install

```sh
pip install orderfill
```

## Help

Docs: <https://docs.orderfill.trade>. Questions and problems: <support@orderfill.trade>.

## Licence

[PolyForm Shield 1.0.0](LICENSE). Use it in your own bots and products, including paid ones.
You may not use it to build or run something that competes with OrderFill.
