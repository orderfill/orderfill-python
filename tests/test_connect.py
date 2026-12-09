"""``client.connect()`` and its feeds against a stand-in OrderFill (spec §10): REST through a mock
transport, the WebSocket through a real local server, so reconnects are real reconnects."""

from __future__ import annotations

import asyncio
import json
import time
from collections.abc import AsyncIterator, Callable
from typing import Any

import httpx
import pytest
from websockets.asyncio.server import ServerConnection, serve

import orderfill._client as client_module
from orderfill import OrderFill, OrderFillError

ID = "7d0c1b2a-0000-4000-8000-000000000000"
ACCOUNT = {"id": ID, "platform": "mt5", "login": "49867700", "server": "S", "transport": "auto", "label": None, "status": "active", "chartSymbol": None}
HEALTHY = {"health": {"connected": True, "tradeAllowed": True, "pingMs": 30, "build": 5000, "state": "READY"}}
OFFLINE = {"health": {"connected": False, "tradeAllowed": False, "pingMs": None, "build": 0, "state": "INITIALIZING"}}
POSITION = {"ticket": "1", "symbol": "EURUSD", "brokerSymbol": "EURUSD", "side": "buy", "volume": 0.1, "openPrice": 1.0, "currentPrice": 1.0,
            "stopLoss": None, "takeProfit": None, "profit": 0.0, "swap": 0.0, "openedAt": 0}


class StandIn:
    def __init__(self) -> None:
        self.created = False
        self.health: list[httpx.Response] = []
        self.sockets: list[ServerConnection] = []
        self.connections = 0
        self.frames: list[dict[str, Any]] = []
        self.positions = [POSITION]
        self.url = ""
        self.mute: set[str] = set()  # methods the stand-in never answers
        self.drop_on_order = False  # close the socket on the next order, unanswered
        self.ws_orders: list[dict[str, Any]] = []
        self.rest_orders: list[httpx.Request] = []

    def rest(self, request: httpx.Request) -> httpx.Response:
        path = request.url.path
        if request.method == "POST" and path == "/v1/accounts":
            again, self.created = self.created, True
            return httpx.Response(200 if again else 201, json={"account": ACCOUNT, "notice": None, "created": not again})
        if request.method == "POST" and path == f"/v1/accounts/{ID}/orders":
            self.rest_orders.append(request)
            return httpx.Response(200, json={"result": {"ok": True, "ticket": "rest-1", "price": 1.1, "message": "done"}})
        if path == f"/v1/accounts/{ID}/health":
            return self.health.pop(0) if self.health else httpx.Response(200, json=HEALTHY)
        if request.method == "GET" and path == f"/v1/accounts/{ID}":
            # After the login the broker's name is known (an empty label is filled from it).
            return httpx.Response(200, json={"account": {**ACCOUNT, "label": "JOHN DOE"}})
        if path == f"/v1/accounts/{ID}/executions":
            return httpx.Response(200, json={"executions": []})
        return httpx.Response(404, json={"error": "not_found", "message": "no"})

    async def ws(self, socket: ServerConnection) -> None:
        self.connections += 1
        self.sockets.append(socket)
        await socket.send(json.dumps({"jsonrpc": "2.0", "method": "connection.ready", "params": {"canTrade": True}}))
        try:
            async for raw in socket:
                frame = json.loads(raw)
                if frame.get("method") == "auth":
                    # The token comes first, in a message, never in the URL.
                    assert frame["params"]["token"]
                    assert "token" not in (socket.request.path if socket.request else "")
                    continue
                self.frames.append(frame)
                if frame["method"] in self.mute:
                    continue
                if frame["method"] == "orders.place":
                    self.ws_orders.append(frame["params"])
                    if self.drop_on_order:
                        self.drop_on_order = False
                        await socket.close()
                        continue
                    timings = {"totalMs": 9, "platformMs": 1, "engineMs": 2, "brokerMs": 6}
                    result = {"ok": True, "ticket": "ws-1", "price": 1.1, "message": "done", "timings": timings}
                    await socket.send(json.dumps({"jsonrpc": "2.0", "id": frame["id"], "result": {"result": result}}))
                    continue
                if frame["method"] != "subscribe":
                    await socket.send(json.dumps({"jsonrpc": "2.0", "id": frame["id"], "result": {"ok": True}}))
                    continue
                stream, params = frame["params"]["stream"], frame["params"].get("params") or {}
                sub = f"{ID}:{stream}:{params['symbol']}" if "symbol" in params else f"{ID}:{stream}"
                await socket.send(json.dumps({"jsonrpc": "2.0", "id": frame["id"], "result": {"subscription": sub, "alreadySubscribed": False}}))
                if stream == "positions":  # the current state on every subscribe (spec §10.2)
                    await socket.send(json.dumps({"jsonrpc": "2.0", "method": "stream.data", "params": {"subscription": sub, "accountId": ID, "stream": stream, "items": self.positions}}))
        finally:
            self.sockets.remove(socket)

    async def tick(self, bid: float) -> None:
        item = {"symbol": "EURUSD", "brokerSymbol": "EURUSD", "bid": bid, "ask": bid + 0.0002, "time": int(time.time() * 1000)}
        for socket in list(self.sockets):
            await socket.send(json.dumps({"jsonrpc": "2.0", "method": "stream.data", "params": {"subscription": f"{ID}:ticks:EURUSD", "accountId": ID, "stream": "ticks", "items": [item]}}))

    def subscribes(self, stream: str) -> int:
        return sum(1 for f in self.frames if f["method"] == "subscribe" and f["params"]["stream"] == stream)


@pytest.fixture
async def server() -> AsyncIterator[StandIn]:
    stand_in = StandIn()
    async with serve(stand_in.ws, "127.0.0.1", 0) as listening:
        stand_in.url = f"ws://127.0.0.1:{listening.sockets[0].getsockname()[1]}/v1/ws"
        yield stand_in


@pytest.fixture(autouse=True)
def fast_polling(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(client_module, "_POLL_S", 0.01)


def make(server: StandIn, **options: Any) -> OrderFill:
    http = httpx.AsyncClient(transport=httpx.MockTransport(server.rest))
    return OrderFill("t", base_url="http://stand-in/v1", http=http, stream_url=server.url, **options)


async def until(check: Callable[[], bool], seconds: float = 3.0) -> None:
    deadline = time.monotonic() + seconds
    while not check():
        assert time.monotonic() < deadline, "timed out waiting"
        await asyncio.sleep(0.01)


async def test_connect_twice_is_the_same_account_and_waits_until_it_can_trade(server: StandIn) -> None:
    client = make(server)
    offline = httpx.Response(200, json=OFFLINE)
    server.health = [offline, offline]
    first = await client.connect(login="49867700", password="pw", server="S")
    assert first.created and first.state == "ready"
    assert server.health == []  # it asked until connected
    again = await client.connect(login="49867700", password="pw", server="S")
    assert again.id == first.id and not again.created
    assert again.account.login == "49867700"
    await client.close()


async def test_connect_hands_back_the_account_as_it_is_after_the_login(server: StandIn) -> None:
    client = make(server)
    account = await client.connect(login="49867700", password="pw", server="S")
    assert account.account.label == "JOHN DOE"
    later = await client.connect(login="49867700", password="pw", server="S", wait=False)
    assert later.account.label is None  # no wait, no login yet: as saved
    await client.close()


async def test_a_login_the_broker_refuses_fails_at_once(server: StandIn) -> None:
    client = make(server, max_retries=0)
    server.health = [httpx.Response(409, json={"error": "login_failed", "message": "Invalid account"})]
    with pytest.raises(OrderFillError) as error:
        await client.connect(login="1", password="bad", server="S")
    assert error.value.code == "login_failed"
    await client.close()


async def test_connect_times_out_while_the_account_stays_offline(server: StandIn) -> None:
    client = make(server)
    server.health = [httpx.Response(200, json=OFFLINE)] * 1000
    with pytest.raises(OrderFillError) as error:
        await client.connect(login="1", password="pw", server="S", timeout_ms=100)
    assert error.value.code == "timeout" and error.value.retryable
    await client.close()


async def test_ticks_read_with_async_for_and_with_on(server: StandIn) -> None:
    client = make(server)
    account = await client.connect(login="49867700", password="pw", server="S")
    feed = account.ticks("EURUSD", latest=False)
    heard: list[float] = []
    feed.on(lambda t: heard.append(t.bid))
    await feed.ready
    await server.tick(1.1)
    await server.tick(1.2)
    seen: list[float] = []
    async for tick in feed:
        seen.append(tick.bid)
        if len(seen) == 2:
            break
    await feed.stop()
    assert seen == [1.1, 1.2] and heard == [1.1, 1.2] and feed.ended
    await client.close()


async def test_a_dropped_connection_reconnects_resubscribes_and_sends_positions_again(server: StandIn) -> None:
    client = make(server)
    account = await client.connect(login="49867700", password="pw", server="S")
    states: list[str] = []
    account.on("state", states.append)
    sets: list[Any] = []
    account.stream("positions").on(sets.append)
    ticks: list[float] = []
    account.ticks("EURUSD").on(lambda t: ticks.append(t.bid))
    await until(lambda: len(sets) == 1)

    server.positions = [{**POSITION, "ticket": "2", "side": "sell"}]  # changed while down
    for socket in list(server.sockets):
        await socket.close()
    await until(lambda: len(sets) == 2 and server.subscribes("ticks") == 2)
    assert sets[1][0].ticket == "2"
    await server.tick(1.3)
    await until(lambda: 1.3 in ticks)
    assert states == ["reconnecting", "ready"]
    await client.close()


async def test_close_while_waiting_to_reconnect_opens_no_new_socket(server: StandIn) -> None:
    client = make(server)
    account = await client.connect(login="49867700", password="pw", server="S")
    await account.ticks("EURUSD").ready
    before = server.connections
    for socket in list(server.sockets):
        await socket.close()
    await client.close()
    await asyncio.sleep(0.7)  # past the first reconnect wait
    assert server.connections == before


async def test_a_silent_tick_feed_is_resubscribed(server: StandIn) -> None:
    client = make(server, stale_after_ms=100)
    account = await client.connect(login="49867700", password="pw", server="S")
    feed = account.ticks("EURUSD")
    states: list[str] = []
    feed.on("state", states.append)
    await feed.ready
    await until(lambda: any(f["method"] == "unsubscribe" for f in server.frames))
    await until(lambda: server.subscribes("ticks") >= 2)
    assert states[0] == "stale"
    await server.tick(1.4)
    await until(lambda: "live" in states)
    await client.close()


async def test_a_listener_that_raises_does_not_break_the_feed(server: StandIn) -> None:
    client = make(server)
    account = await client.connect(login="49867700", password="pw", server="S")
    feed = account.ticks("EURUSD", latest=False)
    errors: list[BaseException] = []
    got: list[float] = []

    def bad(_tick: Any) -> None:
        raise ValueError("boom")

    feed.on(bad).on(lambda t: got.append(t.bid)).on("error", errors.append)
    await feed.ready
    await server.tick(1.5)
    await until(lambda: got == [1.5])
    assert isinstance(errors[0], ValueError)
    await client.close()


async def test_a_socket_call_with_no_answer_times_out(server: StandIn) -> None:
    client = make(server, timeout_ms=100)
    account = await client.connect(login="49867700", password="pw", server="S")
    await account.ticks("EURUSD").ready
    server.mute.add("hold")
    with pytest.raises(OrderFillError) as error:
        await client._socket().call("hold", {})
    assert error.value.code == "timeout"
    await client.close()


async def test_using_a_closed_client_fails_with_closed(server: StandIn) -> None:
    client = make(server)
    account = await client.connect(login="49867700", password="pw", server="S")
    await client.close()
    with pytest.raises(OrderFillError) as error:
        account.ticks("EURUSD")
    assert error.value.code == "closed" and not error.value.retryable


async def test_watching_the_same_key_twice_shares_one_subscription(server: StandIn) -> None:
    from orderfill import OrderFillStream

    stream = OrderFillStream("t", url=server.url)
    first: list[Any] = []
    second: list[Any] = []
    stop_first = await stream.watch(ID, "ticks", first.append, symbol="EURUSD")
    stop_second = await stream.watch(ID, "ticks", second.append, symbol="EURUSD")
    assert server.subscribes("ticks") == 1
    await stop_first()  # only its own watcher goes
    await server.tick(1.6)
    await until(lambda: len(second) == 1)
    assert first == [] and not any(f["method"] == "unsubscribe" for f in server.frames)
    await stop_second()
    assert any(f["method"] == "unsubscribe" for f in server.frames)
    await stream.close()


async def test_an_order_goes_over_the_open_socket_and_over_rest_when_the_client_says_so(server: StandIn) -> None:
    client = make(server)
    account = await client.connect(login="49867700", password="pw", server="S")
    await until(lambda: client._stream is not None and client._stream.is_open)  # connect() opened it
    order = await account.place_order("EURUSD", "buy", 0.01)
    assert order.ticket == "ws-1" and order.timings is not None and order.timings.broker_ms == 6
    assert server.rest_orders == [] and isinstance(server.ws_orders[0]["idempotencyKey"], str)
    assert server.ws_orders[0]["accountId"] == ID and server.ws_orders[0]["symbol"] == "EURUSD"
    await client.close()

    plain = make(server, transport="rest")
    rest = await plain.connect(login="49867700", password="pw", server="S")
    result = await rest.place_order("EURUSD", "buy", 0.01)
    assert result.ticket == "rest-1" and result.timings is None  # an older server sends no timings
    assert len(server.ws_orders) == 1 and plain._stream is None
    await plain.close()


async def test_a_socket_that_dies_mid_order_is_retried_over_rest_with_the_same_key(server: StandIn) -> None:
    client = make(server)
    account = await client.connect(login="49867700", password="pw", server="S")
    await until(lambda: client._stream is not None and client._stream.is_open)
    server.drop_on_order = True
    order = await account.place_order("EURUSD", "buy", 0.01)
    assert order.ticket == "rest-1"
    assert len(server.ws_orders) == 1 and len(server.rest_orders) == 1
    assert server.rest_orders[0].headers["idempotency-key"] == server.ws_orders[0]["idempotencyKey"]
    await client.close()
