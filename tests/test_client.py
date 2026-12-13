"""The client against a mock transport. What is worth testing here is what the
client adds on top of the API: keys it makes itself, retries that are safe, and
errors that carry the server's hint."""

from __future__ import annotations

import json
from typing import Any, Callable

import httpx
import pytest

from orderfill import OrderFill, OrderFillError

RESULT = {"result": {"ok": True, "ticket": "1", "price": 2400.0, "message": "done"}}


def client_for(handler: Callable[[httpx.Request, int], httpx.Response]) -> tuple[OrderFill, list[httpx.Request]]:
    seen: list[httpx.Request] = []

    def respond(request: httpx.Request) -> httpx.Response:
        seen.append(request)
        return handler(request, len(seen))

    http = httpx.AsyncClient(transport=httpx.MockTransport(respond))
    return OrderFill("of_live_deadbeef_secret", base_url="https://stub.local/v1", http=http), seen


def ok(body: Any) -> Callable[[httpx.Request, int], httpx.Response]:
    return lambda _request, _n: httpx.Response(200, json=body)


async def test_orders_go_out_camel_case_with_a_key() -> None:
    client, seen = client_for(ok(RESULT))
    result = await client.account("acc-1").place_order("XAUUSD", "buy", 0.1, stop_loss=2300)
    assert result.ok and result.ticket == "1"
    assert json.loads(seen[0].content) == {"symbol": "XAUUSD", "side": "buy", "volume": 0.1, "kind": "market", "stopLoss": 2300}
    assert seen[0].headers["idempotency-key"]


async def test_stops_in_pips_and_percent_and_closing_by_percent() -> None:
    summary = {"result": {"ok": True, "requested": 0, "closed": 0, "pending": [], "failures": [], "message": "closed 0/0"}}
    client, seen = client_for(lambda r, n: httpx.Response(200, json=summary if n == 4 else RESULT))
    account = client.account("acc-1")
    await account.place_order("XAUUSD", "buy", 0.1, stop_loss_pips=20, take_profit_percent=1)
    await account.modify_position("9", stop_loss_pips=15)
    await account.close_position("9", percent=50)
    await account.close_positions(symbol="XAUUSD", percent=50)
    assert json.loads(seen[0].content)["stopLossPips"] == 20 and json.loads(seen[0].content)["takeProfitPercent"] == 1
    assert json.loads(seen[1].content) == {"stopLossPips": 15}
    assert seen[2].url.params["percent"] == "50"
    assert seen[3].url.params["percent"] == "50"


async def test_every_call_that_changes_the_account_carries_a_key() -> None:
    summary = {"result": {"ok": True, "requested": 0, "closed": 0, "pending": [], "failures": [], "message": "closed 0/0"}}
    client, seen = client_for(lambda r, n: httpx.Response(200, json=summary if n == 4 else RESULT))
    account = client.account("acc-1")
    await account.cancel_order("9")
    await account.modify_position("9", stop_loss=1)
    await account.close_position("9", volume=0.05)
    closed = await account.close_positions(filter="losing")
    assert all("idempotency-key" in r.headers for r in seen)
    assert seen[2].url.params["volume"] == "0.05"
    assert seen[3].url.params["filter"] == "losing"
    assert closed.pending == () and closed.failures == ()


async def test_responses_become_typed_objects_and_unknown_fields_are_ignored() -> None:
    position = {
        "ticket": "1", "symbol": "XAUUSD", "brokerSymbol": "XAUUSDm", "side": "buy", "volume": 0.1,
        "openPrice": 1.0, "currentPrice": 1.0, "stopLoss": None, "takeProfit": None, "profit": 0.0,
        "openedAt": 0, "someFieldFromANewerApi": True,
    }
    client, _ = client_for(ok({"positions": [position]}))
    [got] = await client.account("acc-1").positions()
    assert got.broker_symbol == "XAUUSDm" and got.stop_loss is None


async def test_clearing_an_override_sends_an_explicit_null() -> None:
    client, seen = client_for(ok({"symbol": None}))
    assert await client.account("acc-1").set_symbol_override("XAUUSD", None) is None
    assert json.loads(seen[0].content) == {"brokerSymbol": None}


async def test_not_supported_is_not_retried() -> None:
    client, seen = client_for(
        lambda r, n: httpx.Response(501, json={"error": "not_supported", "message": "no", "details": {"capability": "quotes"}})
    )
    with pytest.raises(OrderFillError) as caught:
        await client.account("acc-1").quote("XAUUSD")
    assert caught.value.code == "not_supported" and len(seen) == 1


async def test_upstream_failure_is_retried_with_the_same_key() -> None:
    client, seen = client_for(
        lambda r, n: httpx.Response(502, json={"error": "upstream_failed", "message": "hiccup"}) if n == 1 else httpx.Response(200, json=RESULT)
    )
    await client.account("acc-1").place_order("XAUUSD", "buy", 0.1)
    assert len(seen) == 2 and seen[0].headers["idempotency-key"] == seen[1].headers["idempotency-key"]


async def test_errors_carry_the_hint() -> None:
    client, _ = client_for(
        lambda r, n: httpx.Response(
            400, json={"error": "bad_request", "message": "NZDCAD is not available", "details": {"hint": "call symbols()"}, "requestId": "r1"}
        )
    )
    with pytest.raises(OrderFillError) as caught:
        await client.account("acc-1").place_order("NZDCAD", "buy", 0.1)
    assert caught.value.hint == "call symbols()" and caught.value.request_id == "r1"


async def test_a_dropped_connection_is_retried_with_the_same_key() -> None:
    # The request may have reached the server before the connection dropped; the retry
    # must carry the same key so the server replays the order instead of placing another.
    def handler(request: httpx.Request, n: int) -> httpx.Response:
        if n == 1:
            raise httpx.ConnectError("connection reset by peer", request=request)
        return httpx.Response(200, json=RESULT)

    client, seen = client_for(handler)
    result = await client.account("acc-1").place_order("EURUSD", "buy", 0.01)
    assert result.ok
    assert len(seen) == 2
    assert seen[0].headers["idempotency-key"] == seen[1].headers["idempotency-key"]


async def test_update_patches_only_what_changes() -> None:
    account = {"id": "acc-1", "platform": "mt5", "login": "1", "server": "S", "transport": "ea", "label": "Prop", "status": "active", "chartSymbol": None}
    client, seen = client_for(ok({"account": account}))
    result = await client.account("acc-1").update(label="Prop", transport="ea")
    assert result.label == "Prop"
    assert seen[0].method == "PATCH" and seen[0].url.path == "/v1/accounts/acc-1"
    assert json.loads(seen[0].content) == {"label": "Prop", "transport": "ea"}


WEBHOOK = {
    "webhook": {
        "enabled": True,
        "url": "https://stub.local/v1/hooks/tv/of_wh_x",
        "settings": {"defaultVolume": None, "maxVolume": 1, "closeOpposite": True, "symbols": {"NAS100USD": "US100"}},
        "messages": {"buy": "buy {{ticker}}", "sell": "sell {{ticker}}", "closeAll": "close_all {{ticker}}"},
        "example": None,
    }
}


async def test_the_webhook_reads_typed_and_settings_send_only_what_changes() -> None:
    client, seen = client_for(ok(WEBHOOK))
    account = client.account("acc-1")
    hook = await account.webhook()
    assert hook.messages is not None and hook.messages.close_all == "close_all {{ticker}}"
    assert hook.settings.max_volume == 1 and hook.settings.symbols == {"NAS100USD": "US100"}
    await account.set_webhook_settings(default_volume=None, symbols={"NAS100USD": "US100"})
    # None clears the lot size, so it is sent; names keep their case; the rest is not sent.
    assert json.loads(seen[1].content) == {"defaultVolume": None, "symbols": {"NAS100USD": "US100"}}
    assert seen[1].method == "PATCH" and seen[1].url.path == "/v1/accounts/acc-1/webhook"


GROUP = {
    "group": {
        "id": "g1",
        "name": "Copy main",
        "kind": "copy",
        "state": "on",
        "url": None,
        "settings": {"defaultVolume": None, "maxVolume": None, "closeOpposite": True, "symbols": {}},
        "master": {"accountId": "m", "name": "Main"},
        "practice": False,
        "copyExisting": False,
        "accounts": [{"accountId": "f", "name": "Prop", "enabled": True, "lots": {"mode": "balance"}, "maxDailyLoss": None, "pausedReason": None}],
        "createdAt": "2026-11-29T00:00:00Z",
    }
}


async def test_groups_make_switch_and_change_master() -> None:
    client, seen = client_for(ok(GROUP))
    group = await client.create_group(name="Copy main", kind="copy", master_account_id="m", account_ids=["f"])
    assert group.master is not None and group.master.name == "Main"
    assert group.accounts[0].lots == {"mode": "balance"}
    await client.set_group_account("g1", "f", enabled=False, max_daily_loss=None)
    await client.set_master("g1", "f2")
    assert json.loads(seen[0].content) == {"name": "Copy main", "kind": "copy", "accountIds": ["f"], "masterAccountId": "m"}
    # None clears the loss limit, so it is sent.
    assert json.loads(seen[1].content) == {"enabled": False, "maxDailyLoss": None}
    assert seen[2].method == "PUT" and seen[2].url.path == "/v1/groups/g1/master"
