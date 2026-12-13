"""The OrderFill client. Async, typed, two dependencies.

The feature this library exists for is one line::

    await client.account(account_id).place_order("XAUUSD", "buy", 0.1)

That works on Exness (where the symbol is XAUUSDm), on Deriv, and on a broker
neither of us has heard of, because the translation happens server-side against
the symbol list your account actually has. You never write a suffix.
"""

from __future__ import annotations

import asyncio
import random
import uuid
from collections.abc import Sequence
from datetime import datetime
from types import EllipsisType
from typing import TYPE_CHECKING, Any, Literal, TypeVar
from urllib.parse import quote as escape

import httpx

from ._stream import OrderFillStream
from ._errors import OrderFillError
from ._types import (
    Account,
    AccountSnapshot,
    AccountSummary,
    ApiKey,
    Broker,
    BrokerMatch,
    BrokerServer,
    Candle,
    Capabilities,
    CloseFilter,
    CloseSummary,
    ConnectResult,
    Execution,
    Health,
    HistoricalOrder,
    Instrument,
    Invoice,
    KeyScope,
    MarginEstimate,
    MintedKey,
    Order,
    OrderCheck,
    OrderKind,
    OrderResult,
    OrgRole,
    Platform,
    Position,
    ProfitEstimate,
    Quote,
    ResolvedSymbol,
    Side,
    SymbolList,
    Team,
    TeamMembership,
    Timeframe,
    Copy,
    CopyEvent,
    Group,
    Webhook,
    WebhookDelivery,
    Transport,
    decode,
    decode_all,
    to_wire,
)

if TYPE_CHECKING:
    from ._connected import ConnectedAccount

DEFAULT_BASE_URL = "https://api.orderfill.trade/v1"
#: Seconds between health checks while connect() waits for the account to log in.
_POLL_S = 2.0

T = TypeVar("T")
Instant = int | str | datetime


def _instant(value: Instant | None) -> str | None:
    """Query strings take Unix milliseconds or ISO 8601; a datetime becomes the latter."""
    if value is None:
        return None
    return value.isoformat() if isinstance(value, datetime) else str(value)


def _backoff(attempt: int) -> float:
    """Full jitter from 250 ms, so retries from many clients spread out instead of synchronising."""
    return min(8.0, random.random() * 0.25 * float(2**attempt))


def _key(given: str | None) -> str:
    return given if given is not None else str(uuid.uuid4())


class OrderFill:
    """A client for one credential: an API key (``of_live_…``) or a signed-in session token.

    Use it as an async context manager, or call :meth:`aclose` when you are done::

        async with OrderFill(token=os.environ["ORDERFILL_API_KEY"]) as client:
            accounts = await client.accounts()
    """

    def __init__(
        self,
        token: str,
        *,
        base_url: str = DEFAULT_BASE_URL,
        max_retries: int = 2,
        http: httpx.AsyncClient | None = None,
        stream_url: str | None = None,
        stale_after_ms: int = 60_000,
        timeout_ms: int = 60_000,
        transport: Literal["auto", "rest"] = "auto",
    ) -> None:
        """``stream_url`` overrides the socket address (default: ``base_url`` with ``http``→``ws`` + ``/ws``).
        ``stale_after_ms`` is how long a tick feed may stay silent while its account is ready before it is
        resubscribed. ``timeout_ms`` bounds a call over the socket. ``transport="rest"`` keeps
        a connected account's orders off the socket (default ``"auto"``: the open socket, REST as the fallback)."""
        self._transport = transport
        self._token = token
        self._stream_url = stream_url
        self._stale_after_ms = stale_after_ms
        self._timeout_ms = timeout_ms
        self._stream: OrderFillStream | None = None
        self._connected: set[ConnectedAccount] = set()
        self._closed = False
        self._base_url = base_url.rstrip("/")
        self._max_retries = max_retries
        self._http = http or httpx.AsyncClient(timeout=httpx.Timeout(90.0, connect=10.0))
        self.brokers = _Brokers(self)
        self.team = _Team(self)
        self.keys = _Keys(self)

    async def __aenter__(self) -> OrderFill:
        return self

    async def __aexit__(self, *_: object) -> None:
        await self.aclose()

    async def aclose(self) -> None:
        await self.close()

    def _socket(self) -> OrderFillStream:
        """The client's one WebSocket, made by the first feed."""
        if self._closed:
            raise OrderFillError("closed", "The client was closed", 0)
        if self._stream is None:
            url = self._stream_url or f"{self._base_url.replace('http', 'ws', 1)}/ws"
            self._stream = OrderFillStream(
                self._token,
                url=url,
                call_timeout=self._timeout_ms / 1000,
                on_status=self._socket_status,
                on_account_state=self._engine_state,
            )
        return self._stream

    def _socket_status(self, status: dict[str, Any]) -> None:
        if status["state"] in ("ready", "closed"):
            for account in list(self._connected):
                account._socket_state(status["state"] == "ready")

    def _engine_state(self, account_id: str, state: str) -> None:
        for account in list(self._connected):
            if account.id == account_id:
                account._set_engine_state(state)

    async def close(self) -> None:
        """Stop every feed, close the socket, cancel any pending reconnect, and close the HTTP client."""
        self._closed = True
        await asyncio.gather(*(account.close() for account in list(self._connected)))
        if self._stream is not None:
            await self._stream.close()
            self._stream = None
        await self._http.aclose()

    async def _request(
        self,
        method: str,
        path: str,
        *,
        body: Any = None,
        query: dict[str, str | None] | None = None,
        idempotency_key: str | None = None,
        wire_body: dict[str, Any] | None = None,
    ) -> Any:
        headers = {"authorization": f"Bearer {self._token}", "accept": "application/json"}
        if idempotency_key is not None:
            headers["idempotency-key"] = idempotency_key
        params = {k: v for k, v in (query or {}).items() if v is not None and v != ""}

        error: OrderFillError | None = None
        wait: float | None = None
        for attempt in range(self._max_retries + 1):
            if attempt > 0:
                # The server's Retry-After beats our own guess when it gives one.
                await asyncio.sleep(wait if wait is not None else _backoff(attempt))
            try:
                response = await self._http.request(
                    method,
                    f"{self._base_url}{path}",
                    headers=headers,
                    params=params,
                    # wire_body is sent as given, for the one call where null means something.
                    json=wire_body if wire_body is not None else (to_wire(body) if body is not None else None),
                )
            except httpx.HTTPError as cause:
                error = OrderFillError("network", f"Could not reach OrderFill: {cause}", 0)
                continue

            if response.is_success:
                return response.json()

            try:
                payload = response.json()
            except ValueError:
                payload = {}
            retry_after = response.headers.get("retry-after")
            wait = float(retry_after) if retry_after and retry_after.replace(".", "", 1).isdigit() else None
            error = OrderFillError(
                code=payload.get("error", "internal"),
                message=payload.get("message", f"HTTP {response.status_code}"),
                status=response.status_code,
                details=payload.get("details"),
                request_id=payload.get("requestId") or response.headers.get("x-request-id"),
            )
            if not error.retryable:
                raise error
        assert error is not None
        raise error

    # ── accounts ────────────────────────────────────────────────────────────

    async def add_account(
        self,
        *,
        login: str,
        password: str,
        server: str,
        platform: Platform = "mt5",
        transport: Transport | None = None,
        label: str | None = None,
        broker_slug: str | None = None,
        broker_name: str | None = None,
        chart_symbol: str | None = None,
        symbol_map: dict[str, list[str]] | None = None,
    ) -> ConnectResult:
        """Save a trading account without waiting for it to log in (spec §3.2).

        The same login and server again returns the existing account (``created=False``).
        ``server`` must be MetaTrader's exact spelling. Check ``notice`` on the
        result: a value means the account was saved but cannot connect yet, and
        whoever is using your code needs to be told. ``symbol_map`` gives this
        broker's spellings for canonical names, tried in order:
        ``{"XAUUSD": ["XAUUSDm", "GOLD"]}``.
        """
        body = {
            "platform": platform,
            "login": login,
            "password": password,
            "server": server,
            "transport": transport,
            "label": label,
            "broker_slug": broker_slug,
            "broker_name": broker_name,
            "chart_symbol": chart_symbol,
        }
        wire = to_wire(body)
        if symbol_map is not None:
            # Keys are symbol names, not field names: sent as they are, never re-cased.
            wire["symbolMap"] = symbol_map
        return decode(ConnectResult, await self._request("POST", "/accounts", wire_body=wire))

    async def connect(
        self,
        *,
        login: str,
        password: str,
        server: str,
        platform: Platform = "mt5",
        transport: Transport | None = None,
        label: str | None = None,
        broker_slug: str | None = None,
        broker_name: str | None = None,
        chart_symbol: str | None = None,
        symbol_map: dict[str, list[str]] | None = None,
        wait: bool = True,
        timeout_ms: int = 120_000,
    ) -> ConnectedAccount:
        """Add the account and wait until it can trade (spec §10.1)::

            account = await client.connect(login="123", password="...", server="Broker-Live")

        The same login again is the same account: nothing is duplicated, and a changed
        password is saved. Waits until the broker has logged the account in (a cold start
        takes ~20-40 s), fails at once with ``login_failed`` if the broker refuses it, and
        with ``timeout`` past ``timeout_ms``. ``wait=False`` returns as soon as it is added.
        """
        from ._connected import ConnectedAccount

        added = await self.add_account(
            login=login,
            password=password,
            server=server,
            platform=platform,
            transport=transport,
            label=label,
            broker_slug=broker_slug,
            broker_name=broker_name,
            chart_symbol=chart_symbol,
            symbol_map=symbol_map,
        )
        account = ConnectedAccount(self, added.account, added.notice, added.created)
        self._connected.add(account)
        if self._transport != "rest":
            # Opened now so the first order finds it up; a failure just means REST until it is.
            asyncio.ensure_future(self._socket().open()).add_done_callback(lambda t: t.cancelled() or t.exception())
        if not wait:
            return account

        loop = asyncio.get_running_loop()
        deadline = loop.time() + timeout_ms / 1000
        # The last thing the platform said while we waited, for the timeout's message.
        last_said: str | None = None
        while True:
            try:
                if (await account.health()).connected:
                    break
            except OrderFillError as error:
                # Worth waiting for: a session opening elsewhere, a retryable hiccup, or a
                # server the platform says it is still searching for. A server it could not
                # find, or one added under the wrong platform, will not get better by
                # waiting: say so now.
                searching = error.code == "server_unknown" and isinstance(error.details, dict) and error.details.get("searching") is True
                if not (error.retryable or error.code == "conflict" or searching):
                    self._connected.discard(account)
                    raise
                last_said = error.message
            if loop.time() >= deadline:
                self._connected.discard(account)
                raise OrderFillError(
                    "timeout",
                    f"{login} on {server} did not connect within {round(timeout_ms / 1000)} s",
                    0,
                    {
                        "accountId": account.id,
                        "hint": last_said or "The account did not report as connected in time. Check its status in the dashboard.",
                    },
                )
            await asyncio.sleep(min(_POLL_S, max(0.0, deadline - loop.time())))
        # The login fills in what only the broker knows (an empty label becomes the
        # account's name), so hand back the account as it is now.
        try:
            account.account = await account.get()
        except OrderFillError:
            pass
        account._set_state("ready")
        return account

    async def accounts(self) -> tuple[Account, ...]:
        return decode_all(Account, (await self._request("GET", "/accounts"))["accounts"])

    def account(self, account_id: str) -> AccountHandle:
        """An account by id. Nothing is fetched until you call a method on it."""
        return AccountHandle(self, account_id)

    # ── groups ──────────────────────────────────────────────────────────────

    async def groups(self) -> tuple[Group, ...]:
        """Every group: TradingView groups (one URL, many accounts) and copy groups (a master, copied)."""
        return decode_all(Group, (await self._request("GET", "/groups"))["groups"])

    async def group(self, group_id: str) -> Group:
        return decode(Group, (await self._request("GET", f"/groups/{escape(group_id, safe='')}"))["group"])

    async def create_group(
        self,
        *,
        name: str,
        kind: Literal["tradingview", "copy"],
        account_ids: Sequence[str] = (),
        master_account_id: str | None = None,
    ) -> Group:
        """A TradingView group gets its URL at once; a copy group starts copying new trades on the master at once."""
        wire: dict[str, Any] = {"name": name, "kind": kind, "accountIds": list(account_ids)}
        if master_account_id is not None:
            wire["masterAccountId"] = master_account_id
        return decode(Group, (await self._request("POST", "/groups", wire_body=wire))["group"])

    async def update_group(
        self,
        group_id: str,
        *,
        name: str | None = None,
        state: Literal["on", "paused"] | None = None,
        practice: bool | None = None,
        copy_existing: bool | None = None,
    ) -> Group:
        """Rename, pause (state="paused"), practice mode. What isn't passed is unchanged."""
        wire = {k: v for k, v in (("name", name), ("state", state), ("practice", practice), ("copyExisting", copy_existing)) if v is not None}
        return decode(Group, (await self._request("PATCH", f"/groups/{escape(group_id, safe='')}", wire_body=wire))["group"])

    async def delete_group(self, group_id: str) -> None:
        """The accounts stay connected and open trades stay open."""
        await self._request("DELETE", f"/groups/{escape(group_id, safe='')}")

    async def set_group_account(
        self,
        group_id: str,
        account_id: str,
        *,
        enabled: bool | None = None,
        lots: dict[str, Any] | None = None,
        max_daily_loss: float | None | EllipsisType = ...,
    ) -> Group:
        """Add an account to a group, or change it there: on or off, its lots, its daily loss limit."""
        wire: dict[str, Any] = {k: v for k, v in (("enabled", enabled), ("lots", lots)) if v is not None}
        if max_daily_loss is not ...:
            wire["maxDailyLoss"] = max_daily_loss
        path = f"/groups/{escape(group_id, safe='')}/accounts/{escape(account_id, safe='')}"
        return decode(Group, (await self._request("PUT", path, wire_body=wire))["group"])

    async def remove_group_account(self, group_id: str, account_id: str) -> Group:
        path = f"/groups/{escape(group_id, safe='')}/accounts/{escape(account_id, safe='')}"
        return decode(Group, (await self._request("DELETE", path))["group"])

    async def set_master(self, group_id: str, account_id: str) -> Group:
        """Copy from another account, from now on. Copies already open still close with the trade they copied."""
        path = f"/groups/{escape(group_id, safe='')}/master"
        return decode(Group, (await self._request("PUT", path, wire_body={"accountId": account_id}))["group"])

    async def rotate_group_webhook(self, group_id: str) -> Group:
        """A TradingView group's new URL. The old one stops working at once."""
        return decode(Group, (await self._request("POST", f"/groups/{escape(group_id, safe='')}/webhook/rotate"))["group"])

    async def group_deliveries(self, group_id: str) -> tuple[WebhookDelivery, ...]:
        return decode_all(WebhookDelivery, (await self._request("GET", f"/groups/{escape(group_id, safe='')}/deliveries"))["deliveries"])

    async def copies(self, group_id: str) -> tuple[Copy, ...]:
        """A copy group's copies: each master trade per account, and what became of it."""
        return decode_all(Copy, (await self._request("GET", f"/groups/{escape(group_id, safe='')}/copies"))["copies"])

    async def copy_events(self, group_id: str) -> tuple[CopyEvent, ...]:
        """What a copy group did, newest first, in plain words."""
        return decode_all(CopyEvent, (await self._request("GET", f"/groups/{escape(group_id, safe='')}/events"))["events"])


class _Unset:
    """A setting not passed, as opposed to one passed as None (which clears it)."""


_UNSET = _Unset()


class AccountHandle:
    """Everything you do to one trading account."""

    #: Only a ConnectedAccount sends its trading calls over the socket.
    _socket_first = False

    def __init__(self, client: OrderFill, account_id: str) -> None:
        self._client = client
        self.id = account_id

    async def _mutate(
        self,
        method: str,
        path: str,
        ws_method: str,
        ws_params: dict[str, Any],
        key: str,
        *,
        body: Any = None,
        query: dict[str, str | None] | None = None,
    ) -> Any:
        """A call that changes the account. A ConnectedAccount sends it over the open socket;
        if that fails in a way retrying can fix, the same call goes over REST with the same key."""
        client = self._client
        stream = client._stream
        if self._socket_first and client._transport != "rest" and stream is not None and stream.is_open:
            try:
                return await stream.call(ws_method, {"accountId": self.id, **to_wire(ws_params), "idempotencyKey": key})
            except OrderFillError as error:
                if not (error.retryable or error.code == "closed"):
                    raise
        return await client._request(method, self._path(path), body=body, query=query, idempotency_key=key)

    def _path(self, suffix: str = "") -> str:
        return f"/accounts/{escape(self.id, safe='')}{suffix}"

    async def _get(self, suffix: str, field: str, cls: type[T], query: dict[str, str | None] | None = None) -> T:
        return decode(cls, (await self._client._request("GET", self._path(suffix), query=query))[field])

    async def get(self) -> Account:
        return await self._get("", "account", Account)

    async def update(
        self,
        *,
        password: str | None = None,
        label: str | None = None,
        chart_symbol: str | None = None,
        transport: Transport | None = None,
    ) -> Account:
        """Change the stored password, name, chart symbol or connection mode. Only the
        arguments you pass are sent. A new password clears ``login_failed``."""
        body: dict[str, object] = {}
        if password is not None:
            body["password"] = password
        if label is not None:
            body["label"] = label
        if chart_symbol is not None:
            body["chartSymbol"] = chart_symbol
        if transport is not None:
            body["transport"] = transport
        return decode(Account, (await self._client._request("PATCH", self._path(), body=body))["account"])

    async def disconnect(self) -> None:
        """Remove the account and its stored credentials. Open positions stay open at the broker."""
        await self._client._request("DELETE", self._path())

    async def capabilities(self) -> Capabilities:
        """What this account's platform supports. Never connects the account."""
        return await self._get("/capabilities", "capabilities", Capabilities)

    async def summary(self) -> AccountSummary:
        """Balance, positions and working orders in one round trip."""
        return decode(AccountSummary, await self._client._request("GET", self._path("/summary")))

    async def health(self, *, wake: bool = True) -> Health:
        """Connected to the broker and allowed to trade right now, with the last round trip.

        ``wake=False`` reports without logging the account in: one with no open session reads
        ``connected=False``, ``state="CLOSED"``."""
        return await self._get("/health", "health", Health, {"wake": None if wake else "false"})

    async def info(self) -> AccountSnapshot:
        """Balance, equity and margin: ``summary().account``."""
        return (await self.summary()).account

    async def positions(self) -> tuple[Position, ...]:
        return decode_all(Position, (await self._client._request("GET", self._path("/positions")))["positions"])

    async def orders(self) -> tuple[Order, ...]:
        return decode_all(Order, (await self._client._request("GET", self._path("/orders")))["orders"])

    async def executions(self, *, from_: Instant | None = None, to: Instant | None = None) -> tuple[Execution, ...]:
        """Fills, including closes. The last 24 hours unless you say otherwise."""
        body = await self._client._request(
            "GET", self._path("/executions"), query={"from": _instant(from_), "to": _instant(to)}
        )
        return decode_all(Execution, body["executions"])

    async def order_history(
        self, *, from_: Instant | None = None, to: Instant | None = None
    ) -> tuple[HistoricalOrder, ...]:
        """Finished orders (filled, cancelled, rejected, expired), newest last. Same range as ``executions``."""
        body = await self._client._request(
            "GET", self._path("/orders/history"), query={"from": _instant(from_), "to": _instant(to)}
        )
        return decode_all(HistoricalOrder, body["orders"])

    async def quote(self, symbol: str) -> Quote:
        """The latest bid and ask. To follow a price, stream ``ticks`` instead of polling this."""
        return await self._get(f"/quotes/{escape(symbol, safe='')}", "quote", Quote)

    async def candles(
        self,
        symbol: str,
        timeframe: Timeframe,
        *,
        from_: Instant | None = None,
        to: Instant | None = None,
        count: int | None = None,
    ) -> tuple[Candle, ...]:
        """Price history: ``count=N`` for the latest N, newest last, or ``from_``/``to`` for a range.

        At most 5,000 candles per call. ``count`` with a range is refused.
        """
        body = await self._client._request(
            "GET",
            self._path(f"/candles/{escape(symbol, safe='')}"),
            query={
                "timeframe": timeframe,
                "from": _instant(from_),
                "to": _instant(to),
                "count": None if count is None else str(count),
            },
        )
        return decode_all(Candle, body["candles"])

    async def margin_for(
        self, symbol: str, side: Side, volume: float, *, price: float | None = None
    ) -> MarginEstimate:
        """Margin an order would tie up, in the account currency. Prices at the market without ``price``."""
        body = await self._client._request(
            "POST",
            self._path("/margin"),
            body={"symbol": symbol, "side": side, "volume": volume, "price": price},
        )
        return decode(MarginEstimate, body)

    async def profit_for(
        self, symbol: str, side: Side, volume: float, *, open: float, close: float  # noqa: A002
    ) -> ProfitEstimate:
        """Profit or loss between two prices, in the account currency. Sizes a stop from a risk amount."""
        body = await self._client._request(
            "POST",
            self._path("/profit"),
            body={"symbol": symbol, "side": side, "volume": volume, "open": open, "close": close},
        )
        return decode(ProfitEstimate, body)

    async def instruments(self) -> tuple[Instrument, ...]:
        """Digits, volume limits, and whether each symbol is tradable right now."""
        body = await self._client._request("GET", self._path("/instruments"))
        return decode_all(Instrument, body["instruments"])

    # ── symbols ─────────────────────────────────────────────────────────────

    async def symbols(self, *, q: str | None = None, all: bool = False) -> SymbolList:
        """What this account can trade, with both spellings.

        ``all=True`` adds instruments no canonical name covers; ``q`` filters by
        either name.
        """
        body = await self._client._request(
            "GET", self._path("/symbols"), query={"q": q, "all": "true" if all else None}
        )
        return decode(SymbolList, body)

    async def resolve_symbol(self, symbol: str) -> ResolvedSymbol:
        """What one name resolves to here. ``place_order`` resolves too; this is for looking."""
        return await self._get(f"/symbols/{escape(symbol, safe='')}", "symbol", ResolvedSymbol)

    async def set_symbol_override(self, canonical: str, broker_symbol: str | None) -> ResolvedSymbol | None:
        """Pin a canonical name to a broker symbol, or pass None to hand it back. Yours always wins."""
        body = await self._client._request(
            "PUT",
            self._path(f"/symbols/{escape(canonical, safe='')}"),
            # An explicit null clears the pin, so it cannot go through to_wire, which drops Nones.
            wire_body={"brokerSymbol": broker_symbol},
        )
        return None if body["symbol"] is None else decode(ResolvedSymbol, body["symbol"])

    async def set_symbol_map(self, symbol_map: dict[str, list[str]]) -> SymbolList:
        """Replace the account's symbol map: canonical name → spellings to try, in order.

        A pin from ``set_symbol_override`` still wins. ``{}`` clears the map.
        """
        body = await self._client._request("PUT", self._path("/symbols"), wire_body={"symbolMap": symbol_map})
        return decode(SymbolList, body)

    # ── TradingView alerts ─────────────────────────────────────────────────

    async def webhook(self) -> Webhook:
        """The account's TradingView webhook: its URL, settings and messages ready to paste."""
        body = await self._client._request("GET", self._path("/webhook"))
        return decode(Webhook, body["webhook"])

    async def rotate_webhook(self) -> Webhook:
        """Turn the webhook on, or replace its URL. The old URL stops working at once."""
        body = await self._client._request("POST", self._path("/webhook/rotate"))
        return decode(Webhook, body["webhook"])

    async def set_webhook_settings(
        self,
        *,
        default_volume: float | None | _Unset = _UNSET,
        max_volume: float | None | _Unset = _UNSET,
        close_opposite: bool | _Unset = _UNSET,
        symbols: dict[str, str] | _Unset = _UNSET,
    ) -> Webhook:
        """Change some of the webhook's settings; the rest stay as they are. None clears a lot size."""
        wire: dict[str, Any] = {}
        # Sent as written: None must reach the server (it clears), and symbol names keep their case.
        for key, value in (
            ("defaultVolume", default_volume),
            ("maxVolume", max_volume),
            ("closeOpposite", close_opposite),
            ("symbols", symbols),
        ):
            if not isinstance(value, _Unset):
                wire[key] = value
        body = await self._client._request("PATCH", self._path("/webhook"), wire_body=wire)
        return decode(Webhook, body["webhook"])

    async def disable_webhook(self) -> None:
        """Turn the webhook off. Alerts sent to its URL stop trading at once."""
        await self._client._request("DELETE", self._path("/webhook"))

    async def webhook_deliveries(self) -> tuple[WebhookDelivery, ...]:
        """The last 200 alerts this account received, newest first, with what each did."""
        body = await self._client._request("GET", self._path("/webhook/deliveries"))
        return decode_all(WebhookDelivery, body["deliveries"])

    # ── trading ─────────────────────────────────────────────────────────────
    #
    # Every call below that changes the account sends an idempotency key, made
    # here when you do not pass one. That is what makes a retry after a dropped
    # connection safe: the same key returns the first result instead of acting
    # twice. If you retry across process restarts, pass your own stable key.

    async def place_order(
        self,
        symbol: str,
        side: Side,
        volume: float,
        *,
        kind: OrderKind = "market",
        price: float | None = None,
        stop_loss: float | None = None,
        take_profit: float | None = None,
        stop_loss_pips: float | None = None,
        stop_loss_percent: float | None = None,
        take_profit_pips: float | None = None,
        take_profit_percent: float | None = None,
        comment: str | None = None,
        magic: int | None = None,
        idempotency_key: str | None = None,
    ) -> OrderResult:
        """Place an order by canonical name (``"XAUUSD"``), or the broker's exact name.

        Each stop is given one way only: a price (``stop_loss``), a distance in
        pips (``stop_loss_pips``) or a percent of the entry price
        (``stop_loss_percent``); the same for ``take_profit``.

        ``ok=False`` on the result is the broker declining, with its reason in
        ``message``. It is an answer, not an exception.
        """
        order = _order(
            symbol, side, volume, kind, price, stop_loss, take_profit, comment, magic,
            stop_loss_pips, stop_loss_percent, take_profit_pips, take_profit_percent,
        )
        body = await self._mutate(
            "POST", "/orders", "orders.place", order, _key(idempotency_key), body=order
        )
        return decode(OrderResult, body["result"])

    async def check_order(
        self,
        symbol: str,
        side: Side,
        volume: float,
        *,
        kind: OrderKind = "market",
        price: float | None = None,
        stop_loss: float | None = None,
        take_profit: float | None = None,
        stop_loss_pips: float | None = None,
        stop_loss_percent: float | None = None,
        take_profit_pips: float | None = None,
        take_profit_percent: float | None = None,
    ) -> OrderCheck:
        """What the broker would say to this order, margin included, without sending it."""
        body = await self._client._request(
            "POST",
            self._path("/orders/check"),
            body=_order(
                symbol, side, volume, kind, price, stop_loss, take_profit, None, None,
                stop_loss_pips, stop_loss_percent, take_profit_pips, take_profit_percent,
            ),
        )
        return decode(OrderCheck, body["check"])

    async def cancel_order(self, ticket: str, *, idempotency_key: str | None = None) -> OrderResult:
        body = await self._mutate(
            "DELETE", f"/orders/{escape(ticket, safe='')}", "orders.cancel", {"ticket": ticket}, _key(idempotency_key)
        )
        return decode(OrderResult, body["result"])

    async def modify_order(
        self,
        ticket: str,
        *,
        price: float | None = None,
        stop_loss: float | None = None,
        take_profit: float | None = None,
        stop_loss_pips: float | None = None,
        stop_loss_percent: float | None = None,
        take_profit_pips: float | None = None,
        take_profit_percent: float | None = None,
        idempotency_key: str | None = None,
    ) -> OrderResult:
        """Move a pending order's price or stops. Anything you leave out is kept."""
        changes = {
            "price": price,
            "stop_loss": stop_loss,
            "take_profit": take_profit,
            "stop_loss_pips": stop_loss_pips,
            "stop_loss_percent": stop_loss_percent,
            "take_profit_pips": take_profit_pips,
            "take_profit_percent": take_profit_percent,
        }
        body = await self._mutate(
            "PATCH", f"/orders/{escape(ticket, safe='')}", "orders.modify", {"ticket": ticket, **changes},
            _key(idempotency_key), body=changes,
        )
        return decode(OrderResult, body["result"])

    async def modify_position(
        self,
        ticket: str,
        *,
        stop_loss: float | None = None,
        take_profit: float | None = None,
        stop_loss_pips: float | None = None,
        stop_loss_percent: float | None = None,
        take_profit_pips: float | None = None,
        take_profit_percent: float | None = None,
        idempotency_key: str | None = None,
    ) -> OrderResult:
        """Move an open position's stops. Each stop is one way only: price, pips or percent."""
        changes = {
            "stop_loss": stop_loss,
            "take_profit": take_profit,
            "stop_loss_pips": stop_loss_pips,
            "stop_loss_percent": stop_loss_percent,
            "take_profit_pips": take_profit_pips,
            "take_profit_percent": take_profit_percent,
        }
        body = await self._mutate(
            "PATCH", f"/positions/{escape(ticket, safe='')}", "positions.modify", {"ticket": ticket, **changes},
            _key(idempotency_key), body=changes,
        )
        return decode(OrderResult, body["result"])

    async def close_position(
        self,
        ticket: str,
        *,
        volume: float | None = None,
        percent: float | None = None,
        idempotency_key: str | None = None,
    ) -> OrderResult:
        """Close at market, or part of it with ``volume`` (lots) or ``percent``, not both."""
        body = await self._mutate(
            "DELETE", f"/positions/{escape(ticket, safe='')}", "positions.close", {"ticket": ticket, "volume": volume, "percent": percent},
            _key(idempotency_key),
            query={"volume": None if volume is None else str(volume), "percent": None if percent is None else str(percent)},
        )
        return decode(OrderResult, body["result"])

    async def close_positions(
        self,
        *,
        symbol: str | None = None,
        filter: CloseFilter | None = None,
        percent: float | None = None,
        idempotency_key: str | None = None,
    ) -> CloseSummary:
        """Close everything, or one symbol, or only the winners or losers.

        ``percent`` closes that share of each matching position.

        Closes the broker accepted but had not confirmed come back in ``pending``.
        They are not failures; look again in a moment rather than retrying.
        """
        body = await self._mutate(
            "DELETE", "/positions", "positions.closeAll", {"symbol": symbol, "filter": filter, "percent": percent},
            _key(idempotency_key),
            query={"symbol": symbol, "filter": filter, "percent": None if percent is None else str(percent)},
        )
        return decode(CloseSummary, body["result"])

    async def close_all(self, symbol: str | None = None, *, idempotency_key: str | None = None) -> CloseSummary:
        """``close_positions(symbol=...)``: everything, or everything on one symbol."""
        return await self.close_positions(symbol=symbol, filter="all", idempotency_key=idempotency_key)

    async def close_profitable(
        self, symbol: str | None = None, *, idempotency_key: str | None = None
    ) -> CloseSummary:
        """Close only the positions in profit."""
        return await self.close_positions(symbol=symbol, filter="profitable", idempotency_key=idempotency_key)

    async def close_losing(self, symbol: str | None = None, *, idempotency_key: str | None = None) -> CloseSummary:
        """Close only the positions at a loss."""
        return await self.close_positions(symbol=symbol, filter="losing", idempotency_key=idempotency_key)


def _order(
    symbol: str,
    side: Side,
    volume: float,
    kind: OrderKind,
    price: float | None,
    stop_loss: float | None,
    take_profit: float | None,
    comment: str | None,
    magic: int | None,
    stop_loss_pips: float | None,
    stop_loss_percent: float | None,
    take_profit_pips: float | None,
    take_profit_percent: float | None,
) -> dict[str, Any]:
    return {
        "symbol": symbol,
        "side": side,
        "volume": volume,
        "kind": kind,
        "price": price,
        "stop_loss": stop_loss,
        "take_profit": take_profit,
        "stop_loss_pips": stop_loss_pips,
        "stop_loss_percent": stop_loss_percent,
        "take_profit_pips": take_profit_pips,
        "take_profit_percent": take_profit_percent,
        "comment": comment,
        "magic": magic,
    }


class _Brokers:
    """Broker lookup. No key needed."""

    def __init__(self, client: OrderFill) -> None:
        self._client = client

    async def list(self, query: str | None = None) -> tuple[Broker, ...]:
        """Search by brand name. Popular, tested brokers come first."""
        return decode_all(Broker, (await self._client._request("GET", "/brokers", query={"q": query}))["brokers"])

    async def servers(self, slug: str) -> tuple[BrokerServer, ...]:
        body = await self._client._request("GET", f"/brokers/{escape(slug, safe='')}/servers")
        return decode_all(BrokerServer, body["servers"])

    async def resolve(self, server: str) -> BrokerMatch:
        """Which broker a server name belongs to. ``broker`` is None for one we have not catalogued."""
        return decode(BrokerMatch, await self._client._request("POST", "/brokers/resolve", body={"server": server}))


class _Team:
    def __init__(self, client: OrderFill) -> None:
        self._client = client

    async def get(self) -> Team:
        """The team, its members, and its plan's limits."""
        return decode(Team, await self._client._request("GET", "/team"))

    async def mine(self) -> tuple[TeamMembership, ...]:
        return decode_all(TeamMembership, (await self._client._request("GET", "/team/mine"))["teams"])

    async def invite(self, email: str, role: OrgRole = "member") -> dict[str, Any]:
        return dict((await self._client._request("POST", "/team/invites", body={"email": email, "role": role}))["invite"])

    async def revoke_invite(self, invite_id: str) -> None:
        await self._client._request("DELETE", f"/team/invites/{escape(invite_id, safe='')}")

    async def accept(self, token: str) -> dict[str, Any]:
        return dict((await self._client._request("POST", "/team/accept", body={"token": token}))["team"])

    async def set_role(self, user_id: str, role: OrgRole) -> None:
        await self._client._request("PUT", f"/team/members/{escape(user_id, safe='')}", body={"role": role})

    async def remove(self, user_id: str) -> None:
        await self._client._request("DELETE", f"/team/members/{escape(user_id, safe='')}")

    async def invoices(self) -> tuple[Invoice, ...]:
        return decode_all(Invoice, (await self._client._request("GET", "/team/billing"))["invoices"])


class _Keys:
    """Key management. Needs a signed-in session token: a key cannot manage keys."""

    def __init__(self, client: OrderFill) -> None:
        self._client = client

    async def create(self, name: str, scope: KeyScope = "read") -> MintedKey:
        """The returned ``key`` is shown exactly once. Store it before doing anything else."""
        body = await self._client._request("POST", "/keys", body={"name": name, "scope": scope})
        return decode(MintedKey, body["key"])

    async def list(self) -> tuple[ApiKey, ...]:
        return decode_all(ApiKey, (await self._client._request("GET", "/keys"))["keys"])

    async def revoke(self, key_id: str) -> None:
        await self._client._request("DELETE", f"/keys/{escape(key_id, safe='')}")
