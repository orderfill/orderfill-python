"""Wire types for the OrderFill API.

Frozen dataclasses with snake_case names; the wire is camelCase and the mapping
is mechanical (``brokerSymbol`` ↔ ``broker_symbol``). Unknown fields from the
server are ignored, so a newer API never breaks an older client (spec §9).
"""

from __future__ import annotations

import dataclasses
import re
import types
import typing
from dataclasses import dataclass
from typing import Any, Literal, TypeVar, Union

Platform = Literal["mt5", "mt4"]
Transport = Literal["auto", "ea", "api"]
Side = Literal["buy", "sell"]
OrderKind = Literal["market", "limit", "stop"]
KeyScope = Literal["read", "trade"]
OrgRole = Literal["owner", "admin", "member", "viewer"]
CloseFilter = Literal["all", "profitable", "losing"]
Timeframe = Literal["M1", "M5", "M15", "M30", "H1", "H4", "D1", "W1"]
StreamName = Literal["positions", "orders", "executions", "account", "ticks"]


@dataclass(frozen=True)
class Broker:
    slug: str
    name: str
    popular: bool
    #: Whether an account on this broker will connect today. When false you can
    #: still add the account; it starts working once the broker is set up.
    connectable: bool
    logo_url: str | None
    default_symbol: str | None
    server_prefixes: tuple[str, ...]


@dataclass(frozen=True)
class BrokerServer:
    name: str
    kind: str
    verified: bool


@dataclass(frozen=True)
class BrokerMatch:
    #: None when we have not catalogued the broker: not a refusal.
    broker: Broker | None
    servers: tuple[BrokerServer, ...]


@dataclass(frozen=True)
class Account:
    id: str
    platform: Platform
    login: str
    server: str
    transport: Transport
    label: str | None
    status: str
    chart_symbol: str | None


@dataclass(frozen=True)
class ConnectResult:
    account: Account
    #: Non-None when the account was saved but cannot connect yet. Show it.
    notice: str | None
    #: False when this login was already added: the same account again (spec §3.2).
    created: bool = True


@dataclass(frozen=True)
class AccountSnapshot:
    login: str
    currency: str
    balance: float
    equity: float
    margin: float
    margin_free: float
    profit: float
    #: 100 means 1:100.
    leverage: float
    credit: float
    #: Equity over margin, in percent. None with no margin in use.
    margin_level: float | None
    #: Under netting an opposite order shrinks the position instead of opening a second.
    margin_mode: Literal["hedging", "netting"]


# Every object that names an instrument carries both names: ``symbol`` is the
# canonical one where one exists (else the broker's), ``broker_symbol`` is exactly
# what the broker calls it. Either is valid to send back.


@dataclass(frozen=True)
class Position:
    ticket: str
    symbol: str
    broker_symbol: str
    side: Side
    volume: float
    open_price: float
    current_price: float
    stop_loss: float | None
    take_profit: float | None
    profit: float
    #: Overnight financing charged so far.
    swap: float
    opened_at: int
    #: The stops it was opened with through OrderFill (stop_loss/take_profit are the
    #: current ones, which may have moved). None when opened elsewhere.
    initial_stop_loss: float | None = None
    initial_take_profit: float | None = None
    #: MetaTrader magic number (0 when none). OrderFill's own is 20250101.
    magic: int = 0
    comment: str = ""


@dataclass(frozen=True)
class Order:
    ticket: str
    symbol: str
    broker_symbol: str
    side: Side
    kind: OrderKind
    volume: float
    price: float | None
    stop_loss: float | None
    take_profit: float | None
    placed_at: int
    magic: int = 0
    comment: str = ""


@dataclass(frozen=True)
class HistoricalOrder:
    """A finished order (spec §3.4)."""

    ticket: str
    #: The position a filled order opened or closed.
    position_ticket: str | None
    symbol: str
    broker_symbol: str
    side: Side
    kind: OrderKind
    volume: float
    price: float | None
    stop_loss: float | None
    take_profit: float | None
    state: Literal["filled", "partial", "cancelled", "rejected", "expired", "other"]
    placed_at: int
    done_at: int | None = None
    magic: int = 0
    comment: str = ""


@dataclass(frozen=True)
class Execution:
    id: str
    #: The position this fill belongs to.
    ticket: str
    symbol: str
    broker_symbol: str
    side: Side
    volume: float
    price: float
    profit: float
    commission: float
    swap: float
    fee: float
    #: Opened a position, closed one, or reversed it.
    entry: Literal["in", "out", "inout"]
    #: The order that produced this fill.
    order_ticket: str
    at: int
    #: Why it happened: your own order, an EA, the stop-loss, the take-profit, a stop-out.
    reason: Literal["client", "manual", "expert", "sl", "tp", "stopout", "other"] | None = None
    magic: int = 0
    comment: str = ""


@dataclass(frozen=True)
class AccountSummary:
    account: AccountSnapshot
    positions: tuple[Position, ...]
    orders: tuple[Order, ...]


@dataclass(frozen=True)
class Quote:
    symbol: str
    broker_symbol: str
    bid: float
    ask: float
    time: int
    #: True for MT4 quotes, whose time is whole seconds (up to a second older than it is).
    approximate_time: bool = False


@dataclass(frozen=True)
class Candle:
    time: int
    open: float
    high: float
    low: float
    close: float
    volume: float


@dataclass(frozen=True)
class Instrument:
    symbol: str
    broker_symbol: str
    description: str
    digits: int
    min_volume: float
    max_volume: float
    volume_step: float
    #: Units in one lot.
    contract_size: float
    #: The smallest price move, and what it is worth for one lot in the account currency.
    tick_size: float
    tick_value: float
    #: Overnight financing per lot, as the broker quotes it.
    swap_long: float
    swap_short: float
    base_currency: str
    profit_currency: str
    margin_currency: str
    tradable: bool
    #: How close to the price, in points, a stop may be set. 0 = no limit; None = terminal does not say.
    stops_level: float | None = None
    #: How close the price may come to an order or stop before it can no longer be changed.
    freeze_level: float | None = None


@dataclass(frozen=True)
class Connecting:
    """What a connect under way is doing. Steps, in order: preparing, finding_server, logging_in."""

    stage: str
    #: Unix milliseconds when this stage began.
    started_at: int
    #: Which try this is, from 1.
    attempt: int
    #: True when the broker is slower to answer than usual.
    slow: bool | None = None


@dataclass(frozen=True)
class Health:
    """Whether the account can trade right now."""

    connected: bool
    trade_allowed: bool
    #: Last measured round trip to the broker. None before the first one.
    ping_ms: float | None
    build: int
    #: The account's engine session: READY, or DEGRADED while it reconnects to the broker.
    state: str | None = None
    #: While a connect is under way (``health(wake=False)`` on an account not connected yet).
    connecting: Connecting | None = None


@dataclass(frozen=True)
class MarginEstimate:
    #: In the account currency.
    margin: float
    #: The price it was worked out at.
    price: float


@dataclass(frozen=True)
class ProfitEstimate:
    #: In the account currency; negative is a loss.
    profit: float


@dataclass(frozen=True)
class Timings:
    """Where the time of one order went, in ms: the whole call, OrderFill's share, the engine, the broker."""

    total_ms: float
    platform_ms: float
    engine_ms: float
    broker_ms: float


@dataclass(frozen=True)
class OrderResult:
    #: False is the broker declining (market closed, no margin), not an error.
    ok: bool
    ticket: str | None
    price: float | None
    message: str
    #: MT4 only: after a partial close, the ticket the rest of the position now has.
    remaining_ticket: str | None = None
    #: The stop prices that were set. Absent on older servers.
    stop_loss: float | None = None
    take_profit: float | None = None
    #: The lots a close actually closed. Absent on older servers.
    volume: float | None = None
    #: Absent on older servers.
    timings: Timings | None = None


@dataclass(frozen=True)
class OrderCheck:
    ok: bool
    margin: float | None
    margin_free: float | None
    message: str


@dataclass(frozen=True)
class CloseFailure:
    ticket: str
    message: str


@dataclass(frozen=True)
class CloseSummary:
    ok: bool
    requested: int
    closed: int
    #: Accepted by the broker, not yet confirmed. Not failures.
    pending: tuple[str, ...]
    failures: tuple[CloseFailure, ...]
    message: str
    #: Where the time went, as on OrderResult. Absent on older servers.
    timings: Timings | None = None


@dataclass(frozen=True)
class Capabilities:
    quotes: bool
    candles: bool
    ticks: bool
    executions: bool
    pending_orders: bool
    order_check: bool
    close_filters: bool
    raw_symbols: bool
    modify_order: bool
    health: bool
    #: margin_for and profit_for.
    calc: bool


@dataclass(frozen=True)
class ResolvedSymbol:
    #: None for an instrument no canonical name covers; trade it by broker_symbol.
    canonical: str | None
    broker_symbol: str
    tradable: bool
    how: Literal["override", "exact", "affix", "prefix", "currency", "raw"]


@dataclass(frozen=True)
class Unresolved:
    canonical: str
    reason: str


@dataclass(frozen=True)
class SymbolList:
    #: The suffix this account's broker uses. "" for none.
    affix: str
    symbols: tuple[ResolvedSymbol, ...]
    #: Names we refused to map, and why. Deliberately not guessed at.
    unresolved: tuple[Unresolved, ...]


@dataclass(frozen=True)
class PlanLimits:
    code: str
    name: str
    account_cap: int
    session_cap: int
    #: Reads per second for the whole team. None is uncapped.
    reads_per_second: int | None
    #: Reads you may spend at once after a quiet spell.
    read_burst: int
    #: Trading calls per second, a budget separate from reads.
    orders_per_second: int
    #: The shortest stream interval the plan allows, in milliseconds.
    stream_interval_floor_ms: int
    idle_seconds: int


@dataclass(frozen=True)
class TeamInfo:
    id: str
    name: str
    personal: bool
    plan: str
    your_role: OrgRole


@dataclass(frozen=True)
class TeamMember:
    user_id: str
    username: str
    email: str
    role: OrgRole


@dataclass(frozen=True)
class Invite:
    id: str
    email: str
    role: OrgRole
    expires_at: str | None


@dataclass(frozen=True)
class Team:
    team: TeamInfo
    limits: PlanLimits
    members: tuple[TeamMember, ...]
    invites: tuple[Invite, ...]


@dataclass(frozen=True)
class TeamMembership:
    id: str
    name: str
    personal: bool
    plan: str
    role: OrgRole


@dataclass(frozen=True)
class InvoiceLine:
    description: str
    quantity: int
    unit_cents: int
    amount_cents: int


@dataclass(frozen=True)
class Invoice:
    id: str
    period: str
    plan_code: str
    status: str
    subtotal_cents: int
    lines: tuple[InvoiceLine, ...]
    paid_at: str | None


@dataclass(frozen=True)
class ApiKey:
    id: str
    name: str
    prefix: str
    scope: KeyScope
    last_used_at: str | None
    revoked_at: str | None
    created_at: str


@dataclass(frozen=True)
class MintedKey:
    id: str
    name: str
    prefix: str
    scope: KeyScope
    #: The whole key. Shown once. Store it now.
    key: str


# ── wire ↔ Python ───────────────────────────────────────────────────────────

T = TypeVar("T")


def camel(name: str) -> str:
    head, *rest = name.split("_")
    return head + "".join(part.title() for part in rest)


def snake(name: str) -> str:
    return re.sub(r"(?<!^)(?=[A-Z])", "_", name).lower()


# ── TradingView alerts ───────────────────────────────────────────────────────


@dataclass(frozen=True)
class WebhookSettings:
    """How an account's webhook trades. Every field has a default that works."""

    #: Lots when an alert gives none, and for TradingView's strategy message. None: the symbol's smallest.
    default_volume: float | None
    #: An alert asking for more lots than this trades nothing. None: no limit.
    max_volume: float | None
    #: A buy closes this symbol's sells first, and a sell its buys. On by default.
    close_opposite: bool
    #: TradingView names → the name to trade, for chart feeds with their own names.
    symbols: dict[str, str]


@dataclass(frozen=True)
class WebhookMessages:
    """Ready to paste into an alert placed by hand. A strategy alert needs none."""

    buy: str
    sell: str
    close_all: str


@dataclass(frozen=True)
class Webhook:
    enabled: bool
    #: Paste into the alert's Webhook URL box. A secret: anyone with it can trade the account.
    url: str | None
    settings: WebhookSettings
    messages: WebhookMessages | None
    #: The same order as JSON.
    example: dict[str, Any] | None


@dataclass(frozen=True)
class WebhookDelivery:
    """One alert the webhook received, and what became of it."""

    id: str
    account_id: str
    #: rejected: the message couldn't be read. failed: read, but the broker or a setting stopped it.
    status: Literal["received", "executing", "filled", "failed", "rejected", "skipped"]
    action: str | None
    payload: Any
    result: Any
    error: str | None
    received_at: str
    done_at: str | None
    latency_ms: int | None


def to_wire(value: Any) -> Any:
    """Request bodies: snake_case keys become camelCase; None values are dropped."""
    if isinstance(value, dict):
        return {camel(k): to_wire(v) for k, v in value.items() if v is not None}
    if isinstance(value, (list, tuple)):
        return [to_wire(v) for v in value]
    return value


def _coerce(hint: Any, raw: Any) -> Any:
    if raw is None:
        return None
    origin = typing.get_origin(hint)
    if origin in (Union, types.UnionType):
        inner = [a for a in typing.get_args(hint) if a is not type(None)]
        return _coerce(inner[0], raw) if len(inner) == 1 else raw
    if origin is tuple:
        (item, _) = typing.get_args(hint)
        return tuple(_coerce(item, v) for v in raw)
    if dataclasses.is_dataclass(hint) and isinstance(raw, dict):
        return decode(typing.cast(type, hint), raw)
    return raw


def decode(cls: type[T], data: dict[str, Any]) -> T:
    """A wire object → its dataclass. Missing fields become None; unknown ones are ignored."""
    hints = typing.get_type_hints(cls)
    # A missing field with a default keeps its default (an older server omits newer fields).
    kwargs = {
        f.name: _coerce(hints[f.name], data.get(camel(f.name)))
        for f in dataclasses.fields(cls)  # type: ignore[arg-type]
        if camel(f.name) in data or f.default is dataclasses.MISSING
    }
    return cls(**kwargs)


def decode_all(cls: type[T], items: list[dict[str, Any]]) -> tuple[T, ...]:
    return tuple(decode(cls, item) for item in items)


# ── groups ───────────────────────────────────────────────────────────────────


@dataclass(frozen=True)
class GroupAccount:
    """One account in a group. Off: it stays in the group with its settings and is skipped."""

    account_id: str
    name: str
    enabled: bool
    #: {"mode": "alert"}, {"mode": "fixed", "value": 0.05}, {"mode": "times", "value": 2} or {"mode": "balance"}.
    lots: dict[str, Any]
    #: Copy groups: copying to it pauses after it loses this much in a day.
    max_daily_loss: float | None
    #: Why OrderFill switched it off by itself, in plain words.
    paused_reason: str | None


@dataclass(frozen=True)
class GroupMaster:
    account_id: str
    name: str


@dataclass(frozen=True)
class Group:
    """A TradingView group (one URL, many accounts) or a copy group (a master, copied to the rest)."""

    id: str
    name: str
    kind: Literal["tradingview", "copy"]
    state: Literal["on", "paused"]
    #: TradingView groups: paste into every alert. A secret.
    url: str | None
    settings: WebhookSettings
    master: GroupMaster | None
    practice: bool
    copy_existing: bool
    accounts: tuple[GroupAccount, ...]
    created_at: str


@dataclass(frozen=True)
class Copy:
    """One master trade, copied to one account."""

    id: str
    master_account_id: str
    master_ticket: str
    follower_account_id: str
    follower_ticket: str | None
    symbol: str
    side: Literal["buy", "sell"]
    master_volume: float
    follower_volume: float | None
    #: open, closed, skipped (see reason), failed (the broker's reason), practice.
    state: str
    reason: str | None
    latency_ms: int | None
    opened_at: str
    closed_at: str | None


@dataclass(frozen=True)
class CopyEvent:
    """What a copy group did, in plain words."""

    id: str
    follower_account_id: str | None
    master_ticket: str | None
    kind: str
    message: str
    latency_ms: int | None
    at: str
