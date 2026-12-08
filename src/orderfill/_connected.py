"""What ``client.connect()`` returns: one trading account, ready to trade, with its live feeds.

Spec §10::

    account = await client.connect(login=..., password=..., server=...)
    await account.place_order("EURUSD", "buy", 0.01)
    async for tick in account.ticks("EURUSD"):
        print(tick.bid)

Every feed rides the client's one socket, which reconnects and resubscribes by itself; a
feed only ends when you stop it or the account cannot trade any more.
"""

from __future__ import annotations

import asyncio
import collections
import contextlib
import logging
import time
from collections.abc import Awaitable, Callable
from typing import TYPE_CHECKING, Any, Generic, Literal, TypeVar, overload

from ._client import AccountHandle
from ._errors import OrderFillError
from ._types import Account, AccountSnapshot, Execution, Order, Position, Quote

if TYPE_CHECKING:
    from ._client import OrderFill

#: What a connected account is doing (spec §10.4).
AccountState = Literal["connecting", "ready", "degraded", "reconnecting", "stale", "failed"]
FeedState = Literal["live", "stale", "ended"]
FeedName = Literal["positions", "orders", "executions", "account"]

T = TypeVar("T")
_BUFFER_LIMIT = 1_000
_log = logging.getLogger("orderfill")


class Feed(Generic[T]):
    """One live stream. Read it with ``async for``, or with ``.on(item_callback)``, or both.

    Created started: the subscription is under way as soon as you have the feed; ``await
    feed.ready`` waits for it. ``break`` out of a loop does not stop the feed; call
    ``await feed.stop()`` (or use ``async with``).
    """

    def __init__(
        self,
        start: Callable[[Callable[[tuple[T, ...]], None], Callable[[str], None]], Awaitable[Callable[[], Awaitable[None]]]],
        *,
        latest: bool,
        on_stop: Callable[[], None],
    ) -> None:
        self._listeners: list[Callable[[T], Any]] = []
        self._state_listeners: list[Callable[[str], Any]] = []
        self._error_listeners: list[Callable[[BaseException], Any]] = []
        self._queue: collections.deque[T] = collections.deque(maxlen=1 if latest else _BUFFER_LIMIT)
        self._wake = asyncio.Event()
        self._ended = False
        self._failure: BaseException | None = None
        self._stop: Callable[[], Awaitable[None]] | None = None
        self._on_stop = on_stop
        #: Why it ended: ``stopped``, ``failed``, or the server's reason (``account_deleted``, ``login_failed``).
        self.end_reason: str | None = None
        #: Resolves once subscribed; raises if subscribing failed.
        self.ready: asyncio.Task[None] = asyncio.ensure_future(self._start(start))
        self.ready.add_done_callback(lambda t: t.cancelled() or t.exception())

    async def _start(self, start: Any) -> None:
        try:
            stop = await start(self._deliver, self._finish)
        except BaseException as error:
            if isinstance(error, asyncio.CancelledError):
                raise
            self._failure = error
            self._emit_error(error)
            self._finish("failed")
            raise
        if self._ended:
            with contextlib.suppress(Exception):
                await stop()
        else:
            self._stop = stop

    @overload
    def on(self, listener: Callable[[T], Any], /) -> Feed[T]: ...
    @overload
    def on(self, event: Literal["state"], listener: Callable[[str], Any], /) -> Feed[T]: ...
    @overload
    def on(self, event: Literal["error"], listener: Callable[[BaseException], Any], /) -> Feed[T]: ...
    def on(self, a: Any, b: Any = None) -> Feed[T]:
        """``on(cb)`` hears each item; ``on("state", cb)`` hears ``live`` (again after a silence),
        ``stale`` (silent too long) and ``ended``; ``on("error", cb)`` hears a listener that raised,
        or the feed failing to start. Callbacks may be plain or ``async``. Returns the feed."""
        if a == "state":
            self._state_listeners.append(b)
        elif a == "error":
            self._error_listeners.append(b)
        else:
            self._listeners.append(a)
        return self

    async def stop(self) -> None:
        """Stop the feed. A loop over it ends."""
        if self._ended:
            return
        self._finish("stopped")
        if self._stop is not None:
            with contextlib.suppress(Exception):
                await self._stop()

    @property
    def ended(self) -> bool:
        return self._ended

    async def __aenter__(self) -> Feed[T]:
        return self

    async def __aexit__(self, *_: object) -> None:
        await self.stop()

    def __aiter__(self) -> Feed[T]:
        return self

    async def __anext__(self) -> T:
        while True:
            if self._queue:
                return self._queue.popleft()
            if self._ended:
                if self._failure is not None:
                    failure, self._failure = self._failure, None
                    raise failure
                raise StopAsyncIteration
            self._wake.clear()
            await self._wake.wait()

    # internal

    def _state(self, state: FeedState) -> None:
        for listener in list(self._state_listeners):
            self._safely(listener, state)

    def _deliver(self, items: tuple[T, ...]) -> None:
        if self._ended:
            return
        for item in items:
            for listener in list(self._listeners):
                self._safely(listener, item)
            self._queue.append(item)
        self._wake.set()

    def _finish(self, reason: str) -> None:
        if self._ended:
            return
        self._ended = True
        self.end_reason = reason
        self._on_stop()
        self._wake.set()
        self._state("ended")

    def _emit_error(self, error: BaseException) -> None:
        if not self._error_listeners and self._failure is None:
            _log.error("orderfill: a feed listener raised", exc_info=error)
        for listener in list(self._error_listeners):
            try:
                result = listener(error)
                if asyncio.iscoroutine(result):
                    asyncio.ensure_future(result).add_done_callback(lambda t: t.cancelled() or t.exception())
            except Exception:  # noqa: BLE001 — nothing left to tell
                pass

    def _safely(self, fn: Callable[[Any], Any], arg: Any) -> None:
        try:
            result = fn(arg)
        except Exception as error:  # noqa: BLE001
            self._emit_error(error)
            return
        if asyncio.iscoroutine(result):
            asyncio.ensure_future(result).add_done_callback(self._task_done)

    def _task_done(self, task: asyncio.Future[Any]) -> None:
        if not task.cancelled() and (error := task.exception()) is not None:
            self._emit_error(error)


class ConnectedAccount(AccountHandle):
    """One trading account, connected: every account call, its live feeds, and its state."""

    _socket_first = True

    def __init__(self, client: OrderFill, account: Account, notice: str | None, created: bool) -> None:
        super().__init__(client, account.id)
        #: The account as stored: login, server, label, status.
        self.account = account
        #: Set when the account was saved but cannot connect yet; show it to whoever is waiting.
        self.notice = notice
        #: False when this login was already connected, and this is the same account again.
        self.created = created
        self._feeds: set[Feed[Any]] = set()
        self._state_listeners: list[Callable[[AccountState], Any]] = []
        self._state: AccountState = "connecting"
        self._engine_state = "READY"

    @property
    def state(self) -> AccountState:
        """The account's state now. Changes arrive on ``on("state", cb)``."""
        return self._state

    def on(self, event: Literal["state"], listener: Callable[[AccountState], Any]) -> ConnectedAccount:
        """``connecting``, ``ready``, ``degraded``, ``reconnecting``, ``stale`` or ``failed`` (spec §10.4)."""
        if event == "state":
            self._state_listeners.append(listener)
        return self

    def ticks(self, symbol: str, *, latest: bool = True, interval_ms: int | None = None) -> Feed[Quote]:
        """Live prices for one symbol, canonical or the broker's own name.

        ``latest=True`` keeps only the newest tick while you are busy; False keeps every one,
        up to 1 000. ``interval_ms`` throttles to at most one update per that many ms.
        """
        return self._feed("ticks", symbol, interval_ms, latest)

    @overload
    def stream(self, name: Literal["positions"], *, interval_ms: int | None = ...) -> Feed[tuple[Position, ...]]: ...
    @overload
    def stream(self, name: Literal["orders"], *, interval_ms: int | None = ...) -> Feed[tuple[Order, ...]]: ...
    @overload
    def stream(self, name: Literal["executions"], *, interval_ms: int | None = ...) -> Feed[Execution]: ...
    @overload
    def stream(self, name: Literal["account"], *, interval_ms: int | None = ...) -> Feed[AccountSnapshot]: ...
    def stream(self, name: FeedName, *, interval_ms: int | None = None) -> Feed[Any]:
        """Live positions, orders, fills or balance. Positions and orders arrive as the whole set."""
        return self._feed(name, None, interval_ms, False)

    async def close(self) -> None:
        """Stop this account's feeds. The account stays connected on OrderFill's side."""
        await asyncio.gather(*(feed.stop() for feed in list(self._feeds)))
        self._client._connected.discard(self)

    # ── state ───────────────────────────────────────────────────────────────

    def _socket_state(self, up: bool) -> None:
        self._set_state(self._from_engine() if up else "reconnecting")

    def _set_engine_state(self, state: str) -> None:
        self._engine_state = state
        self._set_state(self._from_engine())

    def _from_engine(self) -> AccountState:
        if self._engine_state in ("FAILED", "EVICTED"):
            return "failed"
        return "ready" if self._engine_state == "READY" else "degraded"

    def _set_state(self, state: AccountState) -> None:
        if state == self._state:
            return
        self._state = state
        for listener in list(self._state_listeners):
            try:
                result = listener(state)
                if asyncio.iscoroutine(result):
                    asyncio.ensure_future(result).add_done_callback(lambda t: t.cancelled() or t.exception())
            except Exception:  # noqa: BLE001
                _log.exception("orderfill: a state listener raised")

    # ── feeds ───────────────────────────────────────────────────────────────

    def _feed(self, name: str, symbol: str | None, interval_ms: int | None, latest: bool) -> Feed[Any]:
        stream = self._client._socket()
        stale_after = self._client._stale_after_ms / 1000 if name == "ticks" else 0.0
        loop = asyncio.get_running_loop()
        timer: asyncio.TimerHandle | None = None
        stale = False
        last_fill = 0
        seen: set[str] = set()
        resubscribing: set[asyncio.Task[Any]] = set()

        async def start(deliver: Callable[[tuple[Any, ...]], None], end: Callable[[str], None]) -> Callable[[], Awaitable[None]]:
            nonlocal stale, last_fill

            def push(items: tuple[Any, ...]) -> None:
                nonlocal stale, last_fill
                arm()
                if stale:
                    stale = False
                    feed._state("live")
                    if self._state == "stale":
                        self._set_state(self._from_engine())
                if name == "executions":
                    fresh = tuple(e for e in items if e.id not in seen)
                    for e in fresh:
                        seen.add(e.id)
                        last_fill = max(last_fill, e.at)
                    if len(seen) > 5_000:
                        seen.clear()
                    deliver(fresh)
                    return
                # Positions and orders are one update per batch (the batch IS the open set).
                deliver((items,) if name in ("positions", "orders") else items)

            async def resubscribe() -> None:
                with contextlib.suppress(OrderFillError):
                    await stream.resubscribe(self.id, name, symbol=symbol, interval_ms=interval_ms)  # type: ignore[arg-type]

            def fire() -> None:
                nonlocal timer, stale
                timer = None
                if feed.ended:
                    return
                if self._state in ("ready", "stale"):
                    stale = True
                    feed._state("stale")
                    self._set_state("stale")
                    task = asyncio.ensure_future(resubscribe())
                    resubscribing.add(task)
                    task.add_done_callback(resubscribing.discard)
                arm()

            def arm() -> None:
                # A silent tick feed while the account is up is resubscribed, once per window.
                nonlocal timer
                if stale_after <= 0 or feed.ended:
                    return
                if timer is not None:
                    timer.cancel()
                timer = loop.call_later(stale_after, fire)

            async def read_missed() -> None:
                # Fills while the connection was down were never pushed: read them.
                with contextlib.suppress(OrderFillError):
                    missed = await self.executions(from_=last_fill if last_fill > 0 else int(time.time() * 1000) - 3_600_000)
                    push(missed)

            def restored() -> None:
                arm()
                if name == "executions":
                    asyncio.ensure_future(read_missed())

            arm()
            return await stream.watch(
                self.id,
                name,  # type: ignore[arg-type]
                push,
                symbol=symbol,
                interval_ms=interval_ms,
                on_end=end,
                on_restored=restored,
            )

        def stopped() -> None:
            if timer is not None:
                timer.cancel()
            for task in list(resubscribing):
                task.cancel()
            self._feeds.discard(feed)

        feed: Feed[Any] = Feed(start, latest=latest, on_stop=stopped)
        self._feeds.add(feed)
        return feed
