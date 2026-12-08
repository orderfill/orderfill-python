"""Live updates over one WebSocket.

Separate from :class:`OrderFill` on purpose: a script that only places an order
should not carry a socket and a reconnect loop.

Reconnects forever with capped, jittered backoff and re-subscribes to everything
it was watching, because a bot that silently stops seeing its own fills after a
network blip is worse than one that keeps trying. A rejected token is the one
thing it does not retry on its own: that will not fix itself (an explicit
:meth:`OrderFillStream.open` may try again). Spec §10.3.
"""

from __future__ import annotations

import asyncio
import contextlib
import json
import logging
import random
from collections.abc import Awaitable, Callable
from dataclasses import dataclass, field
from typing import Any

import websockets

from ._errors import OrderFillError
from ._types import AccountSnapshot, Execution, Order, Position, Quote, StreamName, decode_all

DEFAULT_URL = "wss://api.orderfill.trade/v1/ws"

_ITEMS: dict[str, type] = {
    "positions": Position,
    "orders": Order,
    "executions": Execution,
    "account": AccountSnapshot,
    "ticks": Quote,
}

#: Errors no retry will fix: the watch ends (spec §10.3).
FINAL_CODES = frozenset({"not_found", "forbidden", "unauthorized", "login_failed", "bad_request"})

Listener = Callable[[tuple[Any, ...]], Any]
_log = logging.getLogger("orderfill")


def backoff(attempt: int) -> float:
    """Full jitter from 0.5 s, doubling to a 30 s cap (spec §10.3)."""
    return float(min(30.0, random.random() * 0.5 * 2 ** min(attempt, 6)))


def _closed() -> OrderFillError:
    return OrderFillError("closed", "The client was closed", 0)


def _quiet(future: asyncio.Future[Any]) -> asyncio.Future[Any]:
    """Mark a future's exception as seen, so an unawaited failure is not logged at exit."""
    future.add_done_callback(lambda f: f.cancelled() or f.exception())
    return future


@dataclass
class _Watcher:
    listener: Listener
    on_end: Callable[[str], Any] | None = None
    on_restored: Callable[[], Any] | None = None


@dataclass
class _Watch:
    account_id: str
    stream: StreamName
    params: dict[str, Any]
    watchers: list[_Watcher] = field(default_factory=list)


class OrderFillStream:
    """Watch accounts over one socket::

        stream = OrderFillStream(token=os.environ["ORDERFILL_API_KEY"])
        stop = await stream.watch(account_id, "ticks", print, symbol="XAUUSD")

    ``on_status`` hears ``{"state": "connecting"|"ready"|"rejected"|"closed", ...}``;
    ``on_account_state(account_id, state)`` hears the engine session behind a watched
    account change (``DEGRADED``, ``READY``, ``FAILED``); ``on_error(exc)`` hears a listener
    that raised (the connection carries on; without it the error is logged).
    A socket that hears no frame for ``idle_timeout`` seconds (the server sends a heartbeat
    every 20 s) is closed and reconnected; a call over it fails with ``timeout`` after
    ``call_timeout`` seconds. 0 turns either off.
    """

    def __init__(
        self,
        token: str,
        *,
        url: str = DEFAULT_URL,
        on_status: Callable[[dict[str, Any]], Any] | None = None,
        on_account_state: Callable[[str, str], Any] | None = None,
        on_error: Callable[[BaseException], Any] | None = None,
        idle_timeout: float = 60.0,
        call_timeout: float = 60.0,
    ) -> None:
        self._token = token
        self._url = url
        self._on_status = on_status
        self._on_account_state = on_account_state
        self._on_error = on_error
        self._idle_timeout = idle_timeout
        self._call_timeout = call_timeout
        self._socket: Any = None
        self._next_id = 1
        self._pending: dict[int, asyncio.Future[Any]] = {}
        self._watching: dict[str, _Watch] = {}
        self._ready: asyncio.Future[None] | None = None
        self._runner: asyncio.Task[None] | None = None
        self._tasks: set[asyncio.Task[Any]] = set()
        self._closed = False
        self._rejected = False
        self._attempt = 0
        self._up = False
        # Restoring subscriptions is for reconnects; on the first connect, watch() is subscribing already.
        self._connected_before = False

    # ── connection ──────────────────────────────────────────────────────────

    async def open(self) -> None:
        """Open the socket, or wait for the open one. Safe to call repeatedly.

        After a rejected token the socket stays shut until you call this again.
        """
        if self._closed:
            raise _closed()
        if self._runner is None or self._runner.done():
            self._rejected = False
            self._ready = _quiet(asyncio.get_running_loop().create_future())
            self._runner = asyncio.create_task(self._run())
        assert self._ready is not None
        await asyncio.shield(self._ready)

    def _status(self, status: dict[str, Any]) -> None:
        self._safely(self._on_status, status)

    async def _run(self) -> None:
        loop = asyncio.get_running_loop()
        while not self._closed:
            self._attempt += 1
            self._status({"state": "connecting", "attempt": self._attempt})
            ready = self._ready
            try:
                # The token goes in the first message, never the URL, which proxies log.
                async with websockets.connect(self._url) as socket:
                    await socket.send(json.dumps({"jsonrpc": "2.0", "method": "auth", "params": {"token": self._token}}))
                    self._socket = socket
                    await self._serve(socket)
            except (OSError, websockets.WebSocketException, TimeoutError):
                pass
            finally:
                self._socket = None
                self._up = False
                for waiting in self._pending.values():
                    if not waiting.done():
                        waiting.set_exception(OrderFillError("network", "Connection closed", 0))
                self._pending.clear()
            if self._rejected or self._closed:
                return
            self._status({"state": "closed", "will_retry": True})
            # Whoever is waiting on this connection hears it failed; the next attempt gets a fresh future.
            if ready is not None and not ready.done():
                ready.set_exception(OrderFillError("network", "Could not connect", 0))
            self._ready = _quiet(loop.create_future())
            await asyncio.sleep(backoff(self._attempt))

    async def _serve(self, socket: Any) -> None:
        """Read frames until the socket ends. The attempt count resets once ready."""
        while True:
            try:
                raw = await asyncio.wait_for(socket.recv(), self._idle_timeout or None)
            except asyncio.TimeoutError:
                # Hearing nothing at all means the socket is dead without knowing it.
                await socket.close(4000, "idle")
                return
            try:
                frame = json.loads(raw)
            except ValueError:
                continue
            method = frame.get("method")
            params = frame.get("params") or {}
            if method == "connection.ready":
                self._attempt = 0
                self._up = True
                self._status({"state": "ready", "can_trade": bool(params.get("canTrade"))})
                if self._ready is not None and not self._ready.done():
                    self._ready.set_result(None)
                if self._connected_before:
                    for key in list(self._watching):
                        self._spawn(self._restore(key, 0))
                self._connected_before = True
            elif method == "connection.rejected":
                message = str(params.get("message", "Not authenticated"))
                self._status({"state": "rejected", "message": message})
                # A bad token will not fix itself: stop retrying and say why.
                self._rejected = True
                if self._ready is not None and not self._ready.done():
                    self._ready.set_exception(OrderFillError("unauthorized", message, 401))
                return
            elif method == "stream.data":
                self._deliver(params)
            elif method == "stream.end":
                self._ended(str(params.get("subscription", "")), str(params.get("reason", "ended")))
            elif method == "account.status":
                self._safely(self._on_account_state, str(params.get("accountId", "")), str(params.get("state", "")))
            elif isinstance(frame.get("id"), int):
                self._answer(frame)

    # ── delivery ────────────────────────────────────────────────────────────

    def _spawn(self, coro: Awaitable[Any]) -> None:
        task = asyncio.ensure_future(coro)
        self._tasks.add(task)
        task.add_done_callback(self._tasks.discard)
        task.add_done_callback(self._task_done)

    def _task_done(self, task: asyncio.Task[Any]) -> None:
        if not task.cancelled() and (error := task.exception()) is not None:
            self._report(error)

    def _report(self, error: BaseException) -> None:
        if self._on_error is not None:
            try:
                self._on_error(error)
            except Exception:  # noqa: BLE001 — nothing left to tell
                pass
        else:
            _log.error("orderfill: a stream listener raised", exc_info=error)

    def _safely(self, fn: Callable[..., Any] | None, *args: Any) -> None:
        """A listener's exception is the listener's problem, not the connection's."""
        if fn is None:
            return
        try:
            result = fn(*args)
        except Exception as error:  # noqa: BLE001
            self._report(error)
            return
        if asyncio.iscoroutine(result):
            self._spawn(result)

    def _deliver(self, params: dict[str, Any]) -> None:
        watch = self._watching.get(str(params.get("subscription", "")))
        if watch is None:
            return
        items: tuple[Any, ...] = decode_all(_ITEMS[watch.stream], params.get("items", []))
        for watcher in list(watch.watchers):
            self._safely(watcher.listener, items)

    def _answer(self, frame: dict[str, Any]) -> None:
        waiting = self._pending.pop(frame["id"], None)
        if waiting is None or waiting.done():
            return
        error = frame.get("error")
        if error is None:
            waiting.set_result(frame.get("result"))
            return
        data = error.get("data") or {}
        waiting.set_exception(
            OrderFillError(data.get("error", "internal"), error.get("message", "Call failed"), int(data.get("status", 0)), data.get("details"))
        )

    def _ended(self, key: str, reason: str) -> None:
        watch = self._watching.pop(key, None)
        if watch is None:
            return
        for watcher in watch.watchers:
            self._safely(watcher.on_end, reason)

    async def _restore(self, key: str, attempt: int) -> None:
        """Subscribe one watch again after a reconnect.

        A failure a retry can fix is retried on the reconnect schedule; only a final one
        ends the watch (ending on any failure turned a slow engine restart into a watch
        that never came back).
        """
        watch = self._watching.get(key)
        if watch is None or self._closed:
            return
        try:
            await self.call("subscribe", {"accountId": watch.account_id, "stream": watch.stream, "params": watch.params})
        except OrderFillError as error:
            if error.code in FINAL_CODES:
                self._ended(key, error.code)
            elif error.code in ("network", "closed"):
                pass  # the socket dropped again; its reconnect restores everything
            else:
                await asyncio.sleep(backoff(attempt + 1))
                await self._restore(key, attempt + 1)
            return
        for watcher in list(watch.watchers):
            self._safely(watcher.on_restored)

    # ── calls ───────────────────────────────────────────────────────────────

    async def call(self, method: str, params: dict[str, Any] | None = None) -> Any:
        """Any JSON-RPC method the socket exposes, for when you want one round trip.

        Fails with ``timeout`` after ``call_timeout`` seconds.
        """
        limit = self._call_timeout or None
        try:
            await asyncio.wait_for(self.open(), limit)
        except asyncio.TimeoutError:
            raise OrderFillError("timeout", f"{method} could not reach the socket", 0) from None
        socket = self._socket
        if socket is None:
            raise OrderFillError("network", "Not connected", 0)
        request_id = self._next_id
        self._next_id += 1
        answer: asyncio.Future[Any] = asyncio.get_running_loop().create_future()
        self._pending[request_id] = answer
        try:
            await socket.send(json.dumps({"jsonrpc": "2.0", "id": request_id, "method": method, "params": params or {}}))
            return await asyncio.wait_for(answer, limit)
        except asyncio.TimeoutError:
            raise OrderFillError("timeout", f"{method} had no answer", 0) from None
        except websockets.WebSocketException:
            raise OrderFillError("network", "Connection closed", 0) from None
        finally:
            self._pending.pop(request_id, None)

    @property
    def is_open(self) -> bool:
        """Connected and authenticated right now: a call would go straight out."""
        return self._socket is not None and self._up

    @staticmethod
    def _key(account_id: str, stream: str, symbol: str | None) -> str:
        # The server names a subscription the same way, so updates route back here.
        return f"{account_id}:{stream}" if symbol is None else f"{account_id}:{stream}:{symbol}"

    @staticmethod
    def _params(symbol: str | None, interval_ms: int | None) -> dict[str, Any]:
        return {k: v for k, v in {"symbol": symbol, "intervalMs": interval_ms}.items() if v is not None}

    async def watch(
        self,
        account_id: str,
        stream: StreamName,
        listener: Listener,
        *,
        symbol: str | None = None,
        interval_ms: int | None = None,
        on_end: Callable[[str], Any] | None = None,
        on_restored: Callable[[], Any] | None = None,
    ) -> Callable[[], Awaitable[None]]:
        """Call ``listener`` with each batch of updates. Returns an async function that stops it.

        ``ticks`` needs a ``symbol``. The listener may be a plain function or a coroutine
        function. The listener is registered before the subscribe call goes out, so an
        update that arrives in that window is not dropped. Watching the same stream twice
        shares one subscription; each stop function stops only its own watch.
        ``on_end(reason)`` hears the stream end for good (account removed, login refused,
        unsubscribed); ``on_restored()`` hears a resubscribe after a reconnect.
        """
        if stream == "ticks" and symbol is None:
            raise OrderFillError("bad_request", "the ticks stream needs a symbol", 400)
        params = self._params(symbol, interval_ms)
        key = self._key(account_id, stream, symbol)
        watcher = _Watcher(listener, on_end, on_restored)
        existing = self._watching.get(key)
        if existing is not None:
            existing.watchers.append(watcher)
        else:
            self._watching[key] = _Watch(account_id, stream, params, [watcher])
            try:
                await self.call("subscribe", {"accountId": account_id, "stream": stream, "params": params})
            except BaseException:
                self._watching.pop(key, None)
                raise

        async def stop() -> None:
            watch = self._watching.get(key)
            if watch is None or watcher not in watch.watchers:
                return
            watch.watchers.remove(watcher)
            if watch.watchers:
                return
            del self._watching[key]
            if self._socket is not None:
                with contextlib.suppress(OrderFillError):
                    await self.call("unsubscribe", {"subscription": key})

        return stop

    async def resubscribe(
        self, account_id: str, stream: StreamName, *, symbol: str | None = None, interval_ms: int | None = None
    ) -> None:
        """Subscribe a live watch again from scratch (a tick feed gone silent while its account is up).

        Its watchers stay; the server's first batch after it is the current state.
        """
        key = self._key(account_id, stream, symbol)
        if key not in self._watching:
            return
        with contextlib.suppress(OrderFillError):
            await self.call("unsubscribe", {"subscription": key})
        await self.call("subscribe", {"accountId": account_id, "stream": stream, "params": self._params(symbol, interval_ms)})

    async def close(self) -> None:
        """Stop, and stop reconnecting: a pending reconnect is cancelled too."""
        self._closed = True
        self._watching.clear()
        runner, socket = self._runner, self._socket
        self._socket = None
        if runner is not None:
            runner.cancel()
        for task in list(self._tasks):
            task.cancel()
        for waiting in self._pending.values():
            if not waiting.done():
                waiting.set_exception(_closed())
        self._pending.clear()
        if self._ready is not None and not self._ready.done():
            self._ready.set_exception(_closed())
        if socket is not None:
            with contextlib.suppress(Exception):
                await socket.close()
        if runner is not None:
            with contextlib.suppress(asyncio.CancelledError, Exception):
                await runner
