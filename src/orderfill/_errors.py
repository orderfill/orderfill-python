"""One error type, carrying the server's own code and hint.

The hint is there because an agent reading an error should be able to fix itself
without going and reading the docs. When the API says a symbol is not available,
it also says which call lists the ones that are.
"""

from __future__ import annotations

from typing import Any

#: Codes worth trying again (spec §7). By code, not by status: a 501
#: ``not_supported`` is a server status that no number of retries will change.
RETRYABLE = frozenset({"rate_limited", "internal", "upstream_failed", "network", "timeout"})


class OrderFillError(Exception):
    """Anything the API refused, or a request that never reached it (``code == "network"``)."""

    def __init__(
        self,
        code: str,
        message: str,
        status: int,
        details: Any = None,
        request_id: str | None = None,
    ) -> None:
        super().__init__(message)
        self.code = code
        self.message = message
        self.status = status
        self.details = details
        self.request_id = request_id
        hint = details.get("hint") if isinstance(details, dict) else None
        #: Present on the errors a caller can act on. Show it to the user as it is.
        self.hint: str | None = hint if isinstance(hint, str) else None

    @property
    def retryable(self) -> bool:
        return self.code in RETRYABLE

    def __repr__(self) -> str:
        return f"OrderFillError(code={self.code!r}, status={self.status}, message={self.message!r})"
