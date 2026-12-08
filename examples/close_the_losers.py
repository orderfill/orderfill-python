"""Close every losing position on one account.

    ORDERFILL_API_KEY=of_live_… ACCOUNT_ID=… python examples/close_the_losers.py
"""

import asyncio
import os

from orderfill import OrderFill


async def main() -> None:
    async with OrderFill(token=os.environ["ORDERFILL_API_KEY"]) as client:
        summary = await client.account(os.environ["ACCOUNT_ID"]).close_positions(filter="losing")
        print(f"closed {summary.closed} of {summary.requested}")

        # Pending closes were accepted by the broker and not yet confirmed. They are
        # not failures; look again in a moment rather than retrying them.
        if summary.pending:
            print("awaiting confirmation:", ", ".join(summary.pending))
        for failure in summary.failures:
            print(f"ticket {failure.ticket}: {failure.message}")


asyncio.run(main())
