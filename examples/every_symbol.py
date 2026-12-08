"""Trade an instrument no canonical name covers, by its broker name.

    ORDERFILL_API_KEY=of_live_… ACCOUNT_ID=… python examples/every_symbol.py "Some Index"
"""

import asyncio
import os
import sys

from orderfill import OrderFill


async def main(wanted: str) -> None:
    async with OrderFill(token=os.environ["ORDERFILL_API_KEY"]) as client:
        account = client.account(os.environ["ACCOUNT_ID"])

        # all=True lists everything the account has, including symbols with no
        # canonical name (canonical is None). q narrows it by either name.
        listing = await account.symbols(all=True, q=wanted)
        for s in listing.symbols:
            print(s.canonical or "(no canonical name)", "→", s.broker_symbol, "" if s.tradable else "(not tradable now)")

        exact = next((s for s in listing.symbols if s.broker_symbol == wanted and s.tradable), None)
        if exact is not None:
            # The broker's exact name is accepted. A near miss is refused, not guessed.
            print(await account.place_order(exact.broker_symbol, "buy", 0.01))


asyncio.run(main(sys.argv[1] if len(sys.argv) > 1 else ""))
