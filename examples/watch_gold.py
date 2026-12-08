"""Stream gold prices for a minute instead of polling for them.

    ORDERFILL_API_KEY=of_live_… ACCOUNT_ID=… python examples/watch_gold.py
"""

import asyncio
import os

from orderfill import OrderFillStream, Quote


def show(quotes: tuple[Quote, ...]) -> None:
    for quote in quotes:
        print(quote.symbol, quote.bid, quote.ask)


async def main() -> None:
    stream = OrderFillStream(token=os.environ["ORDERFILL_API_KEY"])
    stop = await stream.watch(os.environ["ACCOUNT_ID"], "ticks", show, symbol="XAUUSD")
    await asyncio.sleep(60)
    await stop()
    await stream.close()


asyncio.run(main())
