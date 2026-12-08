"""Connect an account, check an order, place it, read it back.

    ORDERFILL_API_KEY=of_live_… MT5_LOGIN=… MT5_PASSWORD=… MT5_SERVER=Exness-MT5Trial9 \\
        python examples/first_order.py
"""

import asyncio
import os

from orderfill import OrderFill, OrderFillError


async def main() -> None:
    async with OrderFill(token=os.environ["ORDERFILL_API_KEY"]) as client:
        # Adds the account and waits (20–40 s on a cold start) until it can trade.
        gold = await client.connect(
            login=os.environ["MT5_LOGIN"], password=os.environ["MT5_PASSWORD"], server=os.environ["MT5_SERVER"]
        )
        if gold.notice is not None:
            print(gold.notice)  # saved, but it cannot connect yet: tell your user

        check = await gold.check_order("XAUUSD", "buy", 0.01)
        print("margin needed:", check.margin, check.message)

        try:
            result = await gold.place_order("XAUUSD", "buy", 0.01)
            if not result.ok:
                print("the broker declined:", result.message)
        except OrderFillError as error:
            print(error.code, error, error.hint)
            raise

        for position in await gold.positions():
            # `symbol` is what you sent; `broker_symbol` is what your broker calls it.
            print(position.ticket, position.symbol, position.broker_symbol, position.profit)


asyncio.run(main())
