import asyncio
from typing import Tuple

from alpaca.trading.client import TradingClient
from alpaca.data.historical import StockHistoricalDataClient


async def create_alpaca_clients(api_key: str, api_secret: str, paper: bool = True) -> Tuple[TradingClient, StockHistoricalDataClient]:
    """
    Create Alpaca trading and historical data clients asynchronously using a thread executor.
    """
    loop = asyncio.get_running_loop()
    trading_client = await loop.run_in_executor(
        None, lambda: TradingClient(api_key, api_secret, paper=paper)
    )
    historical_data_client = await loop.run_in_executor(
        None, lambda: StockHistoricalDataClient(api_key, api_secret)
    )
    return trading_client, historical_data_client

