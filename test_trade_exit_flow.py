import asyncio
from decimal import Decimal

# Import the trade module we want to test
import trade as trade_mod


class DummyOrder:
    def __init__(self, order_id="DUMMY-1"):
        self.id = order_id


class DummyPosition:
    def __init__(self, side: str, qty: int, qty_available: int):
        self.side = side
        self.qty = str(qty)
        self.qty_available = str(qty_available)


class DummyTradingClient:
    def __init__(self, pos: DummyPosition):
        self._pos = pos
        self.close_calls = 0

    def get_open_position(self, symbol):
        # Always return the same position object
        return self._pos

    def close_position(self, symbol):
        self.close_calls += 1
        return {"status": "ok", "symbol": symbol}


class DummyStateManager:
    def __init__(self):
        self.current_position = "long"
        self.positions = {"long": {"qty": 10, "buy_price": 10.0}}
        self.entry_records = [
            {"side": "long", "price": 10.0, "qty": 10.0, "timestamp": "t", "order_id": "x"}
        ]
        self.cumulative_realized_pnl = Decimal("0")

    async def clear_entry_records(self):
        self.entry_records.clear()

    async def add_entry_record(self, record):
        self.entry_records.append(record)


class DummyConfig:
    SYMBOL = "MARA"
    USE_PEGGED_ORDERS = False
    EXTENDED_HOURS_TRADING = True
    PEGGED_ORDER_OFFSET = Decimal("0.01")


async def async_noop(*args, **kwargs):
    return None


async def test_close_position_qty_available_zero_cancels_and_cleans():
    # Setup: qty_available=0 with an existing position; active exit orders exist
    pos = DummyPosition(side="long", qty=10, qty_available=0)
    trading_client = DummyTradingClient(pos)

    # Monkeypatch globals inside trade module
    trade_mod.trading_client = trading_client
    trade_mod.state_manager = DummyStateManager()
    trade_mod.config = DummyConfig()

    # Track calls
    calls = {"cancel": 0, "active_exit_orders": 0}

    async def fake_get_active_exit_orders(symbol, side):
        calls["active_exit_orders"] += 1
        # Return two dummy orders to be cancelled
        return [DummyOrder("A1"), DummyOrder("B2")]

    async def fake_cancel_order(order_id):
        calls["cancel"] += 1
        # Do not change qty_available so we exercise the early clean-up return path
        return None

    # Monkeypatch helpers
    trade_mod.get_active_exit_orders = fake_get_active_exit_orders
    trade_mod.cancel_order = fake_cancel_order

    # Avoid real sync work
    trade_mod.sync_positions = async_noop

    ok, realized, capture = await trade_mod.close_position("MARA", "long")

    # Validate: we attempted to cancel the blocking orders and returned success tuple
    assert ok is True, "Expected success when no shares available after cancellations"
    assert realized is None and capture is None
    assert calls["active_exit_orders"] >= 1, "Should query active exit orders"
    assert calls["cancel"] == 2, "Should attempt to cancel both blocking orders"

async def test_close_position_qty_available_releases_then_api_close():
    # Setup: qty_available=0 initially, but cancellations release to full qty
    pos = DummyPosition(side="long", qty=10, qty_available=0)
    trading_client = DummyTradingClient(pos)

    # Monkeypatch globals inside trade module
    trade_mod.trading_client = trading_client
    trade_mod.state_manager = DummyStateManager()
    trade_mod.config = DummyConfig()

    calls = {"cancel": 0, "active_exit_orders": 0}

    async def fake_get_active_exit_orders(symbol, side):
        calls["active_exit_orders"] += 1
        return [DummyOrder("A1")]

    async def fake_cancel_order(order_id):
        calls["cancel"] += 1
        # Simulate shares being released after cancel
        trading_client._pos.qty_available = trading_client._pos.qty
        return None

    # Force regular-hours API-close path
    async def fake_get_extended_hours_state():
        return ("closed", "")

    async def fake_get_market_state():
        return ("open", "")

    trade_mod.get_active_exit_orders = fake_get_active_exit_orders
    trade_mod.cancel_order = fake_cancel_order
    trade_mod.get_extended_hours_state = fake_get_extended_hours_state
    trade_mod.get_market_state = fake_get_market_state
    trade_mod.sync_positions = async_noop

    ok, realized, capture = await trade_mod.close_position("MARA", "long")

    assert ok is True
    assert trading_client.close_calls == 1, "Expected API close_position to be called once"
    assert calls["active_exit_orders"] >= 1 and calls["cancel"] == 1



async def main():
    await test_close_position_qty_available_zero_cancels_and_cleans()
    print("\u2713 close_position qty_available=0 path test passed")
    await test_close_position_qty_available_releases_then_api_close()
    print("\u2713 close_position qty_available releases then API close test passed")


if __name__ == "__main__":
    asyncio.run(main())

