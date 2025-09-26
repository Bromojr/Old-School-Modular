import asyncio
import time
from decimal import Decimal

from orders import OrderExecutor


class DummyOrder:
    def __init__(self, order_id="TEST-ORDER-1"):
        self.id = order_id


class DummyTradingClient:
    def __init__(self):
        self.submitted = []

    def submit_order(self, order_request):
        # Record minimal info and return a dummy order
        self.submitted.append(order_request)
        return DummyOrder(order_id=f"ORDER-{len(self.submitted)}")


class DummyStateManager:
    def __init__(self):
        self.current_position = "none"
        self.positions = {}
        self.scaling_backoff_until = 0
        self.initial_entry_in_progress = False
        self._pnl = Decimal("0")
        self.entry_records = []

    def update_position(self, symbol, side, qty):
        self.current_position = side
        self.positions[side] = {"qty": qty}

    async def update_total_profit_loss(self, realized_pnl):
        self._pnl += Decimal(realized_pnl)

    async def add_entry_record(self, record):
        self.entry_records.append(record)


class DummyConfig:
    SYMBOL = "MARA"
    QUANTITY = 100
    SCALING_AMOUNT = 10
    SCALING_ENABLED = True
    EXTENDED_HOURS_TRADING = True


async def get_current_price(symbol):
    return Decimal("10.00")


async def get_current_bid_ask(symbol):
    return (Decimal("9.99"), Decimal("10.01"))


async def get_desired_quantity():
    return Decimal("100")


def safe_decimal_conversion(val):
    return Decimal(str(val))


async def compute_realized_pnl(qty, price, side):
    return Decimal("0"), Decimal("0")


def current_timestamp():
    return "2025-01-01T00:00:00Z"


async def test_backoff_blocks_new_entries():
    trading_client = DummyTradingClient()
    config = DummyConfig()
    state = DummyStateManager()
    state.current_position = "long"
    state.positions["long"] = {"qty": 50}
    state.scaling_backoff_until = time.time() + 5

    executor = OrderExecutor(
        trading_client=trading_client,
        config=config,
        state_manager=state,
        logger=__import__("logging").getLogger("test"),
        get_current_price=get_current_price,
        get_current_bid_ask=get_current_bid_ask,
        get_desired_quantity=get_desired_quantity,
        safe_decimal_conversion=safe_decimal_conversion,
        order_rate_limit=0.01,
        is_shutdown_in_progress=lambda: False,
        compute_realized_pnl=compute_realized_pnl,
        current_timestamp=current_timestamp,
    )

    ok = await executor.place_order("MARA", 10, "buy")
    assert ok is False, "Order should be blocked by scaling backoff"


async def test_initial_entry_records_entry():
    trading_client = DummyTradingClient()
    config = DummyConfig()
    state = DummyStateManager()
    state.current_position = "none"
    state.initial_entry_in_progress = True

    executor = OrderExecutor(
        trading_client=trading_client,
        config=config,
        state_manager=state,
        logger=__import__("logging").getLogger("test"),
        get_current_price=get_current_price,
        get_current_bid_ask=get_current_bid_ask,
        get_desired_quantity=get_desired_quantity,
        safe_decimal_conversion=safe_decimal_conversion,
        order_rate_limit=0.0,
        is_shutdown_in_progress=lambda: False,
        compute_realized_pnl=compute_realized_pnl,
        current_timestamp=current_timestamp,
    )

    ok = await executor.place_order("MARA", 10, "buy")
    assert ok is True, "Initial entry should place an order"
    assert len(state.entry_records) == 1, "Entry record should be added"


async def test_extended_hours_converts_market_to_limit():
    trading_client = DummyTradingClient()
    config = DummyConfig()
    state = DummyStateManager()
    state.current_position = "none"
    state.initial_entry_in_progress = True

    executor = OrderExecutor(
        trading_client=trading_client,
        config=config,
        state_manager=state,
        logger=__import__("logging").getLogger("test"),
        get_current_price=get_current_price,
        get_current_bid_ask=get_current_bid_ask,
        get_desired_quantity=get_desired_quantity,
        safe_decimal_conversion=safe_decimal_conversion,
        order_rate_limit=0.0,
        is_shutdown_in_progress=lambda: False,
        compute_realized_pnl=compute_realized_pnl,
        current_timestamp=current_timestamp,
    )

    ok = await executor.place_order("MARA", 5, "buy", order_type="market")
    assert ok is True, "Order should succeed"
    # Ensure our dummy client saw a submission
    assert len(trading_client.submitted) == 1, "Exactly one order should be submitted"


# Note: Test runner defined later in file will be used to execute the full suite.
# The minimal runner below is intentionally removed to avoid executing a partial suite.

class DummyTradingClientFlaky:
    def __init__(self):
        self.submitted = []
        self.calls = 0

    def submit_order(self, order_request):
        self.calls += 1
        if self.calls == 1:
            raise Exception("transient error")
        self.submitted.append(order_request)
        return DummyOrder(order_id=f"ORDER-{len(self.submitted)}")


class Position:
    def __init__(self, side, qty):
        self.side = side
        self.qty = str(qty)
        self.qty_available = str(abs(qty))


class DummyTradingClientWithPosition:
    def __init__(self, side, qty):
        self.submitted = []
        self._pos = Position(side, qty)

    def get_open_position(self, symbol):
        return self._pos

    def submit_order(self, order_request):
        self.submitted.append(order_request)
        return DummyOrder(order_id=f"ORDER-{len(self.submitted)}")


async def test_sell_side_extended_hours():
    trading_client = DummyTradingClient()
    config = DummyConfig()
    state = DummyStateManager()
    state.current_position = "none"
    state.initial_entry_in_progress = True

    executor = OrderExecutor(
        trading_client=trading_client,
        config=config,
        state_manager=state,
        logger=__import__("logging").getLogger("test"),
        get_current_price=get_current_price,
        get_current_bid_ask=get_current_bid_ask,
        get_desired_quantity=get_desired_quantity,
        safe_decimal_conversion=safe_decimal_conversion,
        order_rate_limit=0.0,
        is_shutdown_in_progress=lambda: False,
        compute_realized_pnl=compute_realized_pnl,
        current_timestamp=current_timestamp,
    )

    ok = await executor.place_order("MARA", 5, "sell", order_type="market")
    assert ok is True
    assert len(trading_client.submitted) == 1


async def test_retry_then_success():
    trading_client = DummyTradingClientFlaky()
    config = DummyConfig()
    state = DummyStateManager()
    state.current_position = "none"

    executor = OrderExecutor(
        trading_client=trading_client,
        config=config,
        state_manager=state,
        logger=__import__("logging").getLogger("test"),
        get_current_price=get_current_price,
        get_current_bid_ask=get_current_bid_ask,
        get_desired_quantity=get_desired_quantity,
        safe_decimal_conversion=safe_decimal_conversion,
        order_rate_limit=0.0,
        is_shutdown_in_progress=lambda: False,
        compute_realized_pnl=compute_realized_pnl,
        current_timestamp=current_timestamp,
    )

    ok = await executor.place_order("MARA", 1, "buy", order_type="market")
    assert ok is True
    assert len(trading_client.submitted) == 1


async def test_is_close_bypasses_backoff():
    trading_client = DummyTradingClient()
    config = DummyConfig()
    state = DummyStateManager()
    state.current_position = "long"
    state.positions["long"] = {"qty": 50}
    state.scaling_backoff_until = time.time() + 5

    executor = OrderExecutor(
        trading_client=trading_client,
        config=config,
        state_manager=state,
        logger=__import__("logging").getLogger("test"),
        get_current_price=get_current_price,
        get_current_bid_ask=get_current_bid_ask,
        get_desired_quantity=get_desired_quantity,
        safe_decimal_conversion=safe_decimal_conversion,
        order_rate_limit=0.0,
        is_shutdown_in_progress=lambda: False,
        compute_realized_pnl=compute_realized_pnl,
        current_timestamp=current_timestamp,
    )

    ok = await executor.place_order("MARA", 50, "sell", is_close=True)
    assert ok is True
    assert len(trading_client.submitted) == 1


async def test_size_enforcement_caps_long():
    trading_client = DummyTradingClientWithPosition(side="long", qty=95)
    config = DummyConfig()
    state = DummyStateManager()
    state.current_position = "long"

    executor = OrderExecutor(
        trading_client=trading_client,
        config=config,
        state_manager=state,
        logger=__import__("logging").getLogger("test"),
        get_current_price=get_current_price,
        get_current_bid_ask=get_current_bid_ask,
        get_desired_quantity=get_desired_quantity,
        safe_decimal_conversion=safe_decimal_conversion,
        order_rate_limit=0.0,
        is_shutdown_in_progress=lambda: False,
        compute_realized_pnl=compute_realized_pnl,
        current_timestamp=current_timestamp,
    )

    ok = await executor.place_order("MARA", 10, "buy", order_type="market")
    assert ok is False, "Order should be rejected to prevent exceeding target"
    assert len(trading_client.submitted) == 0, "No order should be submitted when exceeding target"
    assert state.scaling_backoff_until > time.time(), "Backoff should be set after rejection"


async def test_size_enforcement_caps_short():
    trading_client = DummyTradingClientWithPosition(side="short", qty=95)
    config = DummyConfig()
    state = DummyStateManager()
    state.current_position = "short"

    executor = OrderExecutor(
        trading_client=trading_client,
        config=config,
        state_manager=state,
        logger=__import__("logging").getLogger("test"),
        get_current_price=get_current_price,
        get_current_bid_ask=get_current_bid_ask,
        get_desired_quantity=get_desired_quantity,
        safe_decimal_conversion=safe_decimal_conversion,
        order_rate_limit=0.0,
        is_shutdown_in_progress=lambda: False,
        compute_realized_pnl=compute_realized_pnl,
        current_timestamp=current_timestamp,
    )

    ok = await executor.place_order("MARA", 10, "sell", order_type="market")
    assert ok is False, "Order should be rejected to prevent exceeding target"
    assert len(trading_client.submitted) == 0, "No order should be submitted when exceeding target"
    assert state.scaling_backoff_until > time.time(), "Backoff should be set after rejection"


async def test_close_position_basic_long():
    trading_client = DummyTradingClientWithPosition(side="long", qty=20)
    config = DummyConfig()
    state = DummyStateManager()
    state.current_position = "long"
    state.positions["long"] = {"qty": 20}

    executor = OrderExecutor(
        trading_client=trading_client,
        config=config,
        state_manager=state,
        logger=__import__("logging").getLogger("test"),
        get_current_price=get_current_price,
        get_current_bid_ask=get_current_bid_ask,
        get_desired_quantity=get_desired_quantity,
        safe_decimal_conversion=safe_decimal_conversion,
        order_rate_limit=0.0,
        is_shutdown_in_progress=lambda: False,
        compute_realized_pnl=compute_realized_pnl,
        current_timestamp=current_timestamp,
    )

    ok, realized, capture = await executor.close_position("MARA", "long")
    assert ok is True
    assert len(trading_client.submitted) == 1


async def test_close_position_no_position():
    trading_client = DummyTradingClient()  # No get_open_position implemented; treated as none
    config = DummyConfig()
    state = DummyStateManager()
    state.current_position = "none"

    executor = OrderExecutor(
        trading_client=trading_client,
        config=config,
        state_manager=state,
        logger=__import__("logging").getLogger("test"),
        get_current_price=get_current_price,
        get_current_bid_ask=get_current_bid_ask,
        get_desired_quantity=get_desired_quantity,
        safe_decimal_conversion=safe_decimal_conversion,
        order_rate_limit=0.0,
        is_shutdown_in_progress=lambda: False,
        compute_realized_pnl=compute_realized_pnl,
        current_timestamp=current_timestamp,
    )

    ok, realized, capture = await executor.close_position("MARA", "long")
    assert ok is True, "Returning True is acceptable when nothing to close"
    assert realized is None and capture is None


# Extend the simple runner to include the new tests
async def main():
    try:
        await test_backoff_blocks_new_entries()
        print("✓ backoff test passed")
        await test_initial_entry_records_entry()
        print("✓ initial entry test passed")
        await test_extended_hours_converts_market_to_limit()
        print("✓ extended hours conversion test passed")
        await test_sell_side_extended_hours()
        print("✓ sell-side extended hours test passed")
        await test_retry_then_success()
        print("✓ retry then success test passed")
        await test_is_close_bypasses_backoff()
        print("✓ is_close bypass backoff test passed")
        await test_size_enforcement_caps_long()
        print("✓ size enforcement (long) test passed")
        await test_size_enforcement_caps_short()
        print("✓ size enforcement (short) test passed")
        await test_close_position_basic_long()
        print("✓ close_position basic (long) test passed")
        await test_close_position_no_position()
        print("✓ close_position no-position test passed")
        print("\nAll OrderExecutor tests passed!")
    except AssertionError as e:
        print("TEST FAILURE:", e)
        raise


if __name__ == "__main__":
    asyncio.run(main())
