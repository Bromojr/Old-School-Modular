import asyncio
import logging
from collections import deque
from decimal import Decimal

logger = logging.getLogger("Bot Algo")


class StateManager:
    """Manage shared trading state with basic locking and shutdown awareness.

    on_position_entry: optional callback invoked when a new position entry is recognized.
    Signature: (symbol: str, entry_price: float, quantity: float, side: str, capital_used: float) -> None
    """

    def __init__(self, on_position_entry=None):
        self._lock = asyncio.Lock()
        self.on_position_entry = on_position_entry
        self.current_position = "none"  # none, long, short
        self.positions = {}
        self.entry_records = []  # List to store entry records
        self.last_entry_time = None
        self.last_exit_time = None
        self.cumulative_realized_pnl = Decimal("0")
        self.unrealized_pnl = Decimal("0")
        self.recent_fills = deque(maxlen=10)
        self.is_shutting_down = False
        self.peak_unrealized_pnl = Decimal("0")
        self.last_realized_pnl = None
        self.last_capture_pct = None
        self.avg_entry_price = Decimal("0")
        # Entry/exit gating flag (centralized here to reduce race conditions)
        self.allow_new_entries = True
        # Centralized scaling flags
        self.scaling_order_active = False
        self.scaling_backoff_until = 0.0
        self.initial_entry_in_progress = False

    async def mark_shutdown_initiated(self):
        try:
            self.is_shutting_down = True
            logger.info("State manager marked as shutting down - will prevent new orders and state changes")
            return True
        except Exception as e:
            logger.error(f"Failed to mark shutdown state: {e}")
            self.is_shutting_down = True
            return False

    async def clear_entry_records(self):
        if self.is_shutting_down:
            logger.warning("Skipping entry record clearing during shutdown")
            return
        try:
            async with asyncio.timeout(1.0):
                async with self._lock:
                    self.entry_records = []
        except asyncio.TimeoutError:
            logger.error("Timeout acquiring lock for clear_entry_records during shutdown")
        except Exception as e:
            logger.error(f"Error in clear_entry_records: {e}")

    async def add_entry_record(self, record):
        if self.is_shutting_down:
            logger.warning("Skipping entry record addition during shutdown")
            return
        try:
            async with asyncio.timeout(1.0):
                async with self._lock:
                    self.entry_records.append(record)
                    logger.debug(f"Entry records after new addition: {self.entry_records}")
        except asyncio.TimeoutError:
            logger.error("Timeout acquiring lock for add_entry_record during shutdown")
        except Exception as e:
            logger.error(f"Error in add_entry_record: {e}")

    async def get_total_entry_qty(self):
        if self.is_shutting_down:
            total_qty = Decimal("0")
            try:
                for record in self.entry_records:
                    total_qty += Decimal(str(record.get("qty", 0)))
                return total_qty
            except Exception as e:
                logger.error(f"Error in get_total_entry_qty during shutdown: {e}")
                return Decimal("0")
        try:
            async with asyncio.timeout(1.0):
                async with self._lock:
                    total_qty = Decimal("0")
                    for record in self.entry_records:
                        total_qty += Decimal(str(record.get("qty", 0)))
                    return total_qty
        except asyncio.TimeoutError:
            logger.error("Timeout acquiring lock for get_total_entry_qty - falling back to direct calculation")
            total_qty = Decimal("0")
            try:
                for record in self.entry_records:
                    total_qty += Decimal(str(record.get("qty", 0)))
                return total_qty
            except Exception:
                return Decimal("0")
        except Exception as e:
            logger.error(f"Error in get_total_entry_qty: {e}")
            return Decimal("0")

    async def get_entry_records(self):
        if self.is_shutting_down:
            try:
                return list(self.entry_records)
            except Exception as e:
                logger.error(f"Error in get_entry_records during shutdown: {e}")
                return []
        try:
            async with asyncio.timeout(1.0):
                async with self._lock:
                    return list(self.entry_records)
        except asyncio.TimeoutError:
            logger.error("Timeout acquiring lock for get_entry_records - falling back to direct read")
            try:
                return list(self.entry_records)
            except Exception:
                return []
        except Exception as e:
            logger.error(f"Error in get_entry_records: {e}")
            return []

    async def update_total_profit_loss(self, amount):
        async with self._lock:
            # Avoid dependency on external conversion helper
            self.cumulative_realized_pnl += Decimal(str(amount))

    async def set_allow_new_entries(self, allowed: bool):
        try:
            async with self._lock:
                self.allow_new_entries = bool(allowed)
            logger.info(f"Allow new entries set to: {self.allow_new_entries}")
        except Exception as e:
            logger.error(f"Error setting allow_new_entries: {e}")

    async def get_allow_new_entries(self) -> bool:
        # Fast read when shutting down to avoid lock contention
        if self.is_shutting_down:
            return bool(self.allow_new_entries)
        try:
            async with asyncio.timeout(0.5):
                async with self._lock:
                    return bool(self.allow_new_entries)
        except Exception:
            return bool(self.allow_new_entries)

    def update_position(self, symbol, position_type, qty):
        """Update internal position snapshot and notify via callback with derived averages."""
        self.current_position = position_type
        if position_type == "long":
            if "long" not in self.positions:
                self.positions["long"] = {"qty": 0}
            self.positions["long"]["qty"] = self.positions["long"].get("qty", 0) + qty
        elif position_type == "short":
            if "short" not in self.positions:
                self.positions["short"] = {"qty": 0}
            self.positions["short"]["qty"] = self.positions["short"].get("qty", 0) + qty

        # If a callback is provided and this is an additive entry, compute average entry price
        try:
            if self.on_position_entry and qty > 0:
                total_size = Decimal("0")
                total_value = Decimal("0")
                for record in self.entry_records:
                    record_qty = Decimal(str(record.get("qty", 0)))
                    record_price = Decimal(str(record.get("price", 0)))
                    total_size += record_qty
                    total_value += record_qty * record_price
                if total_size > Decimal("0"):
                    avg_entry_price = total_value / total_size
                    capital_used = Decimal(str(qty)) * avg_entry_price
                    # Invoke callback with floats for JSON/serialization friendliness
                    self.on_position_entry(
                        symbol,
                        float(avg_entry_price),
                        float(qty),
                        position_type,
                        float(capital_used),
                    )
        except Exception as e:
            logger.error(f"Error in update_position callback: {e}")
