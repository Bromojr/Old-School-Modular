import asyncio
import time
from decimal import Decimal, ROUND_DOWN, ROUND_HALF_UP
from typing import Callable, Optional

from alpaca.trading.requests import MarketOrderRequest, LimitOrderRequest
from alpaca.trading.enums import OrderSide, TimeInForce


class OrderExecutor:
    """Encapsulates order submission with rate limiting, scaling backoff, and idempotency guards.

    Also provides basic position-closing helpers so close flows can be centralized.
    """

    def __init__(
        self,
        trading_client,
        config,
        state_manager,
        logger,
        get_current_price: Callable[[str], asyncio.Future],
        get_current_bid_ask: Callable[[str], asyncio.Future],
        get_desired_quantity: Callable[[], asyncio.Future],
        safe_decimal_conversion: Callable[[object], Decimal],
        order_rate_limit: float,
        is_shutdown_in_progress: Callable[[], bool],
        compute_realized_pnl: Callable[[Decimal, Optional[Decimal], str], asyncio.Future],
        current_timestamp: Callable[[], str],
    ):
        self.trading_client = trading_client
        self.config = config
        self.state_manager = state_manager
        self.logger = logger
        self.get_current_price = get_current_price
        self.get_current_bid_ask = get_current_bid_ask
        self.get_desired_quantity = get_desired_quantity
        self.safe_decimal_conversion = safe_decimal_conversion
        self.ORDER_RATE_LIMIT = order_rate_limit
        self.is_shutdown_in_progress = is_shutdown_in_progress
        self.compute_realized_pnl = compute_realized_pnl
        self.current_timestamp = current_timestamp
        # Local rate-limit counters (moved from globals)
        self.last_order_time = 0.0
        self.orders_this_hour = 0

    async def place_order(
        self,
        symbol,
        qty,
        side,
        order_type: str = "market",
        limit_price=None,
        is_close: bool = False,
        custom_offset=None,
        is_scaling_order: bool = False,
        return_order: bool = False,
        compute_close_pnl: bool = True,
    ) -> bool:
        order = None
        logger = self.logger
        config = self.config
        state_manager = self.state_manager
        trading_client = self.trading_client
        safe_decimal_conversion = self.safe_decimal_conversion
        DecimalConv = safe_decimal_conversion

        # Respect shutdown
        if not is_close and self.is_shutdown_in_progress():
            logger.warning(f"Blocking new {side} order during shutdown: {qty} {symbol}")
            return False

        # Initial entry note
        is_initial_entry = state_manager.current_position == "none" and not is_close
        if is_initial_entry and getattr(config, 'SCALING_ENABLED', False) and getattr(state_manager, "initial_entry_in_progress", False):
            logger.info(f"Processing initial entry with scaling: {qty} {symbol} via {side.upper()} order")

        # Scaling backoff check
        current_time = time.time()
        backoff_until = getattr(state_manager, "scaling_backoff_until", 0) or 0
        if backoff_until > current_time and not is_close:
            backoff_remaining = int(backoff_until - current_time)
            logger.debug(f"Scaling backoff active, {backoff_remaining}s remaining. Skipping order.")
            return False

        # Target quantity
        try:
            target_qty = await self.get_desired_quantity()
        except Exception as e:
            logger.error(f"Error getting desired quantity: {e}")
            target_qty = Decimal("0")

        # Current position from Alpaca
        try:
            loop = asyncio.get_running_loop()
            current_position = None
            try:
                current_position = await loop.run_in_executor(
                    None, lambda: trading_client.get_open_position(symbol)
                )
            except Exception:
                pass

            current_qty = Decimal("0")
            if current_position is not None:
                current_qty = abs(DecimalConv(current_position.qty))
                if is_close:
                    available_qty = abs(DecimalConv(getattr(current_position, 'qty_available', current_position.qty)))
                    if DecimalConv(qty) > available_qty:
                        logger.warning(f"Adjusting exit order: requested {qty} > available {available_qty}")
                        qty = str(available_qty)
                if side.lower() == "buy" and current_position.side.lower() == "long":
                    new_total = current_qty + DecimalConv(qty)
                    if new_total > target_qty:
                        if new_total - target_qty <= Decimal("1"):
                            adjusted_qty = target_qty - current_qty
                            if adjusted_qty <= 0:
                                logger.info(f"Target {target_qty} already reached for BUY.")
                                state_manager.scaling_backoff_until = time.time() + 60
                                return False
                            logger.info(f"Adjusting order from {qty} -> {adjusted_qty}")
                            qty = adjusted_qty
                        else:
                            logger.info(f"Target {target_qty} already reached for BUY.")
                            state_manager.scaling_backoff_until = time.time() + 60
                            return False
                elif side.lower() == "sell" and current_position.side.lower() == "short":
                    new_total = current_qty + DecimalConv(qty)
                    if new_total > target_qty:
                        if new_total - target_qty <= Decimal("1"):
                            adjusted_qty = target_qty - current_qty
                            if adjusted_qty <= 0:
                                logger.info(f"Target {target_qty} already reached for SELL.")
                                state_manager.scaling_backoff_until = time.time() + 60
                                return False
                            logger.info(f"Adjusting order from {qty} -> {adjusted_qty}")
                            qty = adjusted_qty
                        else:
                            logger.info(f"Target {target_qty} already reached for SELL.")
                            state_manager.scaling_backoff_until = time.time() + 60
                            return False
        except Exception as e:
            logger.error(f"Error checking current position: {e}")

        # Normalize qty, min 1 share
        qty = DecimalConv(qty).quantize(Decimal("1"), rounding=ROUND_DOWN)
        if qty <= 0:
            logger.warning(f"Order quantity {qty} too small.")
            return False

        # Rate limiting
        now = time.time()
        if now - self.last_order_time < self.ORDER_RATE_LIMIT:
            wait_time = self.ORDER_RATE_LIMIT - (now - self.last_order_time)
            logger.info(f"Rate limiting - waiting {wait_time:.2f}s before placing order")
            await asyncio.sleep(wait_time)
        self.last_order_time = time.time()
        self.orders_this_hour += 1

        # Log order prep
        order_desc = f"{side} order for {qty} shares of {symbol}"
        if order_type.lower() == "limit":
            order_desc += f" at ${limit_price}"
        logger.info(f"Preparing to place {order_desc}" + (" (closing order)" if is_close else ""))

        # Final position validation and scaling-size enforcement
        if not is_close and state_manager.current_position != "none":
            try:
                max_allowed = Decimal(str(config.QUANTITY))
                scaling_amount = Decimal(str(config.SCALING_AMOUNT))
                loop = asyncio.get_running_loop()
                try:
                    api_position = await asyncio.wait_for(
                        loop.run_in_executor(None, lambda: trading_client.get_open_position(symbol)),
                        timeout=2.0,
                    )
                    current_position_qty = abs(DecimalConv(api_position.qty))
                    original_qty = Decimal(str(qty))
                    potential_position_size = current_position_qty + original_qty
                    remaining_allowed = max_allowed - current_position_qty
                    if potential_position_size > max_allowed:
                        if remaining_allowed < scaling_amount:
                            adjusted_qty = remaining_allowed
                            logger.warning(f"Final scaling order: adjust {qty}->{adjusted_qty} to reach {max_allowed}")
                        else:
                            if is_scaling_order:
                                adjusted_qty = min(scaling_amount, remaining_allowed)
                                logger.warning(f"Enforce scaling increment: {qty}->{adjusted_qty}")
                            else:
                                adjusted_qty = remaining_allowed
                                logger.warning(f"Cap order: {qty}->{adjusted_qty} (avoid exceeding max)")
                        if adjusted_qty <= 0:
                            logger.error("Order would exceed maximum position size, cancelling")
                            return False
                        qty = adjusted_qty
                    elif is_scaling_order and original_qty != scaling_amount and remaining_allowed >= scaling_amount:
                        qty = scaling_amount
                        logger.warning(f"Enforcing scaling order size: {original_qty}->{qty}")
                except Exception as e:
                    logger.warning(f"Error in pre-order position validation: {e}")
            except Exception as e:
                logger.error(f"Error in final position validation: {e}")

        # Extended hours: convert market to limit
        if getattr(config, 'EXTENDED_HOURS_TRADING', False) and order_type.lower() == "market":
            logger.info("Converting market order to limit for extended hours trading")
            order_type = "limit"
            if limit_price is None:
                current_price = await self.get_current_price(symbol)
                if current_price is None:
                    logger.error("Cannot get current price for limit order in extended hours")
                    return False
                try:
                    bid, ask = await self.get_current_bid_ask(symbol)
                    if side.lower() == "buy":
                        base_price = ask if ask > 0 else current_price
                        limit_price = (DecimalConv(base_price) + Decimal("0.01")).quantize(Decimal("0.01"), rounding=ROUND_HALF_UP)
                    else:
                        base_price = bid if bid > 0 else current_price
                        limit_price = (DecimalConv(base_price) - Decimal("0.01")).quantize(Decimal("0.01"), rounding=ROUND_HALF_UP)
                    limit_price = float(limit_price)
                    logger.info(f"Using limit price: ${limit_price} based on bid/ask prices")
                except Exception as e:
                    logger.warning(f"Error getting bid/ask prices: {e}, falling back to current price")
                    if side.lower() == "buy":
                        limit_price = (DecimalConv(current_price) + Decimal("0.01")).quantize(Decimal("0.01"), rounding=ROUND_HALF_UP)
                    else:
                        limit_price = (DecimalConv(current_price) - Decimal("0.01")).quantize(Decimal("0.01"), rounding=ROUND_HALF_UP)
                    limit_price = float(limit_price)
                    logger.info(f"Using current price as limit price: ${limit_price}")

        # Build order request
        if order_type.lower() == "market":
            order_request = MarketOrderRequest(
                symbol=symbol,
                qty=float(qty),
                side=OrderSide.BUY if side.lower() == "buy" else OrderSide.SELL,
                time_in_force=TimeInForce.DAY,
            )
        elif order_type.lower() == "limit" and limit_price is not None:
            if isinstance(limit_price, float):
                limit_price = Decimal(str(limit_price)).quantize(Decimal("0.01"), rounding=ROUND_HALF_UP)
            order_request = LimitOrderRequest(
                symbol=symbol,
                qty=float(qty),
                side=OrderSide.BUY if side.lower() == "buy" else OrderSide.SELL,
                time_in_force=TimeInForce.DAY,
                limit_price=float(limit_price),
            )
            if getattr(config, 'EXTENDED_HOURS_TRADING', False):
                order_request.extended_hours = True
        else:
            logger.error(f"Invalid order type: {order_type}")
            return False

        # Submit with retries
        max_retries = 3
        backoff_factor = 1
        for attempt in range(max_retries):
            try:
                loop = asyncio.get_running_loop()
                def submit_order_safely():
                    try:
                        return trading_client.submit_order(order_request)
                    except Exception as e:
                        logger.error(f"Error in order submission: {e}")
                        raise
                order = await loop.run_in_executor(None, submit_order_safely)
                logger.info(f"Order placed: {order_desc} (ID: {order.id})")
                if is_initial_entry and getattr(config, 'SCALING_ENABLED', False):
                    logger.info(f"Initial entry placed with scaling. {qty}/{target_qty} ({float(qty/target_qty*100):.1f}%)")
                if is_close:
                    if compute_close_pnl:
                        realized_pnl, capture_pct = await self.compute_realized_pnl(qty, await self.get_current_price(symbol), side)
                        await state_manager.update_total_profit_loss(realized_pnl)
                        logger.info(f"Realized PnL for close: ${float(realized_pnl):.2f} (Captured: {float(capture_pct):.2f}%)")
                else:
                    state_manager.update_position(symbol, "long" if side.lower()=="buy" else "short", float(qty) if side.lower()=="buy" else -float(qty))
                    current_price = await self.get_current_price(symbol)
                    record = {"side": ("long" if side.lower()=="buy" else "short"), "price": current_price, "qty": float(qty), "timestamp": self.current_timestamp(), "order_id": order.id}
                    await state_manager.add_entry_record(record)
                return order if return_order else True
            except Exception as e:
                msg = str(e).lower()
                if "insufficient buying power" in msg:
                    logger.error(f"Insufficient buying power for {order_desc}: {e}")
                    return False
                if "position size to be over max position size" in msg:
                    logger.error(f"Order would exceed max position size: {e}")
                    return False
                if attempt < max_retries - 1:
                    wait_time = backoff_factor * (2 ** attempt)
                    logger.warning(f"Order failed (attempt {attempt+1}/{max_retries}): {e}. Retrying in {wait_time}s.")
                    await asyncio.sleep(wait_time)
                else:
                    logger.error(f"Order placement failed after {max_retries} attempts: {e}")
                    return False
        return False

    async def close_position(
        self,
        symbol: str,
        position_type: str,
    ) -> tuple[bool, Optional[Decimal], Optional[Decimal]]:
        """Basic close helper: determines available qty from API and submits a closing order.

        Returns (success, realized_pnl, capture_pct). Uses market orders during regular
        hours; if EXTENDED_HOURS_TRADING is enabled, converts market to limit internally.
        This is a minimal, robust path intended to be used by higher-level exit flows.
        """
        logger = self.logger
        state_manager = self.state_manager
        DecimalConv = self.safe_decimal_conversion
        side = "sell" if position_type.lower() == "long" else "buy"

        # Determine available qty from API (safest source)
        qty = Decimal("0")
        try:
            loop = asyncio.get_running_loop()
            api_position = await loop.run_in_executor(
                None, lambda: self.trading_client.get_open_position(symbol)
            )
            if api_position is not None:
                qty = abs(DecimalConv(getattr(api_position, "qty_available", api_position.qty)))
        except Exception as e:
            logger.warning(f"Error fetching open position for close: {e}")

        if qty <= 0:
            logger.info(f"No {position_type} position found for {symbol} to close.")
            # Best-effort sync hook by caller is recommended
            return True, None, None

        # Ensure entry records exist for PnL calc
        if not getattr(state_manager, "entry_records", []):
            logger.warning("No entry records present before close; PnL may be approximate.")

        # Submit closing order via centralized path
        ok = await self.place_order(
            symbol=symbol,
            qty=qty,
            side=side,
            order_type="market",
            is_close=True,
        )
        if not ok:
            return False, None, None

        # Compute realized PnL using provided callback
        try:
            price = await self.get_current_price(symbol)
            realized_pnl, capture_pct = await self.compute_realized_pnl(qty, price, side)
            await state_manager.update_total_profit_loss(realized_pnl)
            # Store for external logging if caller inspects state
            state_manager.last_realized_pnl = realized_pnl
            state_manager.last_capture_pct = capture_pct
            return True, realized_pnl, capture_pct
        except Exception as e:
            logger.error(f"Error computing realized PnL after close: {e}")
            return True, None, None

