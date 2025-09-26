"""
------------------------------------------------------------------------------------
This bot trades equities using aggregated 1‑minute bars that is scalable in config using a trend‑following strategy.
Entries are determined using MACD, TSI, or RSI (StochRSI) indicator signals (selectable via config).
Exits are managed by a trailing stop loss based on a fixed cent offset from the extreme (best) price reached during the position.
The bot continuously logs trade entries/exits, bar closures, current prices, PnL updates (with colored output), and signals
(including RSI K/D and overbought/oversold zone notifications). It supports extended hours trading by using Alpaca's market
data for price and position updates while locally calculating and monitoring the trailing stop. Each time the trailing stop threshold
is updated or hit, an INFO log is produced. Additionally, when extended hours trading is enabled, the bot treats pre‑market or
after‑hours as active trading sessions.
------------------------------------------------------------------------------------
"""

import os, asyncio, json, time, signal, uuid, sys, traceback, copy
import decimal
from datetime import datetime, timedelta, timezone
from decimal import Decimal, ROUND_HALF_UP, getcontext, ROUND_DOWN
from dotenv import load_dotenv, find_dotenv
from collections import deque
from functools import wraps

# Alpaca imports
from alpaca.trading.client import TradingClient
from alpaca.trading.enums import OrderSide, OrderType, TimeInForce
from alpaca.data.timeframe import TimeFrame, TimeFrameUnit
from alpaca.data.historical import StockHistoricalDataClient
from alpaca.data.requests import StockBarsRequest, StockLatestTradeRequest, StockLatestQuoteRequest
from alpaca.trading.requests import GetCalendarRequest, MarketOrderRequest

import numpy as np, pandas as pd, pytz, logging
from logging.handlers import TimedRotatingFileHandler
from contextlib import asynccontextmanager
import yaml
from colorama import Fore, Style
from transitions import Machine
import requests
from config import BotConfig
from indicators import calculate_tsi, calculate_stochrsi, calculate_macd
from clients import create_alpaca_clients
from state import StateManager
from orders import OrderExecutor


import shutil
import glob
import random
import math

# Set decimal precision
getcontext().prec = 10
BOT_ID = "Algo"

# ---------------- Global Constants ----------------
STATE_SYNC_THRESHOLD = 10  # seconds threshold to help stabilize PnL state sync
PNL_MISMATCH_THRESHOLD = Decimal(
    "1.00"
)  # dollars threshold for realized PnL discrepancies

# Create logs directory if it doesn't exist
LOGS_DIR = "logs"
if not os.path.exists(LOGS_DIR):
    os.makedirs(LOGS_DIR)


# Function to clean up old log files
def cleanup_old_logs(max_days=7):
    """Clean up log files older than the specified number of days"""
    try:
        current_time = time.time()
        max_age = max_days * 86400  # Convert days to seconds

        # Get all log files in the logs directory
        log_files = glob.glob(os.path.join(LOGS_DIR, "*.log"))
        log_files.extend(
            glob.glob(os.path.join(LOGS_DIR, "*.log.*"))
        )  # Include rotated logs

        for log_file in log_files:
            # Check file age
            file_time = os.path.getmtime(log_file)
            if current_time - file_time > max_age:
                os.remove(log_file)
                print(f"Removed old log file: {log_file}")
    except Exception as e:
        print(f"Error cleaning up logs: {e}")


# Call cleanup on startup
cleanup_old_logs()

# ---------------- Global Variables ----------------
trading_client = None  # TradingClient instance for Alpaca.
order_executor = None  # Orders executor encapsulating order submission/backoff
historical_data_client = None  # StockHistoricalDataClient instance.
pnl_manager = None  # PNL tracking manager instance
account = None  # Account info from Alpaca.
config = None  # Bot configuration (loaded from YAML)
initial_entry_done = False  # Tracks whether initial position has been established

aggregated_data = None  # Latest aggregated market data (pandas DataFrame).
cached_data = None  # Cache for raw market data.
last_fetch_data_time = 0
last_fetch_data_params = None
last_sync_positions_time = 0
last_update_time = 0
trade_history = []
initial_sync_done = False

# Order and state management globals:
trailing_stop = None
trailing_extreme = None
waiting_for_crossover = False
last_closed_side = None
in_overbought_zone = False
in_oversold_zone = False
trading_pause_until = 0
COOL_DOWN_PERIOD = 10

# Locks for state synchronization:
position_lock = asyncio.Lock()
shutdown_lock = asyncio.Lock()
state_lock = asyncio.Lock()
is_shutting_down = False

# Order update globals:
order_update_futures = {}
order_partial_updates = {}  # partial fill updates keyed by order id

# New flag to prevent overlapping scaling orders.


# New flag to indicate that indicator signals have warmed up.
signal_warmed_up = False

# Global set to track pending orders
orders_pending = set()

# Global counter for consecutive state sync discrepancies
discrepancy_counter = 0

# Global timestamp for throttling
last_pnl_update_time = 0
last_trailing_stop_update_time = 0

# Global backoff timer for scaling orders


# Constants:
ORDER_POLL_INTERVAL_SEC = 0.5
MINIMAL_SLEEP_INTERVAL = 0.1
CRITICAL_CACHE_TTL = 15  # Cache TTL in seconds
ORDER_RATE_LIMIT = 1.0  # seconds between orders
keep_fetching_data = True

# NEW: Global flag to suppress repeated no position warnings
NO_POSITION_WARNING_LOGGED = False

# Initialize global variables
# Trading strategy configuration

# Flag for first-time execution
initial_run = True

# Tasks dictionary
task_handles = {}

# Config file path
CONFIG_FILE = "Config.yaml"

# Global flags for shutdown control
shutdown_requested = False
shutdown_complete = False
background_tasks = []

# Add these global variables near the top of the file
api_failure_count = 0
API_FAILURE_THRESHOLD = 5
api_backoff_until = 0
NETWORK_TIMEOUT = 10  # seconds

# Add these global variables for heartbeat tracking
last_trading_signals_heartbeat = 0
last_pnl_heartbeat = 0
last_state_sync_heartbeat = 0
HEARTBEAT_INTERVAL = 60  # seconds

# Order rate limiting moved into orders.OrderExecutor

# Global flag to track initial entry placement from handle_trading_signals
# initial_entry_in_progress managed by StateManager


def log_no_position_warning(logger):
    """
    Logs a warning about no open API position only once per reset.
    """
    global NO_POSITION_WARNING_LOGGED
    if not NO_POSITION_WARNING_LOGGED:
        logger.warning(
            "Discrepancy: API reports no position while internal state is open."
        )
        NO_POSITION_WARNING_LOGGED = True


def reset_no_position_warning():
    """
    Resets the flag so that a new warning can be logged when a discrepancy occurs.
    """
    global NO_POSITION_WARNING_LOGGED
    NO_POSITION_WARNING_LOGGED = False


# ---------------- New: Debounced Logger ----------------
class DebouncedLogger:
    """
    A logger wrapper that debounces duplicate log messages.
    """

    def __init__(self, logger, debounce_interval=5.0):
        self.logger = logger
        self.default_debounce_interval = debounce_interval
        self.last_logged = {}

    def log(self, level, message, *args, key=None, debounce_interval=None, **kwargs):
        if debounce_interval is None:
            debounce_interval = self.default_debounce_interval
        if key is None:
            key = (level, message)
        now = time.time()
        last_time = self.last_logged.get(key, 0)
        if now - last_time >= debounce_interval:
            self.last_logged[key] = now
            self.logger.log(level, message, *args, **kwargs)


# ---------------- Updated aggregated_log Function ----------------
def aggregated_log(logger_obj, level, key, message, **kwargs):
    """
    Logs an aggregated message using the debounced logger.
    This function is now defined once across the module.
    """
    debounce = kwargs.pop("debounce_interval", kwargs.pop("min_interval", 5))
    debounced_logger.log(level, message, key=key, debounce_interval=debounce, **kwargs)


# ---------------- Helper Functions ----------------
def get_system_timestamp():
    now = datetime.now(pytz.timezone("America/New_York"))
    return now.strftime("%Y-%m-%d %H:%M:%S,") + f"{int(now.microsecond / 1000):03d}"


@asynccontextmanager
async def timeout_lock(lock, timeout=3, max_retries=3):
    retries = 0
    delay = 0.5
    acquired = False
    while retries < max_retries and not acquired:
        try:
            await asyncio.wait_for(lock.acquire(), timeout=timeout)
            acquired = True
        except asyncio.TimeoutError:
            logger.warning(
                "Failed to acquire lock on attempt %s/%s. Retrying in %.2f seconds.",
                retries + 1,
                max_retries,
                delay,
            )
            retries += 1
            await asyncio.sleep(delay)
            delay *= 2
    if not acquired:
        logger.error("Failed to acquire lock after %s attempts.", max_retries)
        raise asyncio.TimeoutError("Lock acquisition failed.")
    try:
        yield
    finally:
        lock.release()


def safe_decimal_conversion(value, fallback=Decimal("0.0")):
    """Convert value to Decimal type safely, handling special cases like NaN values.

    Args:
        value: The value to convert to Decimal
        fallback: The value to return if conversion fails, defaults to Decimal("0.0")

    Returns:
        Decimal: The converted value or fallback value if conversion fails
    """
    try:
        # Handle special string values
        if isinstance(value, str):
            val_strip = value.strip().lower()
            if val_strip in ["max", "max+"]:
                return val_strip

        # Handle NaN values
        if pd.isna(value):
            logger.debug(f"Received NaN value, returning fallback value {fallback}")
            return fallback

        return Decimal(str(value))
    except Exception as e:
        logger.error("Error converting value %s to Decimal: %s", value, e)
        return fallback


def within_tolerance(val1: Decimal, val2: Decimal, tol: Decimal) -> bool:
    return abs(val1 - val2) <= tol


def normalize_order_data(order_data):
    if isinstance(order_data, dict):
        return order_data
    try:
        return order_data.__dict__
    except Exception as e:
        logger.error("Unable to normalize order data: %s", e)
        return {}


def extract_order_info(order_data):
    normalized = normalize_order_data(order_data)
    if "order" in normalized:
        return normalized["order"]
    return normalized


async def accumulate_order_updates(order_id, grace_period=2):
    await asyncio.sleep(grace_period)
    updates = order_partial_updates.get(order_id, [])
    if not updates:
        return None
    total_filled = Decimal("0.0")
    total_value = Decimal("0.0")
    for update in updates:
        try:
            filled_qty = safe_decimal_conversion(update.get("filled_qty") or "0")
            filled_price = safe_decimal_conversion(
                update.get("filled_avg_price") or "0"
            )
        except Exception as e:
            logger.error(
                "Error parsing partial fill update for order %s: %s", order_id, e
            )
            continue
        total_filled += filled_qty
        total_value += filled_qty * filled_price
    avg_fill = total_value / total_filled if total_filled != 0 else Decimal("0.0")
    logger.debug(
        "Grace period ended for order %s. Aggregated fill: %s shares at avg price: %.2f",
        order_id,
        total_filled,
        avg_fill,
    )
    return {"total_filled": total_filled, "avg_fill": avg_fill}


async def wait_for_order_fill(
        order_id: str, max_attempts: int = 5, poll_interval: float = 1.0
) -> bool:
    """
    Wait for an order to be filled, with improved handling for extended hours.

    Args:
        order_id (str): The ID of the order to wait for
        max_attempts (int): Maximum number of attempts to check the order
        poll_interval (float): Time to wait between checks in seconds

    Returns:
        bool: True if the order was filled, False otherwise
    """
    attempt = 0
    delay = poll_interval

    # Check if we're in extended hours or if market is closed
    extended_state, _ = await get_extended_hours_state()
    market_state, _ = await get_market_state()
    is_extended_hours = extended_state in ["premarket", "afterhours"]
    is_market_closed = market_state == "closed" and extended_state == "closed"

    # Extend poll time and max attempts in extended hours
    if is_extended_hours:
        logger.debug(
            f"Extended hours detected ({extended_state}) for order {order_id}, increasing poll interval"
        )
        poll_interval *= 2  # Double the poll interval in extended hours
        max_attempts += 2  # Add more attempts in extended hours

    # Don't keep polling if market is fully closed
    if is_market_closed:
        logger.info(
            f"Market is closed - order {order_id} won't execute until market open"
        )
        return False

    while attempt < max_attempts:
        try:
            loop = asyncio.get_running_loop()
            order = await loop.run_in_executor(
                None, lambda: trading_client.get_order_by_id(order_id)
            )
            order_info = extract_order_info(order)
            filled_qty = safe_decimal_conversion(order_info.get("filled_qty") or "0")
            total_qty = safe_decimal_conversion(order_info.get("qty") or "0")
            status = order_info.get("status", "").lower()

            logger.debug(
                "Order %s attempt %s: filled_qty=%s, total_qty=%s, status=%s",
                order_id,
                attempt + 1,
                filled_qty,
                total_qty,
                status,
            )

            # Check if order is filled based on both filled quantity and status
            if (total_qty != 0 and filled_qty >= total_qty) or status == "filled":
                logger.info("Order %s filled on attempt %s", order_id, attempt + 1)
                return True
            # Special handling for active orders in extended hours that may not fill immediately
            elif is_extended_hours and status in [
                "new",
                "accepted",
                "held",
                "pending_new",
            ]:
                logger.info(
                    "Order %s still active in extended hours (attempt %s)",
                    order_id,
                    attempt + 1,
                )
            else:
                logger.info(
                    "Order %s still pending (attempt %s, status: %s)",
                    order_id,
                    attempt + 1,
                    status,
                )
        except Exception as e:
            logger.error("Error in wait_for_order_fill for order %s: %s", order_id, e)

        await asyncio.sleep(delay)
        delay *= 1.5  # Use a gentler backoff in extended hours
        attempt += 1

    logger.warning("Order %s not filled after %s attempts.", order_id, max_attempts)
    return False


async def monitor_order_drift(new_order, limit_price, offset, side, order_id):
    start_time = time.time()
    while True:
        await asyncio.sleep(config.PEGGED_ORDER_MONITOR_INTERVAL_SEC)
        if time.time() - start_time >= config.PEGGED_ORDER_TIMEOUT_SEC:
            logger.info(
                "Order %s timeout exceeded (%s seconds); cancelling order.",
                new_order.id,
                config.PEGGED_ORDER_TIMEOUT_SEC,
            )
            await cancel_order(new_order.id)
            break
        new_bid, new_ask = await get_current_bid_ask(config.SYMBOL)
        if side.lower() == "buy":
            new_desired_limit = (safe_decimal_conversion(new_bid) + offset).quantize(
                Decimal("0.01"), rounding=ROUND_HALF_UP
            )
        else:
            new_desired_limit = (safe_decimal_conversion(new_ask) - offset).quantize(
                Decimal("0.01"), rounding=ROUND_HALF_UP
            )
        if abs(new_desired_limit - limit_price) >= config.PEGGED_ORDER_CANCEL_THRESHOLD:
            logger.info(
                "Drift exceeded threshold; cancelling order %s and resubmitting with new limit price %.2f.",
                new_order.id,
                new_desired_limit,
            )
            await cancel_order(new_order.id)
            break


# ---------------- Updated calculate_unrealized_pnl Function ----------------
async def ensure_trading_client():
    """
    Ensures trading_client is properly initialized before use.
    """
    global trading_client

    if trading_client is None:
        logger.warning("Trading client is not initialized, attempting to initialize")
        await initialize_alpaca()

    return trading_client


async def calculate_unrealized_pnl(current_price) -> Decimal:
    """
    Asynchronously calculates the unrealized profit and loss (PnL) for config.SYMBOL.

    Uses multiple fallback mechanisms:
    1. Try to get unrealized_pl directly from Alpaca API
    2. If not available, calculate using API position data
    3. Finally fall back to local state calculations if needed
    """
    # Convert current_price to a safe Decimal
    cp = safe_decimal_conversion(current_price)

    if cp <= Decimal("0.0"):
        logger.warning(f"Invalid current price for PnL calculation: {current_price}")
        return Decimal("0.0")

    api_calculation_success = False

    try:
        # Make sure trading_client is not None
        client = await ensure_trading_client()
        if client is None:
            logger.warning(
                "Trading client initialization failed, falling back to local calculation"
            )
        else:
            loop = asyncio.get_running_loop()

            # Try to get all positions from Alpaca API
            try:
                positions = await loop.run_in_executor(
                    None, lambda: client.get_all_positions()
                )

                # Find our specific position
                matching_pos = next(
                    (p for p in positions if p.symbol == config.SYMBOL), None
                )
                if matching_pos:
                    logger.debug(
                        f"Found API position for {config.SYMBOL}: {matching_pos}"
                    )

                    # First try to use API's unrealized_pl
                    if hasattr(
                            matching_pos, "unrealized_pl"
                    ) and matching_pos.unrealized_pl not in [None, ""]:
                        api_pnl = safe_decimal_conversion(matching_pos.unrealized_pl)
                        logger.debug(f"API returned unrealized PnL: {api_pnl}")
                        api_calculation_success = True

                        # Update PNL tracker with API-provided unrealized PNL
                        if pnl_manager and config:
                            pnl_manager.update_unrealized_pnl(
                                symbol=config.SYMBOL,
                                current_price=float(cp),
                                unrealized_pnl=float(api_pnl)
                            )

                        return api_pnl

                    # If unrealized_pl not available, calculate manually using API position data
                    if hasattr(matching_pos, "avg_entry_price") and hasattr(
                            matching_pos, "qty"
                    ):
                        entry_price = safe_decimal_conversion(
                            matching_pos.avg_entry_price
                        )
                        qty = safe_decimal_conversion(matching_pos.qty)

                        # For short positions, qty will be negative
                        is_short = qty < 0
                        qty = abs(qty)

                        if is_short:
                            pnl = (entry_price - cp) * qty
                        else:
                            pnl = (cp - entry_price) * qty

                        logger.debug(f"Calculated PnL from API position data: {pnl}")
                        api_calculation_success = True

                        # Update PNL tracker with calculated unrealized PNL
                        if pnl_manager and config:
                            pnl_manager.update_unrealized_pnl(
                                symbol=config.SYMBOL,
                                current_price=float(cp),
                                unrealized_pnl=float(pnl)
                            )

                        return pnl
            except Exception as e:
                logger.warning(f"Error getting positions from API: {e}")

    except Exception as e:
        logger.warning(f"Error in API unrealized PnL calculation: {e}")

    # Fall back to local state if API calculation failed
    if not api_calculation_success:
        logger.debug("Falling back to local state calculation for unrealized PnL")

        # Calculate from local state_manager data
        if (
                state_manager.current_position == "long"
                and "long" in state_manager.positions
        ):
            entry_price = safe_decimal_conversion(
                state_manager.positions["long"].get("buy_price", 0)
            )
            qty = safe_decimal_conversion(state_manager.positions["long"].get("qty", 0))
            pnl = (cp - entry_price) * qty
            logger.debug(
                f"Local PnL calculation for LONG: entry={entry_price}, qty={qty}, pnl={pnl}"
            )

            # Update peak unrealized PnL if current is higher and positive
            if pnl > Decimal("0") and pnl > state_manager.peak_unrealized_pnl:
                state_manager.peak_unrealized_pnl = pnl
                logger.debug(f"New peak unrealized PnL: ${float(state_manager.peak_unrealized_pnl):.2f}")

            # Update PNL tracker with current unrealized PNL from local calculation
            if pnl_manager and config:
                pnl_manager.update_unrealized_pnl(
                    symbol=config.SYMBOL,
                    current_price=float(cp),
                    unrealized_pnl=float(pnl)
                )

            return pnl

        elif (
                state_manager.current_position == "short"
                and "short" in state_manager.positions
        ):
            # Use cost_basis if available, otherwise fall back to sell_price
            if (
                    "cost_basis" in state_manager.positions["short"]
                    and state_manager.positions["short"]["cost_basis"] is not None
            ):
                entry_price = safe_decimal_conversion(
                    state_manager.positions["short"]["cost_basis"]
                )
            else:
                entry_price = safe_decimal_conversion(
                    state_manager.positions["short"].get("sell_price", 0)
                )

            qty = safe_decimal_conversion(
                state_manager.positions["short"].get("qty", 0)
            )
            pnl = (abs(entry_price) - cp) * abs(qty)  # Using abs(entry_price) for correct short PnL
            logger.debug(
                f"Local PnL calculation for SHORT: entry={entry_price}, qty={qty}, pnl={pnl}"
            )

            # Update peak unrealized PnL if current is higher and positive
            if pnl > Decimal("0") and pnl > state_manager.peak_unrealized_pnl:
                state_manager.peak_unrealized_pnl = pnl
                logger.debug(f"New peak unrealized PnL: ${float(state_manager.peak_unrealized_pnl):.2f}")

            # Update PNL tracker with current unrealized PNL from local calculation
            if pnl_manager and config:
                pnl_manager.update_unrealized_pnl(
                    symbol=config.SYMBOL,
                    current_price=float(cp),
                    unrealized_pnl=float(pnl)
                )

            return pnl

    # If truly no position is found, PnL is zero
    return Decimal("0.0")


async def compute_capital_used() -> Decimal:
    """
    Calculates total capital used for any open position.
    Uses entry records for more accurate tracking.
    """
    total = Decimal("0.0")
    try:
        records = await state_manager.get_entry_records()
        for record in records:
            price = safe_decimal_conversion(record.get("price", 0))
            qty = safe_decimal_conversion(record.get("qty", 0))
            record_capital = price * qty
            logger.debug(f"Entry record capital: {record_capital} ({price} × {qty})")
            total += record_capital

        logger.debug(f"Total capital used from entry records: {total}")
        return total
    except Exception as e:
        logger.warning(f"Error calculating capital used: {e}")
        return Decimal("0.0")


async def get_realized_pl(today_only=True) -> Decimal:
    """
    Returns the realized PnL, either for just today or cumulative from state_manager.

    Args:
        today_only (bool): If True, returns only today's realized PNL from the PNL manager.
                          If False, returns the cumulative realized PNL from all days.
    Returns:
        Decimal: The realized PNL value
    """
    if today_only and pnl_manager:
        # Get only today's realized PNL from the daily PNL manager
        try:
            # Get current date using Alpaca's clock for consistency
            current_date = pnl_manager._get_current_date(force_refresh=True)
            logger.debug(f"Getting realized PNL for today: {current_date}")

            # Get today's realized PNL from the daily PNL data
            if current_date in pnl_manager.current_data:
                day_data = pnl_manager.current_data[current_date]
                todays_realized = Decimal(str(day_data.get("daily_total", {}).get("pnl", 0.0)))
                logger.debug(f"Today's realized PNL from PNL manager: ${float(todays_realized):.2f}")
                return todays_realized
            else:
                logger.warning(f"No data found for today ({current_date}) in PNL manager")
                return Decimal("0.0")
        except Exception as e:
            logger.error(f"Error getting today's realized PNL: {e}")
            # Fall back to cumulative value if there's an error
            logger.warning("Falling back to cumulative realized PNL")
            return state_manager.cumulative_realized_pnl
    else:
        # Return the cumulative value from all days
        return state_manager.cumulative_realized_pnl


def compute_realized_pnl(closed_qty, exit_price, side):
    """
    Calculates realized PnL using a weighted FIFO approach.
    Improved with more robust logging and validation.

    Returns (realized_pnl, capture_percentage).
    """
    # Log current state to help debugging
    closed_qty = safe_decimal_conversion(closed_qty)
    exit_price = safe_decimal_conversion(exit_price)

    logger.debug(
        f"Computing realized PnL for closing {closed_qty} shares at {exit_price} with side {side}"
    )

    if not state_manager.entry_records:
        logger.warning("No entry records found while calculating realized PnL.")
        logger.debug(f"Current position: {state_manager.current_position}")
        logger.debug(f"Positions data: {state_manager.positions}")

        # Try to use position data as fallback instead of just returning zero
        try:
            if (
                    side.lower() == "sell"
                    and state_manager.current_position == "long"
                    and "long" in state_manager.positions
            ):
                entry_price = safe_decimal_conversion(
                    state_manager.positions["long"].get("buy_price", 0)
                )
                if entry_price > 0:
                    pnl = (exit_price - entry_price) * closed_qty
                    capture_pct = (pnl / (entry_price * closed_qty)) * Decimal("100")
                    logger.info(
                        f"Fallback PnL calculation used position data: {pnl} (buy {entry_price} → sell {exit_price})"
                    )
                    return pnl, capture_pct
            elif (
                    side.lower() == "buy"
                    and state_manager.current_position == "short"
                    and "short" in state_manager.positions
            ):
                entry_price = safe_decimal_conversion(
                    state_manager.positions["short"].get("sell_price", 0)
                )
                if entry_price > 0:
                    pnl = (entry_price - exit_price) * closed_qty
                    capture_pct = (pnl / (entry_price * closed_qty)) * Decimal("100")
                    logger.info(
                        f"Fallback PnL calculation used position data: {pnl} (sell {entry_price} → buy {exit_price})"
                    )
                    return pnl, capture_pct
        except Exception as e:
            logger.error(f"Error in fallback PnL calculation: {e}")

        # If we reach here, we couldn't calculate PnL
        logger.warning("Unable to calculate PnL. No entry records and fallback failed.")
        return Decimal("0.0"), Decimal("0.0")

    # Log the entry records we're using for calculation
    logger.debug(
        f"Using entry records for realized PnL calculation: {state_manager.entry_records}"
    )

    remaining_qty = closed_qty
    realized_pnl = Decimal("0.0")
    capital_used = Decimal("0.0")

    # Process entry records in FIFO order
    processed_records = []
    while remaining_qty > Decimal("0.0") and state_manager.entry_records:
        record = state_manager.entry_records[0]
        record_qty = safe_decimal_conversion(record["qty"])
        record_price = safe_decimal_conversion(record["price"])

        logger.debug(f"Processing entry record: qty={record_qty}, price={record_price}")

        # Calculate how much of this record to use
        used_qty = min(record_qty, remaining_qty)
        logger.debug(f"Using {used_qty} from this entry record")

        # Calculate PnL contribution from this record
        if side.lower() == "sell":  # Closing a long position
            pnl_contribution = (exit_price - record_price) * used_qty
            logger.debug(
                f"Long position exit: ({exit_price} - {record_price}) * {used_qty} = {pnl_contribution}"
            )
        else:  # Closing a short position
            pnl_contribution = (record_price - exit_price) * used_qty
            logger.debug(
                f"Short position exit: ({record_price} - {exit_price}) * {used_qty} = {pnl_contribution}"
            )

        realized_pnl += pnl_contribution
        capital_used += record_price * used_qty
        remaining_qty -= used_qty

        # Record is fully consumed
        if record_qty <= used_qty:
            processed_records.append(state_manager.entry_records.pop(0))
            logger.debug("Entry record fully consumed and removed")
        else:
            # Update record with remaining quantity
            new_qty = record_qty - used_qty
            record["qty"] = float(new_qty)
            logger.debug(f"Entry record partially consumed, {new_qty} shares remaining")

    # Calculate capture percentage based on peak unrealized profit
    capture_percentage = Decimal("0.0")
    peak_profit = state_manager.peak_unrealized_pnl

    # Only calculate capture percentage if there was a potential profit to capture
    if peak_profit > Decimal("0.0") and realized_pnl > Decimal("0.0"):
        # Calculate how much of the peak profit we captured
        capture_percentage = (realized_pnl / peak_profit) * Decimal("100")
        logger.debug(f"Capture calculation: {realized_pnl} / {peak_profit} = {capture_percentage}%")
    elif realized_pnl > Decimal("0.0") and peak_profit <= Decimal("0.0"):
        # If we somehow made profit but never recorded a peak profit, use capital_used as fallback
        if capital_used > Decimal("0.0"):
            capture_percentage = (realized_pnl / capital_used) * Decimal("100")
            logger.debug(f"Fallback capture calculation: {realized_pnl} / {capital_used} = {capture_percentage}%")
    elif realized_pnl <= Decimal("0.0"):
        # If the trade was a loss, report 0.00% captured
        capture_percentage = Decimal("0.0")
        logger.debug("Trade resulted in a loss - capture percentage set to 0.00%")

    # Reset peak unrealized PnL tracking for the next position
    state_manager.peak_unrealized_pnl = Decimal("0.0")

    # Record closed position in the PNL tracker
    if pnl_manager and realized_pnl != Decimal("0.0"):
        symbol = config.SYMBOL if config else "Unknown"
        pnl_manager.record_closed_position(
            symbol=symbol,
            exit_price=float(exit_price),
            quantity=float(closed_qty),
            realized_pnl=float(realized_pnl)
        )

    logger.debug(
        f"Realized PnL calculation complete: PnL={realized_pnl}, Capture %={capture_percentage}" +
        (f" (of peak PnL: ${float(peak_profit):.2f})" if peak_profit > Decimal("0.0") else "")
    )
    return realized_pnl, capture_percentage


async def validate_realized_pnl():
    """
    Cross-check realized PnL in the trade history vs.
    state_manager's cumulative_realized_pnl. Reconciles state if
    the difference exceeds threshold.
    """
    PNL_MISMATCH_THRESHOLD = Decimal("0.01")  # 1 cent threshold for mismatch

    try:
        calc_pnl = Decimal("0.0")

        # Calculate PnL from trade history
        for tr in trade_history:
            if tr["type"] == "buy":
                calc_pnl -= safe_decimal_conversion(
                    tr["quantity"]
                ) * safe_decimal_conversion(tr["price"])
            elif tr["type"] == "sell":
                calc_pnl += safe_decimal_conversion(
                    tr["quantity"]
                ) * safe_decimal_conversion(tr["price"])

        logger.debug(f"Calculated PnL from trade history: {calc_pnl}")
        logger.debug(
            f"Current cumulative realized PnL: {state_manager.cumulative_realized_pnl}"
        )

        # Compare with state_manager's value
        diff = abs(calc_pnl - state_manager.cumulative_realized_pnl)

        if diff > PNL_MISMATCH_THRESHOLD:
            logger.warning(
                f"PnL Mismatch Detected: Calculated: ${float(calc_pnl):.2f}, Recorded: ${float(state_manager.cumulative_realized_pnl):.2f}, Diff: ${float(diff):.2f}. Initiating re-sync."
            )
            # Use sync_positions instead of reconcile_state to fix the mismatch
            await sync_positions(force=True)
        else:
            logger.info(
                "PnL Validation Successful: Calculated and Recorded PnL are within tolerance."
            )
    except Exception as e:
        logger.error(f"Error validating realized PnL: {e}")


# ---------------- Updated sync_positions Function ----------------



async def sync_positions(force=False):
    global discrepancy_counter, last_sync_positions_time
    current_time = time.time()
    if orders_pending:
        logger.debug(
            "Skipping state sync due to pending orders: %s", list(orders_pending)
        )
        return

    # If the state sync interval has not yet passed but internal state is not 'none'
    if not force and (
            current_time - last_sync_positions_time < config.REST_SYNC_INTERVAL
    ):
        if state_manager.current_position == "none":
            logger.debug("Skipping state sync; using cached state.")
            return
        else:
            logger.debug(
                "Internal state indicates an open position; forcing state sync despite interval not elapsed."
            )

    aggregated_log(
        logger,
        logging.INFO,
        "state_sync_initiated",
        "Initiating state sync.",
        min_interval=STATE_SYNC_THRESHOLD,
    )
    last_sync_positions_time = current_time

    sync_machine = SyncStateMachine()
    sync_machine.start_sync_trigger()  # Using explicit trigger method

    try:
        loop = asyncio.get_running_loop()
        alpaca_positions = await loop.run_in_executor(
            None, lambda: trading_client.get_all_positions()
        )
        # Reset the no position warning flag when valid positions are received.
        reset_no_position_warning()

        async with timeout_lock(position_lock, timeout=3):
            if not alpaca_positions:
                # Instead of a warning, log a green info message that it is expected.
                logger.info(
                    Fore.GREEN
                    + "API returned no open positions; internal state set to 'none'. Starting trading."
                    + Style.RESET_ALL
                )
                state_manager.positions = {}
                state_manager.current_position = "none"
                await state_manager.clear_entry_records()
                orders_pending.clear()
                trade_state_machines.clear()
                discrepancy_counter = 0
                logger.info(
                    Fore.GREEN
                    + "State reconciliation complete; internal state cleared. Initial state sync complete. Starting trading."
                    + Style.RESET_ALL
                )
                return

            new_positions = {}
            new_current_position = "none"
            for pos in alpaca_positions:
                if pos.side.lower() == "long":
                    new_positions["long"] = {
                        "qty": float(pos.qty),
                        "buy_price": float(pos.avg_entry_price),
                        "cost_basis": (
                            float(pos.cost_basis)
                            if hasattr(pos, "cost_basis")
                            else None
                        ),
                        "unrealized_pl": (
                            float(pos.unrealized_pl)
                            if hasattr(pos, "unrealized_pl")
                            else None
                        ),
                    }
                    new_current_position = "long"
                elif pos.side.lower() == "short":
                    new_positions["short"] = {
                        "qty": float(pos.qty),
                        "sell_price": float(pos.avg_entry_price),
                        "cost_basis": (
                            float(pos.cost_basis)
                            if hasattr(pos, "cost_basis")
                            else None
                        ),
                        "unrealized_pl": (
                            float(pos.unrealized_pl)
                            if hasattr(pos, "unrealized_pl")
                            else None
                        ),
                    }
                    new_current_position = "short"
            # (Additional code handling discrepancies is left unchanged.)

            state_manager.positions = new_positions
            state_manager.current_position = new_current_position
            discrepancy_counter = 0

            # If we have a position but no entry records, create synthetic entry records
            # to properly track PnL
            if state_manager.current_position != "none" and (
                    not state_manager.entry_records or len(state_manager.entry_records) == 0
            ):
                logger.info(
                    f"Position found without entry records. Creating synthetic entry records for PnL tracking."
                )

                if (
                        state_manager.current_position == "long"
                        and "long" in state_manager.positions
                ):
                    entry_price = safe_decimal_conversion(
                        state_manager.positions["long"].get("buy_price", 0)
                    )
                    entry_qty = safe_decimal_conversion(
                        state_manager.positions["long"].get("qty", 0)
                    )
                    if entry_price > 0 and entry_qty > 0:
                        record = {
                            "side": "long",
                            "price": float(entry_price),
                            "qty": float(entry_qty),
                            "timestamp": current_timestamp(),
                            "order_id": f"synthetic_{uuid.uuid4().hex[:8]}",
                        }
                        await state_manager.add_entry_record(record)
                        logger.info(
                            f"Created synthetic long entry record during sync: {record}"
                        )

                elif (
                        state_manager.current_position == "short"
                        and "short" in state_manager.positions
                ):
                    entry_price = safe_decimal_conversion(
                        state_manager.positions["short"].get("sell_price", 0)
                    )
                    entry_qty = abs(
                        safe_decimal_conversion(
                            state_manager.positions["short"].get("qty", 0)
                        )
                    )
                    if entry_price > 0 and entry_qty > 0:
                        record = {
                            "side": "short",
                            "price": float(entry_price),
                            "qty": float(entry_qty),
                            "timestamp": current_timestamp(),
                            "order_id": f"synthetic_{uuid.uuid4().hex[:8]}",
                        }
                        await state_manager.add_entry_record(record)
                        logger.info(
                            f"Created synthetic short entry record during sync: {record}"
                        )

            elif new_current_position == "none":
                await state_manager.clear_entry_records()

            logger.info("Reconciled state with Alpaca: %s", state_manager.positions)
        # (Possibly call validate_positions() here if needed.)
        sync_machine.sync_success_trigger()
        aggregated_log(
            logger,
            logging.INFO,
            "state_sync_complete",
            "State sync complete.",
            min_interval=STATE_SYNC_THRESHOLD,
        )
    except Exception as e:
        logger.error("Error during state sync: %s", e)
        sync_machine.sync_failure_trigger()


# ---------------- Order Retrieval Functions ----------------
async def get_active_exit_orders(symbol: str, side: str) -> list:
    orders_list = []
    loop = asyncio.get_running_loop()
    try:
        orders = await loop.run_in_executor(None, lambda: trading_client.get_orders())
    except Exception as e:
        logger.error("Error fetching orders: %s", e)
        return orders_list
    desired_order_side = side.lower()
    for order in orders:
        if (
                order.symbol == symbol
                and order.side.lower() == desired_order_side
                and order.client_order_id.startswith(BOT_ID)
                and order.status.lower() not in ["filled", "canceled", "expired"]
        ):
            orders_list.append(order)
    return orders_list


async def get_active_entry_orders(symbol: str, side: str) -> list:
    orders_list = []
    loop = asyncio.get_running_loop()
    try:
        orders = await loop.run_in_executor(None, lambda: trading_client.get_orders())
    except Exception as e:
        logger.error("Error fetching orders: %s", e)
        return orders_list
    desired_order_side = side.lower()
    for order in orders:
        if (
                order.symbol == symbol
                and order.side.lower() == desired_order_side
                and order.client_order_id.startswith(BOT_ID)
                and order.status.lower() not in ["filled", "canceled", "expired"]
        ):
            orders_list.append(order)
    return orders_list


# ---------------- Unified State Machine for Orders/Positions ----------------
class TradeStateMachine(object):
    """
    State machine to track the lifecycle of an order.
    States: created, submitted, pending, partially_filled, filled, canceled, error, force_exit, shutdown.
    """

    states = [
        "created",
        "submitted",
        "pending",
        "partially_filled",
        "filled",
        "canceled",
        "error",
        "force_exit",
        "shutdown",
    ]

    def __init__(self, order_id, order_type, symbol, qty, is_scaling=False):
        self.order_id = order_id
        self.order_type = order_type  # 'entry' or 'exit'
        self.symbol = symbol
        self.qty = qty
        self.is_scaling = is_scaling
        self.filled_qty = Decimal("0.0")
        self.avg_fill = Decimal("0.0")
        self.machine = Machine(
            model=self, states=TradeStateMachine.states, initial="created"
        )
        self.machine.add_transition(
            trigger="submit", source="created", dest="submitted", after="on_submit"
        )
        self.machine.add_transition(
            trigger="start_pending",
            source="submitted",
            dest="pending",
            after="on_start_pending",
        )
        self.machine.add_transition(
            trigger="partial_fill",
            source="pending",
            dest="partially_filled",
            after="on_partial_fill",
        )
        self.machine.add_transition(
            trigger="fill",
            source=["pending", "partially_filled"],
            dest="filled",
            after="on_fill",
        )
        self.machine.add_transition(
            trigger="cancel",
            source=["created", "submitted", "pending", "partially_filled"],
            dest="canceled",
            after="on_cancel",
        )
        self.machine.add_transition(
            trigger="error", source="*", dest="error", after="on_error"
        )
        self.machine.add_transition(
            trigger="force_exit", source="*", dest="force_exit", after="on_force_exit"
        )
        self.machine.add_transition(
            trigger="shutdown", source="*", dest="shutdown", after="on_shutdown"
        )

    def submit_trigger(self):
        self.machine.events["submit"].trigger(self)

    def start_pending_trigger(self):
        self.machine.events["start_pending"].trigger(self)
        orders_pending.add(self.order_id)

    def partial_fill_trigger(self):
        self.machine.events["partial_fill"].trigger(self)

    def fill_trigger(self):
        self.machine.events["fill"].trigger(self)
        orders_pending.discard(self.order_id)

    def cancel_trigger(self):
        self.machine.events["cancel"].trigger(self)
        orders_pending.discard(self.order_id)

    def error_trigger(self):
        self.machine.events["error"].trigger(self)
        orders_pending.discard(self.order_id)

    def force_exit_trigger(self):
        self.machine.events["force_exit"].trigger(self)
        orders_pending.discard(self.order_id)

    def shutdown_trigger(self):
        self.machine.events["shutdown"].trigger(self)
        orders_pending.discard(self.order_id)

    def on_submit(self):
        aggregated_log(
            logger,
            logging.INFO,
            f"tsm_{self.order_id}_submit",
            f"StateMachine {self.order_id}: Transitioned to SUBMITTED.",
            min_interval=STATE_SYNC_THRESHOLD,
        )

    def on_start_pending(self):
        aggregated_log(
            logger,
            logging.INFO,
            f"tsm_{self.order_id}_pending",
            f"StateMachine {self.order_id}: Transitioned to PENDING. Order is now pending; state sync is suppressed.",
            min_interval=STATE_SYNC_THRESHOLD,
        )

    def on_partial_fill(self):
        aggregated_log(
            logger,
            logging.INFO,
            f"tsm_{self.order_id}_partial",
            f"StateMachine {self.order_id}: Transitioned to PARTIALLY_FILLED. Filled qty: {self.filled_qty}",
            min_interval=STATE_SYNC_THRESHOLD,
        )

    def on_fill(self):
        aggregated_log(
            logger,
            logging.INFO,
            f"tsm_{self.order_id}_fill",
            f"StateMachine {self.order_id}: Transitioned to FILLED. Total filled qty: {self.filled_qty} at avg price: {self.avg_fill}",
            min_interval=STATE_SYNC_THRESHOLD,
        )
        orders_pending.discard(self.order_id)

    def on_cancel(self):
        aggregated_log(
            logger,
            logging.INFO,
            f"tsm_{self.order_id}_cancel",
            f"StateMachine {self.order_id}: Transitioned to CANCELED.",
            min_interval=STATE_SYNC_THRESHOLD,
        )
        orders_pending.discard(self.order_id)

    def on_error(self):
        aggregated_log(
            logger,
            logging.ERROR,
            f"tsm_{self.order_id}_error",
            f"StateMachine {self.order_id}: Transitioned to ERROR.",
            min_interval=STATE_SYNC_THRESHOLD,
        )
        orders_pending.discard(self.order_id)

    def on_force_exit(self):
        aggregated_log(
            logger,
            logging.INFO,
            f"tsm_{self.order_id}_force_exit",
            f"StateMachine {self.order_id}: Transitioned to FORCE_EXIT.",
            min_interval=STATE_SYNC_THRESHOLD,
        )
        orders_pending.discard(self.order_id)

    def on_shutdown(self):
        aggregated_log(
            logger,
            logging.INFO,
            f"tsm_{self.order_id}_shutdown",
            f"StateMachine {self.order_id}: Transitioned to SHUTDOWN.",
            min_interval=STATE_SYNC_THRESHOLD,
        )
        orders_pending.discard(self.order_id)


trade_state_machines = {}


# ---------------- Sync State Machine for Position Sync ----------------
class SyncStateMachine(object):
    """
    State machine for synchronizing internal position state with the API.
    States: init, syncing, synced, discrepancy, force_sync, shutdown_sync.
    """

    states = ["init", "syncing", "synced", "discrepancy", "force_sync", "shutdown_sync"]

    def __init__(self):
        self.machine = Machine(
            model=self, states=SyncStateMachine.states, initial="init"
        )
        self.machine.add_transition(
            trigger="start_sync", source="init", dest="syncing", after="on_syncing"
        )
        self.machine.add_transition(
            trigger="sync_success", source="syncing", dest="synced", after="on_synced"
        )
        self.machine.add_transition(
            trigger="sync_failure",
            source="syncing",
            dest="discrepancy",
            after="on_discrepancy",
        )
        self.machine.add_transition(
            trigger="resync", source="discrepancy", dest="syncing", after="on_syncing"
        )
        self.machine.add_transition(
            trigger="force_sync",
            source="discrepancy",
            dest="force_sync",
            after="on_force_sync",
        )
        self.machine.add_transition(
            trigger="shutdown",
            source="*",
            dest="shutdown_sync",
            after="on_shutdown_sync",
        )

    def start_sync_trigger(self):
        self.machine.events["start_sync"].trigger(self)

    def sync_success_trigger(self):
        self.machine.events["sync_success"].trigger(self)

    def sync_failure_trigger(self):
        self.machine.events["sync_failure"].trigger(self)

    def resync_trigger(self):
        self.machine.events["resync"].trigger(self)

    def force_sync_trigger(self):
        self.machine.events["force_sync"].trigger(self)

    def shutdown_trigger(self):
        self.machine.events["shutdown"].trigger(self)

    def on_syncing(self):
        aggregated_log(
            logger,
            logging.INFO,
            "sync_state_syncing",
            "SyncStateMachine: Transitioned to SYNCING.",
            min_interval=STATE_SYNC_THRESHOLD,
        )

    def on_synced(self):
        aggregated_log(
            logger,
            logging.INFO,
            "sync_state_synced",
            "SyncStateMachine: Transitioned to SYNCED.",
            min_interval=STATE_SYNC_THRESHOLD,
        )

    def on_discrepancy(self):
        aggregated_log(
            logger,
            logging.WARNING,
            "sync_state_discrepancy",
            "SyncStateMachine: Transitioned to DISCREPANCY.",
            min_interval=STATE_SYNC_THRESHOLD,
        )

    def on_force_sync(self):
        aggregated_log(
            logger,
            logging.INFO,
            "sync_state_force_sync",
            "SyncStateMachine: Transitioned to FORCE_SYNC.",
            min_interval=STATE_SYNC_THRESHOLD,
        )

    def on_shutdown_sync(self):
        aggregated_log(
            logger,
            logging.INFO,
            "sync_state_shutdown",
            "SyncStateMachine: Transitioned to SHUTDOWN_SYNC.",
            min_interval=STATE_SYNC_THRESHOLD,
        )


# ---------------- Order Manager ----------------
class OrderManager:
    """
    Manages active order submissions.
    """

    def __init__(self):
        self.active_entry = False
        self.active_exit = False
        self.lock = asyncio.Lock()

    async def is_active(self, order_type: str) -> bool:
        async with self.lock:
            if order_type == "entry":
                return self.active_entry
            elif order_type == "exit":
                return self.active_exit
            return False

    async def set_active(self, order_type: str, value: bool):
        async with self.lock:
            if order_type == "entry":
                self.active_entry = value
            elif order_type == "exit":
                self.active_exit = value


order_manager = OrderManager()

# ---------------- Load Environment Variables & Config ----------------
env_path = find_dotenv()
if env_path:
    print("Loading .env file from: %s" % env_path)
else:
    print("No .env file found.")
load_dotenv(env_path)
APCA_API_KEY_ID = os.getenv("APCA_API_KEY_ID")
APCA_API_SECRET_KEY = os.getenv("APCA_API_SECRET_KEY")
ALPACA_BASE_URL = "https://paper-api.alpaca.markets"

if os.path.exists(CONFIG_FILE) or os.path.exists("config.yaml"):
    cfg_path = CONFIG_FILE if os.path.exists(CONFIG_FILE) else "config.yaml"
    with open(cfg_path, "r", encoding="utf-8") as yaml_file:
        config_yaml = yaml.safe_load(yaml_file)
    DEBUG_MODE = config_yaml.get("trading", {}).get("DEBUG_MODE", True)
else:
    DEBUG_MODE = True
VERBOSITY_LEVEL = logging.DEBUG if DEBUG_MODE else logging.INFO


class ColoredFormatter(logging.Formatter):
    COLORS = {
        logging.DEBUG: "\033[2m\033[37m",
        logging.INFO: "\033[36m",
        logging.WARNING: "\033[33m",
        logging.ERROR: "\033[31m",
        logging.CRITICAL: "\033[31m\033[1m",
    }

    def format(self, record):
        try:
            if not hasattr(record, "bot_id"):
                record.bot_id = BOT_ID
            if (
                    hasattr(record, "static_message")
                    and hasattr(record, "dynamic_price")
                    and record.static_message
                    and record.dynamic_price
            ):
                msg = "%s%s%s%s" % (
                    self.COLORS.get(record.levelno, "\033[37m"),
                    record.static_message,
                    getattr(record, "price_color", ""),
                    record.dynamic_price,
                )
            else:
                msg = super().format(record)
            return "%s%s%s" % (
                self.COLORS.get(record.levelno, "\033[37m"),
                msg,
                Style.RESET_ALL,
            )
        except Exception as e:
            try:
                return super().format(record)
            except Exception:
                return "Logging error: %s" % e

    def formatTime(self, record, datefmt=None):
        ct = self.converter(record.created)
        s = time.strftime(datefmt if datefmt else "%Y-%m-%d %H:%M:%S", ct)
        return "%s,%03d" % (s, int(record.msecs))


class MillisecondFormatter(logging.Formatter):
    def formatTime(self, record, datefmt=None):
        ct = self.converter(record.created)
        s = time.strftime(datefmt if datefmt else "%Y-%m-%d %H:%M:%S", ct)
        return "%s,%03d" % (s, int(record.msecs))


class JSONFormatter(logging.Formatter):
    def format(self, record):
        record_dict = {
            "timestamp": self.formatTime(record, self.datefmt),
            "bot_id": getattr(record, "bot_id", BOT_ID),
            "level": record.levelname,
            "message": record.getMessage(),
        }
        return json.dumps(record_dict)


logger = logging.getLogger("TradingBot")
logger.setLevel(VERBOSITY_LEVEL)
console_handler = logging.StreamHandler()
console_handler.setLevel(VERBOSITY_LEVEL)
console_formatter = ColoredFormatter(
    "[%(asctime)s] - [Bot %(bot_id)s] - %(levelname)s - %(message)s",
    "%Y-%m-%d %H:%M:%S",
)
console_handler.setFormatter(console_formatter)
logger.addHandler(console_handler)
file_handler = TimedRotatingFileHandler(
    os.path.join(LOGS_DIR, "trading_bot.log"),
    when="midnight",
    interval=1,
    backupCount=7,
)
file_handler.setLevel(logging.DEBUG)
file_formatter = MillisecondFormatter(
    "[%(asctime)s] - [Bot %(bot_id)s] - %(levelname)s - %(message)s",
    "%Y-%m-%d %H:%M:%S",
)
file_handler.setFormatter(file_formatter)
logger.addHandler(file_handler)
trade_logger = logging.getLogger("TradeLogger")
trade_logger.setLevel(logging.INFO)
trade_file_handler = TimedRotatingFileHandler(
    os.path.join(LOGS_DIR, "trade_history.log"),
    when="midnight",
    interval=1,
    backupCount=7,
)
trade_file_handler.setLevel(logging.INFO)
trade_file_formatter = MillisecondFormatter(
    "[%(asctime)s] - [Bot %(bot_id)s] - %(levelname)s - %(message)s", "%Y-%m-%d %H:%M:%S"
)
trade_file_handler.setFormatter(trade_file_formatter)
trade_logger.addHandler(trade_file_handler)
# Remove price_logger as it's no longer needed
if VERBOSITY_LEVEL == logging.DEBUG:
    logger.debug("DEBUG_MODE enabled: Console logging level set to DEBUG.")
last_logged_price = None
last_logged_color = None

# ---------------- Instantiate Global Debounced Logger ----------------
debounced_logger = DebouncedLogger(logger, debounce_interval=5.0)

# Dictionary to store the latest signal values for each indicator type
latest_signals = {
    "MACD": {"values": None, "timestamp": None},
    "StochRSI": {"values": None, "timestamp": None},
}


# Function to log signal calculation and position changes to trade_history.log
def log_trading_signal(indicator_type, signal_values, ma_type=None, force_log=False):
    """Log trading signal information to the trade history log.

    Args:
        indicator_type (str): Type of indicator (MACD, StochRSI, TSI)
        signal_values (dict): Dictionary of signal values
        ma_type (str, optional): Type of moving average for certain indicators
        force_log (bool, optional): Force logging regardless of thresholds
    """
    global latest_signals

    # Store the latest values for reference
    if indicator_type not in latest_signals:
        latest_signals[indicator_type] = {"values": {}, "timestamp": None, "prev_values": None}

    # Update the timestamp and values
    latest_signals[indicator_type]["timestamp"] = datetime.now()

    # Check if any values have changed significantly
    values_changed = False
    if not force_log and indicator_type in latest_signals and "prev_values" in latest_signals[indicator_type]:
        prev_values = latest_signals[indicator_type]["prev_values"]

        # Define thresholds for significant changes based on indicator type
        if indicator_type == "MACD":
            macd_threshold = 0.0005  # Adjust based on your asset
            signal_threshold = 0.0005

            # Check if MACD or signal line crossed zero
            macd_crossed_zero = False
            signal_crossed_zero = False

            if "macd" in prev_values and "macd" in signal_values:
                macd_crossed_zero = (prev_values["macd"] * signal_values["macd"]) <= 0

            if "signal" in prev_values and "signal" in signal_values:
                signal_crossed_zero = (prev_values["signal"] * signal_values["signal"]) <= 0

            # Check if there was a MACD/signal line crossover
            crossover = False
            if "macd" in prev_values and "signal" in prev_values and "macd" in signal_values and "signal" in signal_values:
                prev_diff = safe_decimal_conversion(prev_values["macd"]) - safe_decimal_conversion(
                    prev_values["signal"])
                curr_diff = safe_decimal_conversion(signal_values["macd"]) - safe_decimal_conversion(
                    signal_values["signal"])
                crossover = (prev_diff * curr_diff) <= 0

            # If any significant change happened, we should log
            if macd_crossed_zero or signal_crossed_zero or crossover:
                values_changed = True
            else:
                # Check for significant value changes
                if "macd" in prev_values and "macd" in signal_values:
                    macd_change = abs(
                        safe_decimal_conversion(prev_values["macd"]) - safe_decimal_conversion(signal_values["macd"]))
                    if macd_change > macd_threshold:
                        values_changed = True

                if not values_changed and "signal" in prev_values and "signal" in signal_values:
                    signal_change = abs(safe_decimal_conversion(prev_values["signal"]) - safe_decimal_conversion(
                        signal_values["signal"]))
                    if signal_change > signal_threshold:
                        values_changed = True
        elif indicator_type == "StochRSI":
            # Define thresholds for StochRSI
            k_threshold = 5.0  # 5% change in K value
            d_threshold = 5.0  # 5% change in D value

            # Check for crossover between K and D lines
            crossover = False
            if 'k' in prev_values and 'd' in prev_values and 'k' in signal_values and 'd' in signal_values:
                # Handle NaN values
                if isinstance(prev_values['d'], str) or isinstance(signal_values['d'], str):
                    # If either value is NaN/string, no valid crossover check can be made
                    pass
                else:
                    prev_diff = safe_decimal_conversion(prev_values['k']) - safe_decimal_conversion(prev_values['d'])
                    curr_diff = safe_decimal_conversion(signal_values['k']) - safe_decimal_conversion(
                        signal_values['d'])
                    crossover = (prev_diff * curr_diff) <= 0

            # Check if K or D crossed overbought/oversold thresholds
            threshold_cross = False
            if 'k' in prev_values and 'k' in signal_values:
                # Get the overbought/oversold thresholds from config
                overbought = getattr(config, "OVER_BOUGHT", 80)
                oversold = getattr(config, "OVER_SOLD", 20)

                # Handle potential NaN values
                if not isinstance(prev_values['k'], str) and not isinstance(signal_values['k'], str):
                    prev_k = safe_decimal_conversion(prev_values['k'])
                    curr_k = safe_decimal_conversion(signal_values['k'])

                    # Check if K crossed above overbought or below oversold
                    prev_overbought = prev_k >= overbought
                    curr_overbought = curr_k >= overbought
                    prev_oversold = prev_k <= oversold
                    curr_oversold = curr_k <= oversold

                    # If there was a crossing of either threshold
                    if (prev_overbought != curr_overbought) or (prev_oversold != curr_oversold):
                        threshold_cross = True

            # Check for significant value changes
            if not (crossover or threshold_cross):
                if 'k' in prev_values and 'k' in signal_values:
                    # Handle potential NaN values
                    if not isinstance(prev_values['k'], str) and not isinstance(signal_values['k'], str):
                        k_change = abs(
                            safe_decimal_conversion(prev_values['k']) - safe_decimal_conversion(signal_values['k']))
                        if k_change > k_threshold:
                            values_changed = True

                if not values_changed and 'd' in prev_values and 'd' in signal_values:
                    # Handle potential NaN values
                    if not isinstance(prev_values['d'], str) and not isinstance(signal_values['d'], str):
                        d_change = abs(
                            safe_decimal_conversion(prev_values['d']) - safe_decimal_conversion(signal_values['d']))
                        if d_change > d_threshold:
                            values_changed = True
            else:
                values_changed = True
    else:
        # If we don't have previous values, always log the first time
        values_changed = True

    # Store current values as previous for next comparison
    latest_signals[indicator_type]["prev_values"] = copy.deepcopy(signal_values)
    latest_signals[indicator_type]["values"] = copy.deepcopy(signal_values)

    # Only log if force_log is True or values have changed significantly
    if force_log or values_changed:
        # Log based on indicator type
        if indicator_type == "MACD":
            # Log the MACD calculation details with actual config values
            fast_length = config.FAST_LENGTH if hasattr(config, "FAST_LENGTH") else "N/A"
            slow_length = config.SLOW_LENGTH if hasattr(config, "SLOW_LENGTH") else "N/A"
            signal_length = config.SIGNAL_LENGTH if hasattr(config,
                                                            "SIGNAL_LENGTH") else 2  # Default to 2 instead of N/A

            trade_logger.info(
                f"MACD calculated using {ma_type.upper() if ma_type else 'default'} moving average (Fast: {fast_length}, Slow: {slow_length}, Signal: {signal_length})",
                extra={"bot_id": BOT_ID}
            )

            # Log the MACD and signal line values
            if "macd" in signal_values and "signal" in signal_values:
                trade_logger.info(
                    f"MACD: {signal_values['macd']:.7f}, Signal: {signal_values['signal']:.7f}",
                    extra={"bot_id": BOT_ID}
                )

            # Log enhanced MACD diagnostic data when available
            if signal_values.get('diagnostics_enabled', False):
                # Log signal direction
                if 'signal_direction' in signal_values:
                    trade_logger.info(
                        f"MACD Signal Direction: {signal_values['signal_direction']}",
                        extra={"bot_id": BOT_ID}
                    )

                # Log zero-line status
                if 'macd_above_zero' in signal_values and 'signal_above_zero' in signal_values:
                    macd_status = "MACD Above Zero" if signal_values['macd_above_zero'] else "MACD Below Zero"
                    signal_status = "Signal Above Zero" if signal_values['signal_above_zero'] else "Signal Below Zero"
                    trade_logger.info(
                        f"MACD Zero-Line Status: {macd_status}, {signal_status}",
                        extra={"bot_id": BOT_ID}
                    )

                # Log trend information
                if 'trend' in signal_values:
                    trade_logger.info(
                        f"MACD Trend: {signal_values['trend']}",
                        extra={"bot_id": BOT_ID}
                    )

                # Log crossovers
                if 'macd_crossover_signal' in signal_values and signal_values['macd_crossover_signal']:
                    direction = "MACD crossed above Signal" if signal_values.get('macd_above_signal',
                                                                                 False) else "MACD crossed below Signal"
                    trade_logger.info(
                        f"MACD Crossover: {direction}",
                        extra={"bot_id": BOT_ID}
                    )

                # Log zero-line crossovers
                if 'macd_zero_crossover' in signal_values and signal_values['macd_zero_crossover']:
                    direction = "above" if signal_values.get('macd_above_zero', False) else "below"
                    trade_logger.info(
                        f"MACD Zero Crossover: MACD crossed {direction} zero",
                        extra={"bot_id": BOT_ID}
                    )
                if 'signal_zero_crossover' in signal_values and signal_values['signal_zero_crossover']:
                    direction = "above" if signal_values.get('signal_above_zero', False) else "below"
                    trade_logger.info(
                        f"Signal Zero Crossover: Signal crossed {direction} zero",
                        extra={"bot_id": BOT_ID}
                    )

                # Log histogram information
                if 'histogram_trend' in signal_values:
                    histogram = float(signal_values['macd']) - float(signal_values['signal'])
                    trade_logger.info(
                        f"MACD Histogram: {signal_values['histogram_trend']} ({histogram:.7f})",
                        extra={"bot_id": BOT_ID}
                    )

                # Log signal quality metrics
                quality_metrics = []
                if 'signal_strength' in signal_values:
                    quality_metrics.append(f"Signal Strength: {signal_values['signal_strength']:.2f}")
                if 'momentum' in signal_values:
                    quality_metrics.append(f"Momentum: {signal_values['momentum']:.7f}")
                if 'signal_conviction' in signal_values:
                    quality_metrics.append(f"Signal Conviction: {signal_values['signal_conviction']:.2f}")
                if 'volatility_factor' in signal_values:
                    quality_metrics.append(f"Volatility Factor: {signal_values['volatility_factor']:.2f}")
                if 'trend_consistency' in signal_values:
                    quality_metrics.append(f"Trend Consistency: {signal_values['trend_consistency']:.2f}")

                if quality_metrics:
                    trade_logger.info(
                        f"MACD Quality Metrics: {', '.join(quality_metrics)}",
                        extra={"bot_id": BOT_ID}
                    )

        elif indicator_type == "StochRSI":
            # Extract StochRSI values
            k = signal_values.get('k', 'N/A')
            d = signal_values.get('d', 'N/A')

            # Log the StochRSI calculation details with actual config values
            rsi_length = config.RSI_LENGTH if hasattr(config, "RSI_LENGTH") else "N/A"
            k_period = config.K_PERIOD if hasattr(config, "K_PERIOD") else "N/A"
            d_period = config.D_PERIOD if hasattr(config, "D_PERIOD") else "N/A"

            trade_logger.info(
                f"StochRSI calculated (RSI Length: {rsi_length}, K Period: {k_period}, D Period: {d_period})",
                extra={"bot_id": BOT_ID}
            )

            # Log the basic StochRSI values
            trade_logger.info(
                f"StochRSI K: {k:.7f}, D: {d:.7f}",
                extra={"bot_id": BOT_ID}
            )

            # Log enhanced diagnostic data when available
            if signal_values.get('diagnostics_enabled', False):
                # Log signal direction and quality metrics
                if 'signal_direction' in signal_values:
                    trade_logger.info(
                        f"StochRSI Signal Direction: {signal_values['signal_direction']}",
                        extra={"bot_id": BOT_ID}
                    )

                # Log overbought/oversold state
                if 'is_overbought' in signal_values or 'is_oversold' in signal_values:
                    ob_status = "Overbought" if signal_values.get('is_overbought', False) else ""
                    os_status = "Oversold" if signal_values.get('is_oversold', False) else ""
                    status = ob_status or os_status or "Neutral"
                    trade_logger.info(
                        f"StochRSI State: {status}",
                        extra={"bot_id": BOT_ID}
                    )

                # Log trend information
                if 'trend' in signal_values:
                    trade_logger.info(
                        f"StochRSI Trend: {signal_values['trend']}",
                        extra={"bot_id": BOT_ID}
                    )

                # Log crossovers
                if 'k_crossover_d' in signal_values:
                    crossover = signal_values['k_crossover_d']
                    if crossover:
                        direction = "K crossed above D" if signal_values.get('k_above_d',
                                                                             False) else "K crossed below D"
                        trade_logger.info(
                            f"StochRSI Crossover: {direction}",
                            extra={"bot_id": BOT_ID}
                        )

                # Log threshold crossings
                if 'threshold_crossover' in signal_values and signal_values['threshold_crossover']:
                    threshold = signal_values.get('threshold_crossed', 'unknown')
                    direction = signal_values.get('threshold_direction', 'unknown')
                    trade_logger.info(
                        f"StochRSI Threshold Crossover: {direction} {threshold}",
                        extra={"bot_id": BOT_ID}
                    )

                # Log signal quality metrics
                quality_metrics = []
                if 'breakout_strength' in signal_values:
                    quality_metrics.append(f"Breakout Strength: {signal_values['breakout_strength']:.2f}")
                if 'directional_conviction' in signal_values:
                    quality_metrics.append(f"Directional Conviction: {signal_values['directional_conviction']:.2f}")
                if 'signal_consistency' in signal_values:
                    quality_metrics.append(f"Signal Consistency: {signal_values['signal_consistency']:.2f}")
                if 'volatility_factor' in signal_values:
                    quality_metrics.append(f"Volatility Factor: {signal_values['volatility_factor']:.2f}")

                if quality_metrics:
                    trade_logger.info(
                        f"StochRSI Quality Metrics: {', '.join(quality_metrics)}",
                        extra={"bot_id": BOT_ID}
                    )

        elif indicator_type == "TSI":
            # Extract TSI values
            tsi = signal_values.get('tsi', 'N/A')
            signal_line = signal_values.get('signal', 'N/A')

            # Log the TSI calculation details with actual config values
            tsi_long = config.TSI_LONG if hasattr(config, "TSI_LONG") else "N/A"
            tsi_short = config.TSI_SHORT if hasattr(config, "TSI_SHORT") else "N/A"
            tsi_signal = config.TSI_SIGNAL if hasattr(config, "TSI_SIGNAL") else "N/A"

            trade_logger.info(
                f"TSI calculated using {ma_type.upper() if ma_type else 'default'} moving average (Long: {tsi_long}, Short: {tsi_short}, Signal: {tsi_signal})",
                extra={"bot_id": BOT_ID}
            )

            # Log the TSI values
            trade_logger.info(
                f"TSI: {tsi:.7f}, Signal: {signal_line:.7f}",
                extra={"bot_id": BOT_ID}
            )


# Track the last position change to avoid duplicate log entries
last_position_change = {
    "from": None,
    "to": None,
    "time": None,
    "reason": None
}


def log_position_change(from_position, to_position, reason=None, realized_pnl=None, capture_pct=None):
    """
    Log position change to the trade history log.

    Args:
        from_position (str): Previous position (none, long, short)
        to_position (str): New position (none, long, short)
        reason (str, optional): Reason for the position change
        realized_pnl (float, optional): Realized profit/loss from the position
        capture_pct (float, optional): Percentage of potential profit captured
    """
    global last_position_change

    # Check if this is a duplicate of the most recent position change
    current_time = datetime.now()
    debounce_seconds = 5  # Prevent duplicate logs within this time window

    if (last_position_change["from"] == from_position and
            last_position_change["to"] == to_position and
            last_position_change["reason"] == reason and
            last_position_change["time"] is not None and
            (current_time - last_position_change["time"]).total_seconds() < debounce_seconds):
        # This is a duplicate entry within the debounce window, skip it
        logger.debug(f"Skipping duplicate position change log: {from_position} → {to_position}")
        return

    # Update the last position change record
    last_position_change = {
        "from": from_position,
        "to": to_position,
        "time": current_time,
        "reason": reason
    }
    # First log the most recent signal values
    active_indicator = getattr(config, "ACTIVE_INDICATOR", "MACD").upper()
    if active_indicator in latest_signals and latest_signals[active_indicator]["values"]:
        signal_data = latest_signals[active_indicator]

        # Only log if the signal was calculated in the last 5 minutes
        if signal_data["timestamp"] and (datetime.now() - signal_data["timestamp"]).total_seconds() < 300:
            # The log_trading_signal function will handle the signal logging part
            # Force log the signal since a position change is occurring
            if active_indicator == "MACD":
                log_trading_signal("MACD", signal_data["values"], getattr(config, "MACD_AVERAGE_TYPE", "EMA"),
                                   force_log=True)
            elif active_indicator == "STOCHRSI":
                log_trading_signal("StochRSI", signal_data["values"], force_log=True)
            elif active_indicator == "TSI":
                log_trading_signal("TSI", signal_data["values"], getattr(config, "TSI_MA_METHOD", "EMA"),
                                   force_log=True)

    # Then log the position change
    if from_position == "short" and to_position == "long":
        # Include PnL information if available
        if realized_pnl is not None and capture_pct is not None:
            trade_logger.info(
                f"Crossover detected: Switching from short to long; entering new position. Realized PnL: ${float(realized_pnl):.2f} (Captured: {float(capture_pct):.2f}%)",
                extra={"bot_id": BOT_ID}
            )
        else:
            trade_logger.info(
                "Crossover detected: Switching from short to long; entering new position.",
                extra={"bot_id": BOT_ID}
            )
    elif from_position == "long" and to_position == "short":
        # Include PnL information if available
        if realized_pnl is not None and capture_pct is not None:
            trade_logger.info(
                f"Crossover detected: Switching from long to short; entering new position. Realized PnL: ${float(realized_pnl):.2f} (Captured: {float(capture_pct):.2f}%)",
                extra={"bot_id": BOT_ID}
            )
        else:
            trade_logger.info(
                "Crossover detected: Switching from long to short; entering new position.",
                extra={"bot_id": BOT_ID}
            )
    elif from_position == "none" and to_position in ["long", "short"]:
        trade_logger.info(
            f"Initial position: Entering {to_position} position.",
            extra={"bot_id": BOT_ID}
        )
    elif to_position == "none" and from_position in ["long", "short"]:
        # Include the reason if provided (e.g., stop loss)
        if reason:
            if realized_pnl is not None and capture_pct is not None:
                trade_logger.info(
                    f"Exiting {from_position} position: {reason}. Realized PnL: ${float(realized_pnl):.2f} (Captured: {float(capture_pct):.2f}%)",
                    extra={"bot_id": BOT_ID}
                )
            else:
                trade_logger.info(
                    f"Exiting {from_position} position: {reason}",
                    extra={"bot_id": BOT_ID}
                )
        else:
            if realized_pnl is not None and capture_pct is not None:
                trade_logger.info(
                    f"Exiting {from_position} position. Realized PnL: ${float(realized_pnl):.2f} (Captured: {float(capture_pct):.2f}%)",
                    extra={"bot_id": BOT_ID}
                )
            else:
                trade_logger.info(
                    f"Exiting {from_position} position.",
                    extra={"bot_id": BOT_ID}
                )


# ---------------- PNL Tracker Implementation (inline) ----------------
# Previously in pnl_tracker.py - inlined for single file deployment
"""
PNL Tracker for Trading Bot

This module manages daily PNL tracking across different market sessions (pre-market, regular hours,
and after-market). It records trade entries/exits and maintains a JSON file with PNL data that
serves as a backup when the bot is restarted.

The tracker can recover state from Alpaca API position data during cold starts.
"""


class DailyPnlManager:
    """
    Manages daily PNL tracking across different market sessions.

    Records PNL for pre-market, regular hours, and after-market sessions.
    Handles "cold starts" by restoring state from Alpaca API position data.

    Attributes:
        pnl_file_path: Path to the JSON file storing PNL records
        current_data: Current PNL data loaded from the file
    """

    def __init__(self, pnl_file_path=None):
        """
        Initialize the DailyPnlManager.

        Args:
            pnl_file_path: Path to the JSON file storing PNL records
        """
        # Default to logs directory if path not specified
        if pnl_file_path is None:
            logs_dir = os.path.join(os.path.dirname(os.path.abspath(__file__)), "logs")
            self.pnl_file_path = os.path.join(logs_dir, "daily_pnl.json")
        else:
            self.pnl_file_path = pnl_file_path

        # Ensure the directory exists
        os.makedirs(os.path.dirname(self.pnl_file_path), exist_ok=True)

        # Track all positions with unique IDs for proper FIFO matching
        self.position_counter = 0

        # Load existing data or initialize
        self.current_data = self._load_pnl_data()

        # Always initialize the current day's data structure to ensure file creation
        self.initialize_day()

        # Cache of all positions across days for FIFO tracking
        self.all_open_positions = self._build_open_positions_cache()

        logger.info(f"PNL Manager initialized with data file: {self.pnl_file_path}")

    def _load_pnl_data(self):
        """Load PNL data from the JSON file or initialize if not exists."""
        try:
            if os.path.exists(self.pnl_file_path):
                with open(self.pnl_file_path, "r") as f:
                    return json.load(f)
            return {}
        except Exception as e:
            logger.error(f"Error loading PNL data: {e}")
            return {}

    def _build_open_positions_cache(self):
        """Build a cache of all open positions across all days for FIFO tracking."""
        all_positions = []

        # Loop through all days in the data
        for date, day_data in self.current_data.items():
            if "open_positions" in day_data:
                for position in day_data["open_positions"]:
                    # Ensure position has a unique ID for tracking
                    if "position_id" not in position:
                        self.position_counter += 1
                        position["position_id"] = f"pos_{self.position_counter}"

                    # Add entry date if not present
                    if "entry_date" not in position:
                        position["entry_date"] = date

                    # Add to our global tracking list
                    position_copy = position.copy()
                    position_copy["date_recorded"] = date
                    all_positions.append(position_copy)

        # Sort positions by entry time (FIFO order)
        all_positions.sort(key=lambda p: p.get("entry_time", ""))

        return all_positions

    def _save_pnl_data(self):
        """Save current PNL data to the JSON file."""
        try:
            # Create a deep copy of the data structure and convert all Decimal objects to float
            json_safe_data = self._prepare_data_for_json(self.current_data)

            with open(self.pnl_file_path, "w") as f:
                json.dump(json_safe_data, f, indent=2)
        except Exception as e:
            logger.error(f"Error saving PNL data: {e}")

    def _prepare_data_for_json(self, data):
        """Recursively convert Decimal objects to float for JSON serialization."""
        if isinstance(data, Decimal):
            # Convert Decimal to float for JSON serialization
            return float(data)
        elif isinstance(data, dict):
            # Process dictionary values recursively
            return {k: self._prepare_data_for_json(v) for k, v in data.items()}
        elif isinstance(data, list):
            # Process list items recursively
            return [self._prepare_data_for_json(item) for item in data]
        else:
            # Return all other types unchanged
            return data

    def _get_current_date(self, use_alpaca_clock=True, force_refresh=False):
        """Get current date string in YYYY-MM-DD format.

        Args:
            use_alpaca_clock (bool): If True, use Alpaca's clock for time, otherwise use system time
            force_refresh (bool): If True, bypass cache and get fresh date from source

        Returns:
            str: Date string in YYYY-MM-DD format
        """
        # If we have an Alpaca-verified date (set during initialization), always use that
        if hasattr(self, "_alpaca_verified_date"):
            logger.debug(f"Using Alpaca-verified date: {self._alpaca_verified_date}")
            return self._alpaca_verified_date

        # Use a class-level cached value to avoid excessive API calls
        if hasattr(self, "_cached_current_date") and not force_refresh:
            logger.debug(f"Using cached date: {self._cached_current_date}")
            return self._cached_current_date

        # Special case: Try to verify date against Alpaca's clock first
        # and force set it if available
        if 'force_align_with_alpaca_date' in globals() and trading_client is not None:
            try:
                alpaca_date = force_align_with_alpaca_date()
                if alpaca_date:
                    self._alpaca_verified_date = alpaca_date
                    return alpaca_date
            except Exception as e:
                logger.warning(f"Error force-aligning with Alpaca date: {e}")

        if use_alpaca_clock and trading_client is not None:
            try:
                # Get the current date from Alpaca's clock
                clock = trading_client.get_clock()
                current_date = clock.timestamp.strftime("%Y-%m-%d")
                # Cache the result
                self._cached_current_date = current_date
                logger.debug(f"Using Alpaca clock for date: {current_date}")
                return current_date
            except Exception as e:
                logger.warning(f"Failed to get date from Alpaca clock: {e}, falling back to system time")

        # Fallback to system time if Alpaca clock is unavailable or not requested
        current_date = datetime.now().strftime("%Y-%m-%d")
        self._cached_current_date = current_date
        return current_date

    def _get_market_session(self):
        """Determine the current market session based on time."""
        now = datetime.now(pytz.timezone('US/Eastern'))
        current_time = now.time()

        # Define market session times (Eastern Time)
        pre_market_start = datetime.strptime("04:00:00", "%H:%M:%S").time()
        regular_hours_start = datetime.strptime("09:30:00", "%H:%M:%S").time()
        regular_hours_end = datetime.strptime("16:00:00", "%H:%M:%S").time()
        after_market_end = datetime.strptime("20:00:00", "%H:%M:%S").time()

        if pre_market_start <= current_time < regular_hours_start:
            return "pre_market"
        elif regular_hours_start <= current_time < regular_hours_end:
            return "regular_hours"
        elif regular_hours_end <= current_time < after_market_end:
            return "after_market"
        else:
            return "closed_market"

    def initialize_day(self, use_alpaca_clock=True):
        """Initialize the current day in the PNL data if not exists.

        Args:
            use_alpaca_clock (bool): If True, use Alpaca's clock for time, otherwise use system time
        """
        current_date = self._get_current_date(use_alpaca_clock, force_refresh=True)
        logger.debug(f"Initializing day for date: {current_date}")
        self.initialize_day_for_date(current_date)

    def initialize_day_for_date(self, date):
        """Initialize a specific date in the PNL data if not exists.

        Args:
            date (str): Date string in YYYY-MM-DD format
        """
        if date not in self.current_data:
            self.current_data[date] = {
                "pre_market": {
                    "start_time": "04:00:00",
                    "pnl": 0.00,
                    "positions": []
                },
                "regular_hours": {
                    "start_time": "09:30:00",
                    "pnl": 0.00,
                    "positions": []
                },
                "after_market": {
                    "start_time": "16:00:00",
                    "pnl": 0.00,
                    "positions": []
                },
                "daily_total": {
                    "pnl": 0.00,
                    "capital_used": 0.00,
                    "roi_percent": 0.00
                },
                "closed_positions": [],
                "open_positions": []  # Track currently open positions
            }
            self._save_pnl_data()
            logger.info(f"Initialized new day entry for {date} in PNL tracking")

    def determine_session_from_time(self, timestamp_str):
        """Determine market session from ISO format timestamp.

        Args:
            timestamp_str (str): ISO format timestamp string

        Returns:
            str: Market session name ('pre_market', 'regular_hours', 'after_market', or 'closed_market')
        """
        try:
            # Parse timestamp
            if 'T' in timestamp_str:
                # Handle ISO format with T separator
                dt = datetime.fromisoformat(timestamp_str.replace('Z', '+00:00'))
            else:
                # Handle format like '2025-04-24 09:45:32'
                dt = datetime.strptime(timestamp_str, "%Y-%m-%d %H:%M:%S")

            # Convert to Eastern time
            eastern = pytz.timezone('US/Eastern')
            if dt.tzinfo is None:
                # Assume UTC if no timezone
                dt = dt.replace(tzinfo=pytz.UTC)
            dt_eastern = dt.astimezone(eastern)

            # Extract time
            current_time = dt_eastern.time()

            # Define market session times (Eastern Time)
            pre_market_start = datetime.strptime("04:00:00", "%H:%M:%S").time()
            regular_hours_start = datetime.strptime("09:30:00", "%H:%M:%S").time()
            regular_hours_end = datetime.strptime("16:00:00", "%H:%M:%S").time()
            after_market_end = datetime.strptime("20:00:00", "%H:%M:%S").time()

            if pre_market_start <= current_time < regular_hours_start:
                return "pre_market"
            elif regular_hours_start <= current_time < regular_hours_end:
                return "regular_hours"
            elif regular_hours_end <= current_time < after_market_end:
                return "after_market"
            else:
                return "closed_market"
        except Exception as e:
            logger.error(f"Error determining session from timestamp {timestamp_str}: {e}")
            return "regular_hours"  # Default to regular hours on error

    def rebuild_day_from_orders(self, date, trades, open_positions, alpaca_pl_change=None):
        """Rebuild a day's PNL data using order history.

        Args:
            date (str): Date string in YYYY-MM-DD format
            trades (list): List of trades with realized PNL information
            open_positions (dict): Dictionary of open positions
            alpaca_pl_change (float, optional): Alpaca's reported P&L change for reconciliation
        """
        try:
            # Initialize the day if needed
            self.initialize_day_for_date(date)

            # Clear existing closed positions to prevent duplicates
            self.current_data[date]["closed_positions"] = []

            # Update closed positions with trades
            for trade in trades:
                # Skip trades without realized PNL (shouldn't happen, but just in case)
                if "realized_pnl" not in trade:
                    continue

                # Create closed position record
                closed_position = {
                    "position_id": trade.get("position_id", f"order_{trade.get('order_id', 'unknown')}"),
                    "symbol": trade["symbol"],
                    "quantity": trade["quantity"],
                    "exit_price": trade["exit_price"],
                    "realized_pnl": trade["realized_pnl"],
                    "exit_time": trade["exit_time"],
                    "exit_date": date,
                    "exit_session": self.determine_session_from_time(trade["exit_time"])
                }

                # Add to closed positions
                self.current_data[date]["closed_positions"].append(closed_position)

            # Recalculate realized PNL with increased precision using Decimal
            realized_pnl = sum(Decimal(str(pos["realized_pnl"]))
                               for pos in self.current_data[date]["closed_positions"])

            # Log individual position PNL contributions for debugging
            logger.debug(f"PNL Breakdown for {date} by position:")
            for pos in self.current_data[date]["closed_positions"]:
                logger.debug(
                    f"  {pos.get('symbol')}: Qty={pos.get('quantity')}, Exit=${pos.get('exit_price')}, PNL=${pos.get('realized_pnl')}")

            # Convert to float for compatibility with existing code
            realized_pnl_float = float(realized_pnl)

            # Update daily total realized PNL
            self.current_data[date]["daily_total"]["pnl"] = realized_pnl_float

            # Update realized PNL tracking in state manager if applicable
            try:
                if 'state_manager' in globals() and state_manager is not None and hasattr(state_manager,
                                                                                          'cumulative_realized_pnl'):
                    # Calculate total realized PNL across all days
                    total_realized = sum(
                        float(day_data.get("daily_total", {}).get("pnl", 0))
                        for day_data in self.current_data.values()
                    )

                    logger.info(f"Total realized PNL from PNL manager: ${total_realized:.2f}")

                    # If the state manager's value differs significantly, update it
                    if abs(float(state_manager.cumulative_realized_pnl) - total_realized) > 1.0:
                        logger.info(
                            f"Updating state manager realized PNL from ${float(state_manager.cumulative_realized_pnl):.2f} to ${total_realized:.2f}")
                        state_manager.cumulative_realized_pnl = Decimal(str(total_realized))
            except Exception as e:
                logger.error(f"Error synchronizing realized PNL with state manager: {e}")

            # Save changes
            self._save_pnl_data()

            # Log detailed PNL information
            logger.info(f"Rebuilt PNL for {date} from {len(trades)} trades, realized PNL: ${realized_pnl:.2f}")

            # Compare with Alpaca's reported PNL if available
            if alpaca_pl_change is not None:
                # Calculate our total PNL (realized + unrealized) for comparison
                our_total_pnl = realized_pnl
                # Add unrealized PNL if we have open positions with market values
                for symbol, positions in open_positions.items():
                    for position in positions:
                        if 'market_value' in position and 'cost_basis' in position:
                            position_unrealized = float(position['market_value']) - float(position['cost_basis'])
                            our_total_pnl += position_unrealized

                # Compare our calculation with Alpaca's
                discrepancy = abs(our_total_pnl - alpaca_pl_change)
                logger.info(f"PNL Comparison - Our calculation: ${our_total_pnl:.2f}, Alpaca: ${alpaca_pl_change:.2f}")

                if discrepancy > 1.0:  # More than $1 difference
                    logger.warning(
                        f"PNL DISCREPANCY DETECTED: ${discrepancy:.2f} difference between our calculation and Alpaca")
                    # Log details to help diagnose the issue
                    logger.warning(
                        f"PNL Components - Realized: ${realized_pnl:.2f}, Our Total: ${our_total_pnl:.2f}, Alpaca: ${alpaca_pl_change:.2f}")

                    # Log detailed per-trade information to help diagnose discrepancies
                    if discrepancy > 20.0:  # Any significant discrepancy over $20
                        logger.warning(
                            f"Detected ${discrepancy:.2f} PNL discrepancy. Performing detailed trade analysis...")
                        # Log individual trades to find the source of discrepancies
                        for i, trade in enumerate(trades):
                            logger.info(
                                f"Trade {i + 1}: Symbol={trade['symbol']}, Size={trade['quantity']}, PNL=${float(trade.get('realized_pnl', 0)):.2f}")
                        logger.warning(f"Please check position quantities match Alpaca and verify price calculations.")

            return True
        except Exception as e:
            logger.error(f"Error rebuilding day from orders for {date}: {e}")
            return False

    def restore_from_alpaca_position(self, position_data):
        """
        Restore PNL tracking state from Alpaca position data during cold start.

        Args:
            position_data: Position data from Alpaca API
        """
        # Extract position details from Alpaca data
        try:
            symbol = position_data.symbol
            qty = abs(float(position_data.qty))
            side = "short" if float(position_data.qty) < 0 else "long"
            entry_price = float(position_data.avg_entry_price)
            current_price = float(position_data.current_price)
            cost_basis = abs(float(position_data.cost_basis))
            unrealized_pl = float(position_data.unrealized_pl)

            # Initialize day if needed
            self.initialize_day()
            current_date = self._get_current_date()
            current_session = self._get_market_session()

            # Create a unique position ID
            self.position_counter += 1
            position_id = f"pos_{self.position_counter}"

            # Prepare position data for JSON
            position = {
                "position_id": position_id,
                "symbol": symbol,
                "side": side,
                "quantity": qty,
                "entry_price": entry_price,
                "current_price": current_price,
                "cost_basis": cost_basis,
                "unrealized_pnl": unrealized_pl,
                "entry_date": current_date,
                "entry_time": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
                "entry_session": current_session
            }

            # Check if we already have this position recorded by symbol and side
            # Only consider positions in our all_open_positions cache
            matching_positions = [p for p in self.all_open_positions
                                  if p["symbol"] == symbol and p["side"] == side]

            if matching_positions:
                # Update existing positions
                for existing_pos in matching_positions:
                    # Update with latest prices but keep original entry info
                    existing_pos["current_price"] = current_price
                    # Allocate unrealized PNL proportionally based on quantity
                    total_qty = sum(p["quantity"] for p in matching_positions)
                    if total_qty > 0:
                        position_pct = existing_pos["quantity"] / total_qty
                        existing_pos["unrealized_pnl"] = unrealized_pl * position_pct

                # No need to add a new position
                logger.info(f"Updated {len(matching_positions)} existing positions for {symbol} from Alpaca API")
            else:
                # Add as a new position to both the daily record and global tracking
                self.current_data[current_date]["open_positions"].append(position)

                # Add to global tracking with date_recorded field
                position_copy = position.copy()
                position_copy["date_recorded"] = current_date
                self.all_open_positions.append(position_copy)

                # Update capital used for today
                self.current_data[current_date]["daily_total"]["capital_used"] += cost_basis

                logger.info(f"Restored position from Alpaca API: {symbol} {side.upper()} {qty} @ ${entry_price}")

            # Update daily unrealized PNL across all dates with open positions
            for date in self.current_data:
                # Only process dates with the open_positions structure
                if "open_positions" not in self.current_data[date]:
                    continue

                # Calculate total unrealized PNL for this date's positions
                date_positions = [p for p in self.all_open_positions if p["date_recorded"] == date]
                date_unrealized_pnl = sum(float(p.get("unrealized_pnl", 0)) for p in date_positions)

                # Update daily total with combination of realized + unrealized PNL
                realized_pnl = sum(float(pos.get("realized_pnl", 0))
                                   for pos in self.current_data[date]["closed_positions"])

                total_pnl = realized_pnl + date_unrealized_pnl
                self.current_data[date]["daily_total"]["pnl"] = total_pnl

                # Recalculate ROI if we have capital used
                capital_used = self.current_data[date]["daily_total"]["capital_used"]
                if capital_used > 0:
                    roi = (total_pnl / capital_used) * 100
                    self.current_data[date]["daily_total"]["roi_percent"] = roi

            # Save all changes
            self._save_pnl_data()

        except Exception as e:
            logger.error(f"Error restoring from Alpaca position: {e}")

    def record_position_entry(self, symbol, entry_price, quantity, side, capital_used):
        """
        Record a new position entry.

        Args:
            symbol (str): Trading symbol
            entry_price (float): Entry price
            quantity (float): Position quantity
            side (str): 'long' or 'short'
            capital_used (float): Amount of capital used for the entry
        """
        try:
            # Initialize today's data structure if needed
            self.initialize_day()
            # Always force refresh date when recording positions
            current_date = self._get_current_date(force_refresh=True)
            current_session = self._get_market_session()

            # Skip if closed market
            if current_session == "closed_market":
                logger.warning("Attempted to record entry during closed market")
                return

            # Convert to float to ensure JSON compatibility
            entry_price = float(entry_price)
            quantity = float(quantity)
            capital_used = float(capital_used)

            # Assign a unique position ID for FIFO tracking
            self.position_counter += 1
            position_id = f"pos_{self.position_counter}"

            # Create entry record
            entry = {
                "position_id": position_id,
                "symbol": symbol,
                "side": side,
                "quantity": quantity,
                "entry_price": entry_price,
                "cost_basis": capital_used,
                "entry_time": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
                "entry_date": current_date,
                "entry_session": current_session
            }

            # Add to open positions for this day
            self.current_data[current_date]["open_positions"].append(entry)

            # Also add to our global tracking list
            entry_copy = entry.copy()
            entry_copy["date_recorded"] = current_date
            self.all_open_positions.append(entry_copy)

            # Update session and total capital used
            self.current_data[current_date]["daily_total"]["capital_used"] += capital_used

            # Save to file
            self._save_pnl_data()
            logger.debug(
                f"Recorded position entry: {symbol} {side.upper()} {quantity} @ ${entry_price} (ID: {position_id})")

        except Exception as e:
            logger.error(f"Error recording position entry: {e}")

    def record_closed_position(self, symbol, exit_price, quantity, realized_pnl):
        """
        Record a closed position and move it from open_positions to closed_positions.
        Uses FIFO (First In, First Out) logic to match positions across days.

        Args:
            symbol (str): Trading symbol
            exit_price (float): Exit price
            quantity (float): Quantity closed
            realized_pnl (float): Realized PNL from this exit
        """
        try:
            # Initialize today's data structure if needed
            self.initialize_day()
            # Always force refresh date when recording positions
            current_date = self._get_current_date(force_refresh=True)
            logger.debug(f"Recording closed position for date: {current_date}")
            current_session = self._get_market_session()

            # Skip if closed market
            if current_session == "closed_market":
                logger.warning("Attempted to record exit during closed market")
                return

            # Convert to float to ensure JSON compatibility
            exit_price = float(exit_price)
            quantity_to_close = float(quantity)
            original_quantity = quantity_to_close  # Keep track of original quantity
            realized_pnl = float(realized_pnl)

            # Filter open positions for this symbol and sort by entry time (FIFO)
            symbol_positions = [p for p in self.all_open_positions if p["symbol"] == symbol]
            symbol_positions.sort(key=lambda p: p.get("entry_time", ""))

            if not symbol_positions:
                logger.warning(f"No open positions found for {symbol}")
                return

            # Track positions that need updating across all days
            closed_positions = []
            remaining_positions = []
            total_pnl_allocated = 0.0
            positions_to_update = set()  # Track which dates need their positions updated

            # FIFO matching - close oldest positions first
            for position in symbol_positions:
                if quantity_to_close <= 0:
                    # We've closed the required quantity
                    remaining_positions.append(position)
                    continue

                position_qty = position["quantity"]
                position_entry_date = position["date_recorded"]
                positions_to_update.add(position_entry_date)  # Mark this date for updating

                # Calculate how much of this position to close
                qty_from_this_position = min(position_qty, quantity_to_close)
                qty_remaining = position_qty - qty_from_this_position

                # Calculate portion of realized PNL for this position
                # Proportional allocation based on quantity closed from this position
                position_pnl = realized_pnl * (qty_from_this_position / original_quantity)
                total_pnl_allocated += position_pnl

                if qty_remaining <= 0.0001:  # Allow for floating point precision
                    # Position fully closed
                    closed_position = position.copy()
                    closed_position.update({
                        "exit_price": exit_price,
                        "exit_time": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
                        "exit_date": current_date,
                        "exit_session": current_session,
                        "realized_pnl": position_pnl
                    })
                    closed_positions.append(closed_position)
                else:
                    # Position partially closed - create two records

                    # 1. The closed portion
                    closed_portion = position.copy()
                    closed_portion.update({
                        "quantity": qty_from_this_position,
                        "exit_price": exit_price,
                        "exit_time": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
                        "exit_date": current_date,
                        "exit_session": current_session,
                        "realized_pnl": position_pnl,
                        "cost_basis": (position["cost_basis"] * qty_from_this_position / position_qty)
                    })
                    closed_positions.append(closed_portion)

                    # 2. The remaining portion stays open
                    position["quantity"] = qty_remaining
                    # Recalculate cost basis proportionally
                    position["cost_basis"] = position["cost_basis"] * (qty_remaining / position_qty)
                    remaining_positions.append(position)

                # Reduce the quantity still to be closed
                quantity_to_close -= qty_from_this_position

            # Add any positions for other symbols back to the list
            for p in self.all_open_positions:
                if p["symbol"] != symbol:
                    remaining_positions.append(p)

            # Update our global tracking list
            self.all_open_positions = remaining_positions

            # Update each date's data where positions were modified
            for date_to_update in positions_to_update:
                # Get the positions for this date that remain open
                open_for_date = [p.copy() for p in remaining_positions if p["date_recorded"] == date_to_update]

                # Remove the date_recorded field which is only for our tracking
                for p in open_for_date:
                    if "date_recorded" in p:
                        del p["date_recorded"]

                # Update the open positions for this date
                self.current_data[date_to_update]["open_positions"] = open_for_date

            # Add closed positions to today's record
            for closed_pos in closed_positions:
                # Remove tracking fields before storing
                closed_copy = closed_pos.copy()
                if "date_recorded" in closed_copy:
                    del closed_copy["date_recorded"]
                self.current_data[current_date]["closed_positions"].append(closed_copy)

            # Update session PNL for today
            self.current_data[current_date][current_session]["pnl"] += realized_pnl

            # Update daily total for today
            self.current_data[current_date]["daily_total"]["pnl"] += realized_pnl

            # Recalculate ROI for today
            capital_used = self.current_data[current_date]["daily_total"]["capital_used"]
            if capital_used > 0:
                total_pnl = self.current_data[current_date]["daily_total"]["pnl"]
                roi = (total_pnl / capital_used) * 100
                self.current_data[current_date]["daily_total"]["roi_percent"] = roi

            # Save updated data
            self._save_pnl_data()

            if closed_positions:
                logger.info(f"Recorded closed position: {symbol} {quantity} @ ${exit_price}, PNL: ${realized_pnl:.2f}")
            else:
                logger.warning(f"Could not find matching open position for {symbol} to close")

        except Exception as e:
            logger.error(f"Error recording closed position: {e}")

    def update_unrealized_pnl(self, symbol, current_price, unrealized_pnl):
        """
        Update the unrealized PNL for open positions of a symbol across all days.

        Args:
            symbol (str): Trading symbol
            current_price (float): Current market price
            unrealized_pnl (float): Current unrealized PNL from Alpaca
        """
        try:
            # Initialize today's data structure if needed
            self.initialize_day()
            # Always force refresh date when updating PNL
            current_date = self._get_current_date(force_refresh=True)
            current_session = self._get_market_session()

            # Skip if closed market
            if current_session == "closed_market":
                return

            # Convert to float to ensure JSON compatibility
            current_price = float(current_price)
            unrealized_pnl = float(unrealized_pnl)

            # Get all open positions for this symbol
            symbol_positions = [p for p in self.all_open_positions if p["symbol"] == symbol]
            if not symbol_positions:
                return

            # Calculate the total quantity of all open positions for this symbol
            total_quantity = sum(float(p["quantity"]) for p in symbol_positions)
            if total_quantity <= 0:
                return

            # Update each position's unrealized PNL proportionally
            dates_to_update = set()
            for position in symbol_positions:
                # Calculate this position's share of the unrealized PNL based on its quantity
                position_qty = float(position["quantity"])
                position_pct = position_qty / total_quantity
                position_unrealized_pnl = unrealized_pnl * position_pct

                # Update the position with current price and unrealized PNL
                position["current_price"] = current_price
                position["unrealized_pnl"] = position_unrealized_pnl

                # Track which dates need to be updated
                dates_to_update.add(position["date_recorded"])

            # Update each date's data
            for date in dates_to_update:
                # Calculate total unrealized PNL for this date
                date_positions = [p for p in self.all_open_positions
                                  if p["date_recorded"] == date]
                date_unrealized_pnl = sum(float(p.get("unrealized_pnl", 0))
                                          for p in date_positions)

                # Update open positions for this date
                open_positions_for_date = []
                for p in self.all_open_positions:
                    if p["date_recorded"] == date:
                        p_copy = p.copy()
                        if "date_recorded" in p_copy:
                            del p_copy["date_recorded"]
                        open_positions_for_date.append(p_copy)

                self.current_data[date]["open_positions"] = open_positions_for_date

                # Update daily total with combination of realized + unrealized PNL
                realized_pnl = sum(float(pos.get("realized_pnl", 0))
                                   for pos in self.current_data[date]["closed_positions"])

                total_pnl = realized_pnl + date_unrealized_pnl
                self.current_data[date]["daily_total"]["pnl"] = total_pnl

                # Recalculate ROI
                capital_used = self.current_data[date]["daily_total"]["capital_used"]
                if capital_used > 0:
                    roi = (total_pnl / capital_used) * 100
                    self.current_data[date]["daily_total"]["roi_percent"] = roi

            # Save updated data
            self._save_pnl_data()

            logger.debug(f"Updated unrealized PNL for {symbol} @ ${current_price}: ${unrealized_pnl:.2f}")

        except Exception as e:
            logger.error(f"Error updating unrealized PNL: {e}")

    def get_daily_summary(self, date=None, use_alpaca_clock=True):
        """
        Get a summary of PNL for a specific date.

        Args:
            date (str, optional): Date in YYYY-MM-DD format. Defaults to current date.
            use_alpaca_clock (bool): If True, use Alpaca's clock for time, otherwise use system time

        Returns:
            dict: PNL summary for the specified date
        """
        if date is None:
            # Force refresh date when getting daily summary
            date = self._get_current_date(use_alpaca_clock, force_refresh=True)
            logger.debug(f"Getting daily summary for date: {date}")

        if date in self.current_data:
            return self.current_data[date]
        else:
            logger.warning(f"No data found for date: {date}")
            return None

    def check_and_reset_daily_pnl(self):
        """
        Check if the current date has changed and reset the daily PNL if needed.
        Uses Alpaca's clock for consistent timing regardless of travel.
        Makes a backup copy of the previous file before resetting.

        Returns:
            bool: True if a reset was performed, False otherwise
        """
        try:
            # Attempt to use the force_align function first to ensure perfect alignment with Alpaca
            alpaca_verified_date = None
            if 'force_align_with_alpaca_date' in globals() and trading_client is not None:
                try:
                    alpaca_verified_date = force_align_with_alpaca_date()
                    if alpaca_verified_date:
                        # Set this date as THE date to use
                        self._alpaca_verified_date = alpaca_verified_date
                        logger.info(f"✅ Using verified Alpaca date: {alpaca_verified_date}")
                except Exception as e:
                    logger.warning(f"Could not force-align with Alpaca date: {e}")

            # Get current date, preferring the Alpaca-verified date
            current_date = alpaca_verified_date if alpaca_verified_date else self._get_current_date(
                use_alpaca_clock=True, force_refresh=True)
            logger.info(f"Current date according to Alpaca clock: {current_date}")

            # Get the latest date in the PNL data
            latest_date = None
            if self.current_data:
                latest_date = max(self.current_data.keys())
                logger.info(f"Latest date in PNL data: {latest_date}")

            # If there's no data yet or the date has changed, we need to reset
            if latest_date is None or latest_date != current_date:
                # Backup the existing file if it exists
                if os.path.exists(self.pnl_file_path):
                    # Create backup filename with timestamp
                    backup_dir = os.path.join(os.path.dirname(self.pnl_file_path), "pnl_history")
                    os.makedirs(backup_dir, exist_ok=True)
                    timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")

                    # If we have a latest date, use that in the filename
                    if latest_date:
                        backup_filename = f"daily_pnl_{latest_date}_{timestamp}.json"
                    else:
                        backup_filename = f"daily_pnl_backup_{timestamp}.json"

                    backup_path = os.path.join(backup_dir, backup_filename)

                    # Copy the file
                    shutil.copy2(self.pnl_file_path, backup_path)
                    logger.info(f"Backed up daily PNL file to: {backup_path}")

                # Create a new data structure with only the current date
                if current_date in self.current_data:
                    # Keep only the current date's data
                    preserved_data = {current_date: self.current_data[current_date]}
                else:
                    # Initialize new data for the current date
                    preserved_data = {}
                    self.initialize_day_for_date(current_date)
                    preserved_data[current_date] = self.current_data[current_date]

                # Replace the current data with only the preserved data
                self.current_data = preserved_data

                # Rebuild the open positions cache with only current data
                self.all_open_positions = self._build_open_positions_cache()

                # Save the reset data to file
                self._save_pnl_data()

                logger.info(f"Reset daily PNL for new date: {current_date}")
                return True

            return False
        except Exception as e:
            logger.error(f"Error checking and resetting daily PNL: {e}")
            return False


# Singleton instance for global access
_pnl_manager_instance = None


def get_pnl_manager():
    """Get the singleton instance of the PNL manager."""
    global _pnl_manager_instance
    if _pnl_manager_instance is None:
        _pnl_manager_instance = DailyPnlManager()
    return _pnl_manager_instance


def force_align_with_alpaca_date():
    """
    Get the current date from Alpaca's clock and force all date calculations to align with it.
    This is crucial for ensuring PNL tracking uses the same date as Alpaca's trading API.

    Returns:
        str: Date string in YYYY-MM-DD format from Alpaca, or None if not available
    """
    try:
        if trading_client is None:
            logger.warning("Trading client not initialized, cannot synchronize date with Alpaca")
            return None

        # Get the current date from Alpaca's clock (their source of truth)
        clock = trading_client.get_clock()
        alpaca_date = clock.timestamp.strftime("%Y-%m-%d")
        logger.info(f"📅 Alpaca clock date: {alpaca_date}")

        # Get local system date for comparison
        system_date = datetime.now().strftime("%Y-%m-%d")

        # Log if there's a discrepancy
        if alpaca_date != system_date:
            logger.warning(f"Date discrepancy detected: Alpaca says {alpaca_date}, system says {system_date}")
            logger.warning("Using Alpaca's date as the source of truth")

        return alpaca_date
    except Exception as e:
        logger.error(f"Error getting date from Alpaca clock: {e}")
        return None


async def initialize_pnl_tracking(trading_client=None):
    """
    Initialize PNL tracking system, including recovery from cold starts.
    Also checks if a new day has started and resets the daily PNL file if needed.
    Ensures strict date alignment with Alpaca's API.

    Args:
        trading_client: Alpaca trading client instance
    """
    global _pnl_manager_instance

    # Initialize PNL manager instance
    pnl_manager = get_pnl_manager()

    # Force synchronize with Alpaca's date before doing anything else
    if trading_client:
        # Get current date from Alpaca (source of truth)
        alpaca_date = force_align_with_alpaca_date()

        if alpaca_date:
            # Store this in the PNL manager for consistent reference
            pnl_manager._cached_current_date = alpaca_date
            pnl_manager._alpaca_verified_date = alpaca_date
            logger.info(f"PNL manager synchronized with Alpaca date: {alpaca_date}")

            # Ensure data exists for this date
            pnl_manager.initialize_day_for_date(alpaca_date)

    # Check if we need to reset for a new day, using the Alpaca-verified date
    pnl_manager.check_and_reset_daily_pnl()

    # Recover state from Alpaca if available (cold start recovery)
    if trading_client:
        try:
            # Get all positions from Alpaca
            positions = trading_client.get_all_positions()

            if positions:
                logger.info(f"Recovering PNL state from {len(positions)} Alpaca positions")
                for position in positions:
                    pnl_manager.restore_from_alpaca_position(position)
            else:
                logger.info("No open positions found in Alpaca account for PNL recovery")

        except Exception as e:
            logger.error(f"Error initializing PNL tracking from Alpaca: {e}")

    return pnl_manager


# ---------------- State Manager & Bot Configuration ----------------


def _on_position_entry(symbol, entry_price, quantity, side, capital_used):
    try:
        if pnl_manager:
            pnl_manager.record_position_entry(
                symbol=symbol,
                entry_price=entry_price,
                quantity=quantity,
                side=side,
                capital_used=capital_used,
            )
    except Exception as e:
        logger.error(f"Error recording position entry via callback: {e}")


state_manager = StateManager(on_position_entry=_on_position_entry)


# ---------------- New Scaling Configuration Parameters ----------------



class TradingLogicWrapper:
    """Wrapper class to provide an interface for obtaining active market data."""

    async def get_active_df(self) -> pd.DataFrame:
        global aggregated_data
        if aggregated_data is not None and not aggregated_data.empty:
            return aggregated_data.copy(deep=True)
        default_days = 1
        df = await fetch_data(config.SYMBOL, config.TIMEFRAME, default_days)
        return df.copy(deep=True) if df is not None else pd.DataFrame()


# ---------------- New Helper Function for Desired Quantity ----------------
async def get_desired_quantity() -> Decimal:
    q = config.QUANTITY
    if isinstance(q, str) and q.strip().lower() in ["max", "max+"]:
        current_price = await get_current_price(config.SYMBOL)
        _, computed = can_afford_order(q, current_price, buffer=1.02)
        return computed
    else:
        return safe_decimal_conversion(q).quantize(Decimal("1"), rounding=ROUND_DOWN)


# ---------------- New Helper Function for Actual Exit Quantity ----------------
async def calculate_actual_exit_qty(side: str) -> Decimal:
    """
    Calculates the actual available quantity for an exit order by
    checking both API and local state. Prioritizes the API data
    for safety.

    Args:
        side (str): The order side ("buy" for short exits, "sell" for long exits)

    Returns:
        Decimal: The actual quantity available to close
    """
    symbol = config.SYMBOL
    position_type = "long" if side.lower() == "sell" else "short"

    # First check Alpaca API for the most accurate data
    api_qty = Decimal("0")
    try:
        loop = asyncio.get_running_loop()
        api_position = await asyncio.wait_for(
            loop.run_in_executor(
                None, lambda: trading_client.get_open_position(symbol)
            ),
            timeout=5.0,
        )
        if api_position is not None:
            api_qty = abs(safe_decimal_conversion(api_position.qty))
            logger.debug(f"API position for {symbol}: {api_qty} shares")
    except asyncio.TimeoutError:
        logger.error(f"Timeout while fetching {symbol} position from API")
    except Exception as e:
        if "position does not exist" in str(e).lower():
            logger.debug(f"No API position found for {symbol}")
        else:
            logger.warning(f"Error fetching {symbol} position from API: {e}")

    # Then check local state as a fallback
    local_qty = Decimal("0")
    if position_type in state_manager.positions:
        local_qty = abs(
            safe_decimal_conversion(
                state_manager.positions[position_type].get("qty", "0")
            )
        )

    # Compare the two quantities
    if api_qty > 0:
        # API has a position, use that value (source of truth)
        logger.debug(f"Using API quantity for exit: {api_qty}")
        return api_qty
    elif local_qty > 0:
        # API shows no position but local state does
        logger.warning(
            f"API shows no position but local state shows {local_qty} shares. "
            f"Using local quantity for exit, but this indicates a potential state discrepancy."
        )
        return local_qty
    else:
        # Neither API nor local state shows a position
        logger.info(
            f"No position found for {position_type} in either API or local state."
        )
        return Decimal("0")




def current_timestamp():
    return datetime.now(pytz.timezone("America/New_York")).strftime("%Y-%m-%d %H:%M:%S")


def can_afford_order(qty, symbol_price, buffer=1.02):
    try:
        account_info = trading_client.get_account()
        buying_power = safe_decimal_conversion(account_info.buying_power)
        buffer_dec = safe_decimal_conversion(buffer)
        symbol_price_dec = safe_decimal_conversion(symbol_price)
        if isinstance(qty, str) and qty.strip().lower() in ["max", "max+"]:
            max_shares = (buying_power / (symbol_price_dec * buffer_dec)).quantize(
                Decimal("1"), rounding=ROUND_DOWN
            )
            return True, max_shares
        qty_dec = safe_decimal_conversion(qty)
        estimated_cost = qty_dec * symbol_price_dec * buffer_dec
        logger.debug(
            "Margin check: Buying power %s, cost %s", buying_power, estimated_cost
        )
        if buying_power >= estimated_cost:
            return True, qty_dec.quantize(Decimal("1"), rounding=ROUND_DOWN)
        elif symbol_price_dec == 0:
            return False, Decimal("0")
        else:
            max_shares = (buying_power / (symbol_price_dec * buffer_dec)).quantize(
                Decimal("1"), rounding=ROUND_DOWN
            )
            return False, max_shares
    except Exception as e:
        logger.warning("Margin check failed: %s", e)
        try:
            return True, safe_decimal_conversion(qty).quantize(
                Decimal("1"), rounding=ROUND_DOWN
            )
        except Exception:
            return True, Decimal("0")


async def calculate_remaining_entry_qty(side: str) -> Decimal:
    desired_qty = await get_desired_quantity()

    # For a new position, if scaling is enabled, return the scaling amount instead of full quantity
    if state_manager.current_position == "none" and config.SCALING_ENABLED:
        scaling_amount = safe_decimal_conversion(config.SCALING_AMOUNT).quantize(
            Decimal("1"), rounding=ROUND_DOWN
        )
        logger.info(
            f"Scaling enabled - placing initial entry with {scaling_amount} shares instead of {desired_qty} (side: {side})"
        )
        return scaling_amount

    # Enhanced logging for existing positions
    if state_manager.current_position != "none":
        logger.debug(
            f"Calculate remaining entry - current position: {state_manager.current_position}, desired: {desired_qty}, scaling enabled: {config.SCALING_ENABLED}"
        )

    # For existing positions
    if (
            side.lower() == "buy"
            and state_manager.current_position == "long"
            and "long" in state_manager.positions
    ):
        current_qty = safe_decimal_conversion(state_manager.positions["long"]["qty"])
        diff = max(desired_qty - current_qty, Decimal("0"))
        logger.debug(f"Long position: current_qty={current_qty}, diff={diff}")
        return diff.quantize(Decimal("1"), rounding=ROUND_DOWN)
    elif (
            side.lower() == "sell"
            and state_manager.current_position == "short"
            and "short" in state_manager.positions
    ):
        current_qty = abs(
            safe_decimal_conversion(state_manager.positions["short"]["qty"])
        )
        diff = max(desired_qty - current_qty, Decimal("0"))
        logger.debug(f"Short position: current_qty={current_qty}, diff={diff}")
        return diff.quantize(Decimal("1"), rounding=ROUND_DOWN)
    else:
        # This can happen when:
        # 1. We're starting a new position
        # 2. We're switching from long to short or vice versa
        logger.debug(
            f"No matching position for {side}, returning full desired_qty={desired_qty}"
        )
        return desired_qty.quantize(Decimal("1"), rounding=ROUND_DOWN)


async def get_api_position_qty(symbol: str) -> Decimal:
    """Get the actual available position quantity from Alpaca API.

    Args:
        symbol: The symbol to check position for

    Returns:
        The actual quantity available from Alpaca API, or 0 if no position exists
    """
    try:
        loop = asyncio.get_running_loop()
        try:
            # Get position directly from API with timeout
            api_position = await asyncio.wait_for(
                loop.run_in_executor(
                    None, lambda: trading_client.get_open_position(symbol)
                ),
                timeout=5.0
            )
            if api_position is not None:
                return abs(safe_decimal_conversion(api_position.qty)).quantize(
                    Decimal("1"), rounding=ROUND_DOWN
                )
        except Exception as e:
            if "position does not exist" in str(e).lower():
                logger.debug(f"No API position found for {symbol}")
            else:
                logger.warning(f"Error fetching position quantity from API: {e}")
    except Exception as e:
        logger.error(f"Unexpected error in get_api_position_qty: {e}")

    return Decimal("0")


async def calculate_remaining_close_qty(side: str, symbol: str = None) -> Decimal:
    """Calculate the remaining quantity that can be closed, verifying with Alpaca API.

    Args:
        side: The side of the order ("buy" for closing shorts, "sell" for closing longs)
        symbol: The symbol to check (defaults to config.SYMBOL)

    Returns:
        The quantity available for closing, based on API data with state manager fallback
    """
    if symbol is None:
        symbol = config.SYMBOL

    # First check Alpaca API for the most accurate quantity
    api_qty = await get_api_position_qty(symbol)

    # If API shows quantity, trust that first
    if api_qty > Decimal("0"):
        logger.debug(f"Using API quantity for {side} order: {api_qty}")
        return api_qty

    # Fallback to state manager if API fails or returns 0
    if side.lower() == "sell" and "long" in state_manager.positions:
        local_qty = safe_decimal_conversion(state_manager.positions["long"]["qty"]).quantize(
            Decimal("1"), rounding=ROUND_DOWN
        )
        logger.debug(f"API returned no position, using local state qty: {local_qty}")
        return local_qty
    elif side.lower() == "buy" and "short" in state_manager.positions:
        local_qty = abs(
            safe_decimal_conversion(state_manager.positions["short"]["qty"])
        ).quantize(Decimal("1"), rounding=ROUND_DOWN)
        logger.debug(f"API returned no position, using local state qty: {local_qty}")
        return local_qty

    return Decimal("0")


def retry(
        max_retries=5,
        backoff_factor=3,
        allowed_exceptions=(Exception,),
        status_codes=(429, 500, 502, 503, 504),
):
    # Create a simple logger for the retry decorator
    retry_logger = logging.getLogger("RetryLogger")
    if not retry_logger.handlers:
        retry_handler = logging.StreamHandler()
        retry_formatter = logging.Formatter(
            "[%(asctime)s] - [RetryLogger] - %(levelname)s - %(message)s"
        )
        retry_handler.setFormatter(retry_formatter)
        retry_logger.addHandler(retry_handler)
        retry_logger.setLevel(logging.WARNING)

    def decorator_retry(func):
        @wraps(func)
        async def wrapper_retry(*args, **kwargs):
            retries = 0
            while retries < max_retries:
                try:
                    return await func(*args, **kwargs)
                except allowed_exceptions as e:
                    retries += 1
                    wait = backoff_factor ** retries
                    retry_logger.warning(
                        "Exception in %s: %s. Retrying in %s seconds... (%s/%s)",
                        func.__name__,
                        e,
                        wait,
                        retries,
                        max_retries,
                    )
                    await asyncio.sleep(wait)
            retry_logger.critical(
                "Failed after %s retries in %s.", max_retries, func.__name__
            )
            raise Exception(
                "Function %s failed after %s retries." % (func.__name__, max_retries)
            )

        return wrapper_retry

    return decorator_retry


class RetryError(Exception):
    pass


@retry(max_retries=5, backoff_factor=3)
async def initialize_alpaca():
    global trading_client, historical_data_client
    try:
        trading_client, historical_data_client = await create_alpaca_clients(
            APCA_API_KEY_ID, APCA_API_SECRET_KEY, paper=True
        )
        return trading_client, historical_data_client
    except Exception as e:
        logger.error("Error initializing Alpaca clients: %s", e)
        raise e


async def cancel_all_existing_orders(is_shutdown=False):
    """
    Cancel all existing orders in the Alpaca account.

    During normal operation, this ensures the bot has full control over order management.
    During shutdown, this uses a more direct approach to ensure all orders are cancelled.

    Args:
        is_shutdown (bool): Whether this function is being called during shutdown process

    Returns:
        int: Number of orders successfully cancelled
    """
    logger.info("Canceling all existing orders in Alpaca account...")
    loop = asyncio.get_running_loop()

    try:
        # During shutdown, try using the bulk cancel_orders method first
        if is_shutdown:
            try:
                logger.info("Using bulk order cancellation during shutdown...")
                # Use the cancel_orders method which cancels all orders at once
                cancel_results = await loop.run_in_executor(
                    None, lambda: trading_client.cancel_orders()
                )

                if cancel_results:
                    success_count = sum(
                        1 for result in cancel_results if result.status == 200
                    )
                    logger.info(
                        f"Bulk cancellation completed. {success_count} orders cancelled."
                    )
                    return success_count
                else:
                    logger.info("No orders were cancelled using bulk cancellation.")
            except Exception as e:
                logger.error(f"Error during bulk order cancellation: {e}")
                logger.error(f"Error type: {type(e).__name__}")
                logger.info("Falling back to individual order cancellation...")

        # Get all current open orders
        try:
            # Use the correct alpaca-py method for getting orders
            orders = await loop.run_in_executor(
                None, lambda: trading_client.get_orders()
            )
        except Exception as e:
            logger.error(f"Error retrieving orders: {e}")
            return 0

        # No orders to cancel
        if not orders:
            logger.info("No existing orders found to cancel.")
            return 0

        order_count = len(orders)
        logger.info(f"Found {order_count} existing orders to cancel.")

        # Cancel orders individually
        canceled_count = 0
        for order in orders:
            try:
                # Direct cancellation with proper exception handling
                await loop.run_in_executor(
                    None, lambda o=order.id: trading_client.cancel_order_by_id(o)
                )
                logger.info(f"Order {order.id} cancelled.")
                canceled_count += 1
            except Exception as e:
                error_msg = str(e)
                if "filled" in error_msg.lower():
                    logger.warning(f"Order {order.id} already filled; cannot cancel.")
                else:
                    logger.error(f"Failed to cancel order {order.id}: {e}")

        logger.info(f"Successfully canceled {canceled_count} of {order_count} orders.")
        return canceled_count

    except Exception as e:
        logger.error(f"Error in cancel_all_existing_orders: {e}")
        logger.error(f"Error type: {type(e).__name__}")
        return 0


async def setup_alpaca():
    global trading_client, historical_data_client, account
    try:
        await initialize_alpaca()
        loop = asyncio.get_running_loop()
        account = await loop.run_in_executor(None, lambda: trading_client.get_account())
        logger.info("✅ Successfully connected to Alpaca!")
        logger.debug(
            "Account info: Buying Power: %s, Portfolio Value: %s",
            account.buying_power,
            account.portfolio_value,
        )

        # Cancel all existing orders to ensure bot has full control
        canceled_orders = await cancel_all_existing_orders()
        if canceled_orders > 0:
            # Give some time for orders to fully cancel
            await asyncio.sleep(2)

    except Exception as e:
        logger.error("Error connecting to Alpaca: %s", e)
        await shutdown()




def aggregate_data(df, aggregation_minutes):
    try:
        aggregation_cfg = config.config.get("aggregation", {})
        closed_side = aggregation_cfg.get("closed", "right")
        label_side = aggregation_cfg.get("label", "right")
        resampled_df = (
            df.resample(
                f"{aggregation_minutes}min", closed=closed_side, label=label_side
            )
            .agg(
                {
                    "open": "first",
                    "high": "max",
                    "low": "min",
                    "close": "last",
                    "volume": "sum",
                }
            )
            .dropna()
        )
        return resampled_df
    except Exception as e:
        logger.error("Error aggregating data: %s", e)
        return df


def calculate_time_interval(timeframe_str, slow_length, signal_length, buffer=10):
    """
    Calculate how many days of historical data we need based on the timeframe and indicator requirements.
    Dynamically adjusts for different timeframes to ensure proper signal warmup.

    Args:
        timeframe_str (str): Bar timeframe in string format ("1min", "2min", "5min", "1hour", "2hour", "1day")
        slow_length (int): Longest MA period
        signal_length (int): Signal line period
        buffer (int): Additional days of data for safety

    Returns:
        int: Number of days of historical data needed
    """
    # Calculate bars needed for each indicator type
    if config.INDICATOR_TYPE.lower() == "tsi":
        # TSI needs more bars due to double smoothing and momentum calculation
        bars_needed = max(
            config.TSI_SHORT * 4,  # Increased multiplier for double smoothing
            config.TSI_LONG * 4,
            config.TSI_SIGNAL * 4,
        )
    elif config.INDICATOR_TYPE.lower() == "rsi":
        # StochRSI needs bars for RSI calculation plus stochastic calculation
        bars_needed = max(
            config.RSI_LENGTH * 3,
            config.K_PERIOD * 3,
            config.SLOWING_PERIOD * 3,
            config.D_PERIOD * 3,
        )
    else:  # MACD
        # MACD needs enough bars for the slow MA plus signal line
        bars_needed = max(config.SLOW_LENGTH * 3, config.MACD_LENGTH * 3)

    # Add buffer bars for smoother calculations
    bars_needed += 20  # Add fixed buffer of bars

    # Parse timeframe string to get value in minutes
    try:
        # Extract amount and unit
        if timeframe_str.lower().endswith("min"):
            amount = int(timeframe_str.lower().replace("min", ""))
            minutes = amount  # Already in minutes
        elif timeframe_str.lower().endswith("hour"):
            amount = int(timeframe_str.lower().replace("hour", ""))
            minutes = amount * 60  # Convert hours to minutes
        elif timeframe_str.lower().endswith("day"):
            amount = int(timeframe_str.lower().replace("day", ""))
            minutes = amount * 1440  # Convert days to minutes (24 * 60)
        else:
            logger.error(
                f"Unsupported timeframe format: {timeframe_str}. Must be in format like '1min', '2hour', '1day'"
            )
            minutes = 1  # Default to 1 minute to avoid division by zero
    except Exception as e:
        logger.error(f"Error parsing timeframe {timeframe_str}: {e}")
        minutes = 1  # Default to 1 minute

    # Calculate how many bars we get per day based on timeframe
    if minutes >= 1440:  # Daily bars
        bars_per_day = 1
    else:
        # Calculate trading hours considering extended hours
        if config.EXTENDED_HOURS_TRADING:
            trading_hours = 16  # 4 AM to 8 PM = 16 hours
        else:
            trading_hours = 6.5  # Regular trading hours = 6.5 hours

        minutes_per_day = trading_hours * 60
        bars_per_day = minutes_per_day / minutes

    # Calculate minimum days needed for the required bars
    min_days = math.ceil(bars_needed / bars_per_day)

    # Add buffer days and ensure we don't exceed reasonable limits
    days_needed = min(
        min_days + buffer, 1000
    )  # Cap at 1000 days (~4 years) for efficiency

    logger.info(
        f"Calculated {days_needed} days needed for {timeframe_str} bars "
        f"({bars_needed} bars required, {bars_per_day:.1f} bars per day)"
    )

    return days_needed


@retry(max_retries=5, backoff_factor=3)
async def fetch_data(symbol, timeframe_str, time_interval_days):
    """
    Fetch historical bars directly from Alpaca in the correct timeframe.

    Args:
        symbol: The trading symbol
        timeframe_str: The bar timeframe in string format ("1min", "2min", "5min", "1hour", "2hour", "1day")
        time_interval_days: How many days of data to fetch
    """
    global last_fetch_data_time, cached_data, last_fetch_data_params, api_failure_count

    # Check cache
    key = (symbol, timeframe_str, time_interval_days)
    if cached_data is not None and last_fetch_data_params == key:
        try:
            last_bar_time = cached_data.index[-1]
            current_time_ny = datetime.now(pytz.timezone("America/New_York"))
            if (current_time_ny - last_bar_time).total_seconds() < CRITICAL_CACHE_TTL:
                return cached_data
        except Exception as e:
            logger.warning("Cache validation failed: %s", e)

    # Parse timeframe string to create proper Alpaca TimeFrame object
    # Expected format: "1min", "2min", "5min", "1hour", "2hour", "1day"
    # Initialize timeframe_str_api with a default value to avoid 'used before assignment' errors
    timeframe_str_api = "1Min"  # Default to 1-minute bars

    try:
        # Parse the timeframe string appropriately for alpaca-py
        # Handle different formats: numeric (5), string with unit ("5min"), etc.
        if isinstance(timeframe_str, (int, float)):
            # If just a number was passed, assume it's minutes
            amount = int(timeframe_str)
            unit_str = "min"
        else:
            # Parse string format like "5min", "1hour", etc.
            timeframe_str = str(timeframe_str).lower().strip()

            # Extract the numeric part
            amount = 0
            for i, char in enumerate(timeframe_str):
                if not char.isdigit():
                    if i > 0:
                        amount = int(timeframe_str[:i])
                    break

            # If we couldn't extract a number, default to 1
            if amount == 0:
                amount = 1

            # Get the unit part
            unit_str = timeframe_str.replace(str(amount), "").strip()

            # If no unit specified, default to minutes
            if not unit_str:
                unit_str = "min"

        # Create the proper TimeFrame object based on the unit
        if "min" in unit_str:
            unit = TimeFrameUnit.Minute
            timeframe_str_api = f"{amount}Min"
        elif "hour" in unit_str or "hr" in unit_str:
            unit = TimeFrameUnit.Hour
            timeframe_str_api = f"{amount}Hour"
        elif "day" in unit_str:
            unit = TimeFrameUnit.Day
            timeframe_str_api = f"{amount}Day"
        else:
            logger.error(f"Unknown timeframe unit: {unit_str}")
            return cached_data if cached_data is not None else None
    except Exception as e:
        logger.error(f"Error parsing timeframe {timeframe_str}: {e}")
        return cached_data if cached_data is not None else None
    end = datetime.now(timezone.utc)
    start = end - timedelta(days=time_interval_days)

    try:
        # Create the proper TimeFrame object for alpaca-py
        if "Min" in timeframe_str_api:
            amount = int(timeframe_str_api.replace("Min", ""))
            timeframe = TimeFrame(amount, TimeFrameUnit.Minute)
        elif "Hour" in timeframe_str_api:
            amount = int(timeframe_str_api.replace("Hour", ""))
            timeframe = TimeFrame(amount, TimeFrameUnit.Hour)
        elif "Day" in timeframe_str_api:
            amount = int(timeframe_str_api.replace("Day", ""))
            timeframe = TimeFrame(amount, TimeFrameUnit.Day)
        else:
            logger.error(f"Unknown timeframe format: {timeframe_str_api}")
            return cached_data if cached_data is not None else None

        logger.debug(
            f"Fetching {timeframe_str_api} bars for {symbol} from {start} to {end}"
        )

        # Create the request parameters for historical bars
        request_params = StockBarsRequest(
            symbol_or_symbols=symbol,
            timeframe=timeframe,
            start=start,
            end=end,
            limit=10000,
            adjustment="raw"
        )

        # Execute the request
        loop = asyncio.get_running_loop()
        bars_response = await loop.run_in_executor(
            None,
            lambda: historical_data_client.get_stock_bars(request_params)
        )

        # Check if we got data back
        if not bars_response or symbol not in bars_response.data or not bars_response.data[symbol]:
            logger.error(f"No {timeframe_str_api} bars returned for {symbol}")
            return cached_data if cached_data is not None else None

        # Reset API failure count on success
        api_failure_count = 0

        # Convert the response to a DataFrame
        bars_data = bars_response.data[symbol]

        # Create DataFrame
        df = pd.DataFrame([
            {
                'timestamp': bar.timestamp,
                'open': bar.open,
                'high': bar.high,
                'low': bar.low,
                'close': bar.close,
                'volume': bar.volume,
                'trade_count': bar.trade_count,
                'vwap': bar.vwap
            } for bar in bars_data
        ])

        # Set timestamp as index
        df = df.set_index("timestamp")

        # Convert timezone
        if df.index.tz is None:
            df = df.tz_localize("UTC").tz_convert("America/New_York")
        else:
            df = df.tz_convert("America/New_York")

        logger.info(
            f"Successfully fetched {len(df)} {timeframe_str_api} bars for {symbol}"
        )

        # Verify we have enough data for indicators
        if len(df) < max(config.SLOW_LENGTH * 2, config.MACD_LENGTH * 2):
            logger.warning(
                f"Insufficient {timeframe_str_api} bars ({len(df)}) for proper indicator calculation. "
                f"Need at least {max(config.SLOW_LENGTH * 2, config.MACD_LENGTH * 2)} bars."
            )

        # Update cache
        last_fetch_data_time = time.time()
        cached_data = df
        last_fetch_data_params = key

        return df

    except Exception as e:
        logger.error(f"Error fetching {timeframe_str_api} bars: {e}")
        return cached_data if cached_data is not None else None


@retry(max_retries=5, backoff_factor=3)
async def get_current_price(symbol):
    """
    Get the current price for a symbol using alpaca-py client library.

    Uses the StockHistoricalDataClient to fetch the latest trade data.
    Falls back to cached price during API backoff periods or on failures.

    Args:
        symbol (str): The stock symbol to get price for

    Returns:
        float: The current market price or None if unavailable
    """
    global last_logged_price, last_logged_color, api_failure_count, api_backoff_until

    # Check if we're in backoff mode
    current_time = time.time()
    if current_time < api_backoff_until:
        # Use cached price during backoff period
        return last_logged_price

    try:
        # Use the alpaca-py client library to get the latest trade
        request_params = StockLatestTradeRequest(symbol_or_symbols=symbol)

        loop = asyncio.get_running_loop()
        trade_response = await loop.run_in_executor(
            None,
            lambda: historical_data_client.get_stock_latest_trade(request_params)
        )

        # The response contains a dictionary with the symbol as the key
        if symbol in trade_response and trade_response[symbol] is not None:
            trade = trade_response[symbol]
            price = float(trade.price)

            # Reset failure count on success
            api_failure_count = 0

            # Determine color based on price movement
            dyn_color = (
                Fore.WHITE
                if last_logged_price is None
                else (
                    Fore.GREEN
                    if price > last_logged_price
                    else (
                        Fore.RED
                        if price < last_logged_price
                        else last_logged_color or Fore.WHITE
                    )
                )
            )
            last_logged_price = price
            last_logged_color = dyn_color
            static_msg = f"Current price for {symbol} is "
            dynamic_msg = f"{price:.4f}"
            logger.info(
                "",
                extra={
                    "bot_id": BOT_ID,
                    "static_message": static_msg,
                    "dynamic_price": dynamic_msg,
                    "price_color": dyn_color,
                },
            )
            return price
        else:
            logger.error(f"No trade data found in response for {symbol}")
            return last_logged_price if last_logged_price is not None else None
    except Exception as e:
        logger.error(f"Exception in get_current_price: {e}")
        api_failure_count += 1
        handle_api_failure()
        return last_logged_price if last_logged_price is not None else None


def handle_api_failure():
    """Handle API failures using circuit breaker pattern"""
    global api_failure_count, api_backoff_until

    if api_failure_count >= API_FAILURE_THRESHOLD:
        # Enter backoff mode for 60 seconds
        api_backoff_until = time.time() + 60
        logger.warning(
            f"API failure threshold reached. Entering backoff mode for 60 seconds."
        )
        api_failure_count = 0  # Reset for next cycle


@retry(max_retries=5, backoff_factor=3)
async def get_market_state():
    try:
        loop = asyncio.get_running_loop()
        clock = await loop.run_in_executor(None, lambda: trading_client.get_clock())
        nyc_tz = pytz.timezone("America/New_York")
        today_nyc = datetime.now(nyc_tz).date()
        calendar_request = GetCalendarRequest(
            start_date=today_nyc.isoformat(), end_date=today_nyc.isoformat()
        )
        calendar = await loop.run_in_executor(
            None, lambda: trading_client.get_calendar(calendar_request)
        )
        if not calendar:
            logger.info("No trading calendar data for today; market is closed.")
            return "closed", clock
        current_time = datetime.now(nyc_tz).time()
        regular_open = datetime.strptime("09:30:00", "%H:%M:%S").time()
        regular_close = datetime.strptime("16:00:00", "%H:%M:%S").time()
        if regular_open <= current_time < regular_close and clock.is_open:
            return "open", clock
        return "closed", clock
    except Exception as e:
        logger.warning("Failed to get market state: %s", e)
        return "closed", None


async def get_extended_hours_state():
    nyc_tz = pytz.timezone("America/New_York")
    current_time = datetime.now(nyc_tz)
    current_time_only = current_time.time()
    premarket_start = datetime.strptime("04:00:00", "%H:%M:%S").time()
    premarket_end = datetime.strptime("09:30:00", "%H:%M:%S").time()
    afterhours_start = datetime.strptime("16:00:00", "%H:%M:%S").time()
    afterhours_end = datetime.strptime("20:00:00", "%H:%M:%S").time()
    if premarket_start <= current_time_only < premarket_end:
        end_dt = current_time.replace(hour=9, minute=30, second=0, microsecond=0)
        return "premarket", (end_dt - current_time).total_seconds()
    elif afterhours_start <= current_time_only < afterhours_end:
        end_dt = current_time.replace(hour=20, minute=0, second=0, microsecond=0)
        return "afterhours", (end_dt - current_time).total_seconds()
    return "closed", None


async def persist_trade_history():
    try:
        loop = asyncio.get_running_loop()
        async with timeout_lock(state_lock, timeout=3):
            serialized = serialize_trade_history(trade_history)
            trade_history_path = os.path.join(LOGS_DIR, "trade_history.json")
            await loop.run_in_executor(
                None,
                lambda: json.dump(
                    serialized,
                    open(trade_history_path, "w", encoding="utf-8"),
                    indent=4,
                ),
            )
        logger.debug("Trade history persisted.")
    except Exception as e:
        logger.error("Failed to persist trade history: %s", e)


async def persist_trade_history_for_shutdown():
    """Lock-free version of persist_trade_history specifically for shutdown.

    This function doesn't use locks since during shutdown, locks may already be held
    and might not be released, causing the shutdown process to hang.
    """
    try:
        loop = asyncio.get_running_loop()
        serialized = serialize_trade_history(trade_history)
        trade_history_path = os.path.join(LOGS_DIR, "trade_history.json")
        await loop.run_in_executor(
            None,
            lambda: json.dump(
                serialized,
                open(trade_history_path, "w", encoding="utf-8"),
                indent=4,
            ),
        )
        logger.debug("Trade history persisted during shutdown (lock-free).")
        return True
    except Exception as e:
        logger.error(f"Failed to persist trade history during shutdown: {e}")
        return False


def serialize_trade_history(trade_history):
    serialized = []
    for trade in trade_history:
        serialized.append(
            {
                "timestamp": trade["timestamp"],
                "bot_id": trade["bot_id"],
                "type": trade["type"],
                "quantity": trade["quantity"],
                "price": trade["price"],
                "profit_loss": trade["profit_loss"],
                "profit_loss_pct": trade["profit_loss_pct"],
                "capture_pct": trade.get("capture_pct"),
                "price_difference": trade.get("price_difference"),
                "order_type": trade.get("order_type"),
                "broker_order_id": trade.get("broker_order_id"),
            }
        )
    return serialized


def determine_macd_territory(current_macd, current_signal):
    if current_macd > current_signal:
        return "long"
    elif current_macd < current_signal:
        return "short"
    return "neutral"


async def prepare_pnl_and_trade_history(current_price):
    try:
        async with timeout_lock(state_lock, timeout=3):
            if (
                    state_manager.current_position == "long"
                    and "long" in state_manager.positions
            ):
                unrealized = await calculate_unrealized_pnl(current_price)
                pnl_message = "**Unrealized PnL (Long):** $%.2f" % float(unrealized)
            elif (
                    state_manager.current_position == "short"
                    and "short" in state_manager.positions
            ):
                unrealized = await calculate_unrealized_pnl(current_price)
                pnl_message = "**Unrealized PnL (Short):** $%.2f" % float(unrealized)
            else:
                pnl_message = "**No open positions**"
    except asyncio.TimeoutError:
        logger.debug(
            "Timeout in prepare_pnl_and_trade_history; returning default summary."
        )
        pnl_message = "**Trade history unavailable**"
    recent = trade_history[-10:] if len(trade_history) >= 10 else trade_history
    trade_msg = (
        "**Recent Trade History:**\n"
        + "\n".join(
            [
                "%s - %s %s shares at $%.2f - PnL: $%.2f (%.2f%%), Capture: %s%% - Price Diff: %s - OrderType: %s - BrokerOrderID: %s"
                % (
                    tr["timestamp"],
                    tr["type"].upper(),
                    tr["quantity"],
                    tr["price"],
                    tr["profit_loss"],
                    tr["profit_loss_pct"],
                    tr.get("capture_pct", "N/A"),
                    tr.get("price_difference", []),
                    tr.get("order_type", "N/A"),
                    tr.get("broker_order_id", "N/A"),
                )
                for tr in recent
            ]
        )
        if recent
        else "No recent trades."
    )
    return pnl_message + "\n" + trade_msg, None


async def log_pnl():
    global last_pnl_update_time, last_pnl_heartbeat
    while True:
        # Update heartbeat at each iteration
        last_pnl_heartbeat = time.time()

        if is_shutdown_in_progress():
            logger.debug("Shutdown flag detected in log_pnl; exiting.")
            break
        try:
            # Get current market price
            cur_price = await get_current_price(config.SYMBOL)
            if cur_price is None:
                logger.warning("Current price unavailable, skipping PnL update.")
                await asyncio.sleep(config.CHECK_INTERVAL)
                continue

            # Calculate PnL components
            realized = await get_realized_pl()
            open_unrealized = await calculate_unrealized_pnl(cur_price)
            total = realized + open_unrealized

            # Get capital used for percentage calculations
            capital_used = await compute_capital_used()

            # Safely calculate percentages
            if capital_used == 0:
                logger.debug("No capital used, setting all percentages to 0.0")
                unrealized_pct = realized_pct = total_pct = Decimal("0.0")
            else:
                unrealized_pct = (open_unrealized / capital_used) * Decimal("100")
                realized_pct = (realized / capital_used) * Decimal("100")
                total_pct = (total / capital_used) * Decimal("100")
                logger.debug(f"Capital used: {capital_used}, calculating percentages")

            # Log at appropriate intervals
            current_time = time.time()
            if current_time - last_pnl_update_time >= 1:
                last_pnl_update_time = current_time

                # Determine color based on total PnL
                color = (
                    Fore.GREEN
                    if total > 0
                    else (Fore.MAGENTA if total < 0 else Fore.WHITE)
                )

                # Log formatted PnL data
                logger.info(
                    "%sPnL Update => Unrealized: $%.2f (%.2f%%), Realized: $%.2f (%.2f%%), Total: $%.2f (%.2f%%)%s",
                    color,
                    float(open_unrealized),
                    float(unrealized_pct),
                    float(realized),
                    float(realized_pct),
                    float(total),
                    float(total_pct),
                    Style.RESET_ALL,
                )

                # Validate PnL consistency periodically (every 10 minutes)
                if int(current_time) % 600 == 0:
                    logger.debug("Performing periodic PnL validation")
                    await validate_realized_pnl()

            await asyncio.sleep(config.CHECK_INTERVAL)
        except Exception as e:
            logger.error("Error in PnL logging: %s", e)
            await asyncio.sleep(config.CHECK_INTERVAL)


async def calculate_realized_pnl_percentage():
    async with timeout_lock(state_lock, timeout=3):
        return sum(
            safe_decimal_conversion(tr.get("profit_loss_pct", 0.0))
            for tr in trade_history
            if tr.get("profit_loss", 0.0) != 0.0
        )


def calculate_trailing_stop(position_type):
    stop_offset = (Decimal(str(config.TRAILING_STOP_CENTS)) / Decimal("100")).quantize(
        Decimal("0.01"), rounding=ROUND_HALF_UP
    )
    if position_type == "long":
        return trailing_extreme - stop_offset if trailing_extreme is not None else None
    elif position_type == "short":
        return trailing_extreme + stop_offset if trailing_extreme is not None else None
    return None


async def update_trailing_stop(position_type, current_price):
    global trailing_extreme, trailing_stop, last_trailing_stop_update_time
    current_dec = safe_decimal_conversion(current_price)
    stop_offset = (Decimal(str(config.TRAILING_STOP_CENTS)) / Decimal("100")).quantize(
        Decimal("0.01"), rounding=ROUND_HALF_UP
    )
    if position_type == "long":
        if trailing_extreme is None or current_dec > trailing_extreme:
            trailing_extreme = current_dec
        trailing_stop = trailing_extreme - stop_offset
    elif position_type == "short":
        if trailing_extreme is None or current_dec < trailing_extreme:
            trailing_extreme = current_dec
        trailing_stop = trailing_extreme + stop_offset
    if time.time() - last_trailing_stop_update_time >= 1:
        last_trailing_stop_update_time = time.time()
        logger.info(
            "Updated trailing stop for %s position to $%.2f",
            position_type,
            trailing_stop,
        )


async def check_trailing_stop(position_type, current_price):
    global trailing_stop, trailing_extreme, waiting_for_crossover, last_closed_side
    current_dec = safe_decimal_conversion(current_price)
    if config.TRAILING_STOP_ENABLED and trailing_stop is not None:
        if position_type == "long" and current_dec <= trailing_stop:
            logger.info("Trailing Stop‑Loss hit for long; closing position.")
            # Log the stop loss to trade_history.log
            log_position_change("long", "none", f"Trailing Stop-Loss hit at ${trailing_stop}")
            await close_position(config.SYMBOL, "long")
            waiting_for_crossover = True
            last_closed_side = "long"
            trailing_stop = trailing_extreme = None
        elif position_type == "short" and current_dec >= trailing_stop:
            logger.info("Trailing Stop‑Loss hit for short; closing position.")
            # Log the stop loss to trade_history.log
            log_position_change("short", "none", f"Trailing Stop-Loss hit at ${trailing_stop}")
            await close_position(config.SYMBOL, "short")
            waiting_for_crossover = True
            last_closed_side = "short"
            trailing_stop = trailing_extreme = None


async def stop_non_critical_tasks():
    """
    Stops non-critical background tasks while preserving order monitoring functionality.

    During shutdown, we need to maintain all functionality related to:
    - Order monitoring and management
    - Position verification
    - Pegged order handling

    This function also marks key flags to prevent any new trades or operations.
    """
    logger.info("Stopping non-critical tasks and preventing new trades...")

    # Access all global flags used for control flow in the bot
    global keep_fetching_data, perform_analytics, keep_logging_pnl
    global scaling_enabled, allow_new_entries, allow_new_exits
    global keep_trading, entry_task_running, is_shutting_down

    # Ensure global shutdown flag is set
    is_shutting_down = True

    # Also mark the state manager as shutting down if it exists
    if "state_manager" in globals() and state_manager is not None:
        try:
            # Try with the proper method first
            await state_manager.mark_shutdown_initiated()
        except Exception as e:
            logger.error(f"Error marking state manager as shutting down: {e}")
            # Fallback: set flag directly
            try:
                state_manager.is_shutting_down = True
                logger.info("Set state manager shutdown flag directly")
            except Exception as e2:
                logger.error(f"Failed to set state manager shutdown flag: {e2}")

    # Disable all data fetching for trading signals
    keep_fetching_data = False

    # Disable analytics processing
    if "perform_analytics" in globals():
        perform_analytics = False

    # Disable PnL logging
    if "keep_logging_pnl" in globals():
        keep_logging_pnl = False

    # Critical: disable new entries/trades
    if "scaling_enabled" in globals():
        scaling_enabled = False
        logger.info("✓ Position scaling disabled")

    # Prefer centralized state flag to avoid races
    try:
        if state_manager:
            await state_manager.set_allow_new_entries(False)
            logger.info("✓ New trade entries blocked (via StateManager)")
        else:
            # Fallback to global for safety
            if "allow_new_entries" in globals():
                allow_new_entries = False
                logger.info("✓ New trade entries blocked (global fallback)")
    except Exception:
        if "allow_new_entries" in globals():
            allow_new_entries = False
            logger.info("✓ New trade entries blocked (exception fallback)")

    if "allow_new_exits" in globals():
        # Keep exits enabled to allow position closure
        logger.info("✓ Position exit capability preserved for shutdown")

    if "keep_trading" in globals():
        keep_trading = False
        logger.info("✓ Trading loop stopped")

    if "entry_task_running" in globals():
        entry_task_running = False
        logger.info("✓ Entry task stopped")

    logger.info("✓ Non-critical tasks stopped and new trade entries prevented.")

    # DO NOT modify these flags during shutdown:
    # - keep_monitoring_orders (needed for order status updates)
    # - keep_syncing_positions (needed to verify position exits)
    # - monitor_pegged_orders (needed for limit order management)

    # Log the flag status to verify shutdown state
    flag_status = {
        "is_shutting_down": is_shutting_down,
        "allow_new_entries": globals().get("allow_new_entries", None),
        "scaling_enabled": globals().get("scaling_enabled", None),
        "keep_trading": globals().get("keep_trading", None),
        "state_manager_shutdown": (
            getattr(state_manager, "is_shutting_down", None)
            if "state_manager" in globals() and state_manager is not None
            else None
        ),
    }
    logger.info(f"Current shutdown flag status: {flag_status}")

    logger.info(
        "Non-critical tasks stopped while preserving order monitoring functionality."
    )


async def cancel_order(order_id):
    """Cancel an order by its ID using alpaca-py.

    Args:
        order_id (str): The ID of the order to cancel

    Returns:
        object: The cancellation response or None if cancellation failed
    """
    logger.info(f"Attempting to cancel order {order_id}")
    loop = asyncio.get_running_loop()

    # First check if the order exists and is not already filled
    try:
        order = await loop.run_in_executor(
            None, lambda: trading_client.get_order_by_id(order_id)
        )
        if order.status.lower() == "filled":
            logger.info(f"Order {order_id} already filled; no cancellation needed.")
            return None
    except Exception as e:
        logger.error(f"Error retrieving order {order_id}: {e}")
        # Continue with cancellation attempt anyway

    # Attempt to cancel the order
    try:
        # Use the correct alpaca-py method: cancel_order_by_id
        result = await loop.run_in_executor(
            None, lambda: trading_client.cancel_order_by_id(order_id)
        )
        logger.info(f"Order {order_id} cancelled. Response: {result}")
        return result
    except Exception as e:
        error_str = str(e)
        if "order is already in" in error_str and "filled" in error_str:
            logger.warning(
                f"Order {order_id} already filled; cancellation not required."
            )
        else:
            logger.error(f"Error cancelling order {order_id}: {e}")
        return None


async def wait_for_no_conflicting_orders(side, max_wait=30):
    """
    Wait for no conflicting orders (orders with opposite side) to be active.
    Also takes over any orders that match our bot ID but are stale.

    Args:
        side (str): The side of the order we want to place ("buy" or "sell")
        max_wait (int): Maximum time to wait in seconds

    Returns:
        None
    """
    start_time = time.time()
    conflict_statuses = {"open", "new", "accepted", "partially_filled"}
    desired_side = side.lower()
    opposite_side = "sell" if desired_side == "buy" else "buy"

    while True:
        orders = await asyncio.get_running_loop().run_in_executor(
            None, lambda: trading_client.get_orders()
        )

        # Filter for conflicting orders (opposite side)
        conflicting_orders = [
            order
            for order in orders
            if order.status.lower() in conflict_statuses
               and order.side.lower() == opposite_side
        ]

        # Filter for our own stale orders (same side)
        same_side_bot_orders = [
            order
            for order in orders
            if order.status.lower() in conflict_statuses
               and order.side.lower() == desired_side
               and order.client_order_id.startswith(BOT_ID)
               and (
                       time.time() - order.created_at.timestamp() > 300
               )  # Older than 5 minutes
        ]

        # No orders to handle, we can proceed
        if not conflicting_orders and not same_side_bot_orders:
            return

        # Check if max wait time has passed
        if time.time() - start_time > max_wait:
            total_to_cancel = len(conflicting_orders) + len(same_side_bot_orders)
            logger.warning(
                f"Found {total_to_cancel} problematic orders after {max_wait} seconds. "
                f"Canceling {len(conflicting_orders)} conflicting and {len(same_side_bot_orders)} stale orders."
            )

            # Cancel all conflicting orders
            for order in conflicting_orders:
                logger.info(
                    f"Canceling conflicting {order.side.upper()} order {order.id} for {order.symbol}"
                )
                await cancel_order(order.id)

            # Cancel stale orders with same side
            for order in same_side_bot_orders:
                logger.info(
                    f"Canceling stale {order.side.upper()} order {order.id} for {order.symbol} created at {order.created_at}"
                )
                await cancel_order(order.id)

            # Wait briefly for cancellations to process
            await asyncio.sleep(1)
            return

        # Log conflicts differently based on type
        if conflicting_orders:
            order_details = ", ".join(
                [
                    f"{o.id} ({o.side.upper()}, {o.symbol})"
                    for o in conflicting_orders[:3]
                ]
            )
            display_count = min(3, len(conflicting_orders))
            extra_count = len(conflicting_orders) - display_count

            logger.info(
                f"Found {len(conflicting_orders)} conflicting {opposite_side.upper()} orders. "
                f"Examples: {order_details}{' and ' + str(extra_count) + ' more' if extra_count > 0 else ''}. "
                f"Waiting 2 seconds..."
            )

        if same_side_bot_orders:
            logger.info(
                f"Found {len(same_side_bot_orders)} stale {desired_side.upper()} orders from our bot. Waiting..."
            )

        try:
            await asyncio.sleep(2)
        except asyncio.CancelledError:
            logger.debug("Sleep cancelled in wait_for_no_conflicting_orders.")
            break

        async with timeout_lock(state_lock, timeout=3):
            state_manager.current_position = "none"
            state_manager.positions = {}
            await state_manager.clear_entry_records()


async def state_sync_worker():
    global last_state_sync_heartbeat
    while not is_shutdown_in_progress():
        # Update heartbeat at each iteration
        last_state_sync_heartbeat = time.time()

        try:
            # Add timeout to sync_positions call
            await asyncio.wait_for(sync_positions(force=False), timeout=10)
        except asyncio.TimeoutError:
            logger.error("State sync timed out after 10 seconds, recovering...")
        except Exception as e:
            logger.error(f"Error in state_sync_worker: {e}")
        await asyncio.sleep(config.REST_SYNC_INTERVAL)


def positions_dicts_differ(local_positions, api_positions, tol):
    for side in ["long", "short"]:
        local = local_positions.get(side)
        api = api_positions.get(side)
        if local is None and api is None:
            continue
        if (local is None) != (api is None):
            return True
        if local is not None and api is not None:
            if not within_tolerance(
                    safe_decimal_conversion(local.get("qty", 0)),
                    safe_decimal_conversion(api.get("qty", 0)),
                    tol,
            ):
                return True
            if side == "long":
                if not within_tolerance(
                        safe_decimal_conversion(local.get("buy_price", 0)),
                        safe_decimal_conversion(api.get("buy_price", 0)),
                        tol,
                ):
                    return True
            else:
                if not within_tolerance(
                        safe_decimal_conversion(local.get("sell_price", 0)),
                        safe_decimal_conversion(api.get("sell_price", 0)),
                        tol,
                ):
                    return True
    return False


async def sync_order_state(force=False):
    await sync_positions(force=force)
    global waiting_for_crossover
    waiting_for_crossover = False
    state_manager.pending_reversal = False
    logger.info("Order state synchronized and stale flags cleared.")


@retry(max_retries=3, backoff_factor=2)
async def get_current_bid_ask(symbol):
    """
    Gets the current bid and ask prices for a symbol.

    Args:
        symbol (str): The symbol to get prices for.

    Returns:
        tuple: A tuple of (bid, ask) prices as Decimal objects.
    """
    try:
        # Use alpaca-py StockLatestQuoteRequest to get the latest quote
        request_params = StockLatestQuoteRequest(symbol_or_symbols=symbol)

        loop = asyncio.get_running_loop()
        quote_response = await loop.run_in_executor(
            None,
            lambda: historical_data_client.get_stock_latest_quote(request_params)
        )

        # The response contains a dictionary with the symbol as the key
        if symbol in quote_response and quote_response[symbol] is not None:
            quote = quote_response[symbol]
            bid = Decimal(str(quote.bid_price))
            ask = Decimal(str(quote.ask_price))
            return bid, ask
        else:
            logger.error(f"No quote data returned for {symbol}")
            return Decimal("0"), Decimal("0")
    except Exception as e:
        logger.error(f"Error getting bid/ask for {symbol}: {e}")
        return Decimal("0"), Decimal("0")


# Global variables to track shutdown state
shutdown_in_progress = False
main_shutdown_complete = False
pending_shutdown_future = None


def register_signal_handlers():
    """Register signal handlers for graceful shutdown.

    This function sets up handlers for SIGINT (Ctrl+C) and SIGTERM signals
    to ensure the bot shuts down gracefully, exiting positions and canceling orders.

    The implementation ensures that the full 5-step shutdown sequence completes
    without being interrupted by Python's default signal handling.
    """
    loop = asyncio.get_running_loop()

    # Use a consistent approach for signal handling
    for sig in (signal.SIGINT, signal.SIGTERM):
        try:
            # Use the asyncio signal handler when possible
            loop.add_signal_handler(sig, lambda s=sig: handle_signal(s))

            signal_name = (
                "SIGINT" if sig == signal.SIGINT
                else "SIGTERM" if sig == signal.SIGTERM else str(sig)
            )
            logger.info(f"Registered enhanced handler for {signal_name} signal")
        except NotImplementedError:
            # Fall back to traditional signal handlers if necessary
            logger.warning(
                f"Signal handling for {'SIGINT' if sig == signal.SIGINT else 'SIGTERM'} not supported with asyncio on this platform"
            )
            try:
                # Use traditional signal handling as fallback
                original_handler = signal.getsignal(sig)

                def handler(signum, frame):
                    logger.info(
                        f"Received signal {'SIGINT' if signum == signal.SIGINT else 'SIGTERM'} via traditional handler")

                    # Create a task or run the shutdown directly
                    if asyncio.get_event_loop().is_running():
                        handle_signal(signum)
                    else:
                        # Create a new loop if needed
                        new_loop = asyncio.new_event_loop()
                        asyncio.set_event_loop(new_loop)
                        new_loop.run_until_complete(shutdown())

                    # Intentionally don't call original handler to prevent premature termination

                signal.signal(sig, handler)
                logger.info(
                    f"Registered traditional handler for {'SIGINT' if sig == signal.SIGINT else 'SIGTERM'} signal")

            except Exception as e:
                logger.error(
                    f"Failed to register signal handler for {'SIGINT' if sig == signal.SIGINT else 'SIGTERM'}: {e}")


def print_greeting():
    """Print an initial greeting and information about the trading bot."""
    print("""
    ===================================
    |       Alpaca Algo Started       |
    |   Using alpaca-py API Library   |
    ===================================
    """)
    logger.info("Bot initialized and starting up...")


def setup_global_variables():
    """Set up any global variables needed for the bot to run."""
    global trading_client, historical_data_client, config, initial_sync_done
    global trading_task, persist_task, pnl_task, pnl_reconciliation_task, heartbeat_task
    global log_cleanup_task, entry_records_validation_task, state_sync_task, scaling_manager_task
    global initial_run, last_sync_positions_time, last_update_time, task_handles
    global api_failure_count, api_backoff_until, last_trading_signals_heartbeat
    global last_pnl_heartbeat, last_state_sync_heartbeat
    global allow_new_entries
    global shutdown_requested, shutdown_complete, background_tasks

    # Initialize global flags
    initial_sync_done = False
    initial_run = True
    last_sync_positions_time = 0
    last_update_time = 0
    api_failure_count = 0
    api_backoff_until = 0
    last_trading_signals_heartbeat = 0
    last_pnl_heartbeat = 0
    last_state_sync_heartbeat = 0

    try:
        if state_manager:
            # Synchronous startup path: set directly to avoid awaiting in sync function
            state_manager.allow_new_entries = True
            logger.info("Initialized: allow_new_entries = True (StateManager)")
        else:
            allow_new_entries = True
            logger.info("Initialized: allow_new_entries = True (global fallback)")
    except Exception:
        allow_new_entries = True
    shutdown_requested = False
    shutdown_complete = False

    # Initialize task variables
    trading_task = None
    persist_task = None
    pnl_task = None
    pnl_reconciliation_task = None
    heartbeat_task = None
    log_cleanup_task = None
    entry_records_validation_task = None
    state_sync_task = None
    scaling_manager_task = None
    task_handles = {}
    background_tasks = []

    # Load configuration
    config = BotConfig()

    logger.info(f"Trading bot configured for symbol: {config.SYMBOL}")
    logger.info(f"Trading timeframe: {config.TIMEFRAME} minutes")


def configure_event_loop_policy():
    """Configure event loop policy for the application.

    This allows for proper async behavior across different platforms.
    """
    try:
        if sys.platform == "win32":
            # Windows requires special event loop policy for subprocesses
            import asyncio
            asyncio.set_event_loop_policy(asyncio.WindowsSelectorEventLoopPolicy())
            logger.info("Configured Windows-specific event loop policy")
        else:
            # For Unix-based systems, use the default policy
            logger.info("Using default event loop policy for this platform")
    except Exception as e:
        logger.warning(f"Failed to configure event loop policy: {e}")
        logger.warning("Using system default event loop policy")


async def check_daily_pnl_reset():
    """
    Periodically check if the daily PNL needs to be reset due to date change.
    Uses Alpaca's clock for consistent timing regardless of travel.

    This runs as a background task and checks for date changes every 10 minutes.
    When a new date is detected, it archives the previous day's data and resets the daily PNL.
    """
    try:
        while not is_shutdown_in_progress():
            if pnl_manager:
                # Check if we need to reset for a new day
                reset_performed = pnl_manager.check_and_reset_daily_pnl()
                if reset_performed:
                    logger.info("Daily PNL reset performed due to date change")

                    # Force a position sync to ensure we have the latest data
                    await sync_positions(force=True)

            # Check every 10 minutes
            await asyncio.sleep(600)
    except asyncio.CancelledError:
        logger.info("Daily PNL reset check task cancelled")
    except Exception as e:
        logger.error(f"Error in daily PNL reset check: {e}")
        logger.error(traceback.format_exc())


async def run_trader():
    """Start and manage the main trading components of the bot.

    This function initializes Alpaca clients, performs initial state synchronization,
    and creates all necessary background tasks for the trading system.

    It integrates with the graceful shutdown system to ensure proper position management
    even during shutdown events.
    """
    global config, initial_sync_done, background_tasks, trading_client, historical_data_client
    global trading_task, persist_task, pnl_task, pnl_reconciliation_task, heartbeat_task
    global log_cleanup_task, entry_records_validation_task, state_sync_task, scaling_manager_task
    global daily_pnl_reset_task
    try:
        # Initialize Alpaca clients
        await setup_alpaca()

        # Register signal handlers if not already done
        register_signal_handlers()

        # Set up config if not already done
        if config is None:
            config = BotConfig()

        # Perform initial state sync
        await sync_positions(force=True)

        # Initialize order executor after clients and state are ready
        global order_executor
        order_executor = OrderExecutor(
            trading_client=trading_client,
            config=config,
            state_manager=state_manager,
            logger=logger,
            get_current_price=get_current_price,
            get_current_bid_ask=get_current_bid_ask,
            get_desired_quantity=get_desired_quantity,
            safe_decimal_conversion=safe_decimal_conversion,
            order_rate_limit=ORDER_RATE_LIMIT,
            is_shutdown_in_progress=is_shutdown_in_progress,
            compute_realized_pnl=compute_realized_pnl,
            current_timestamp=current_timestamp,
        )
        logger.debug("OrderExecutor initialized")

        # Ensure entry records exist for any current positions
        await ensure_entry_records()

        # Initialize PNL tracking
        global pnl_manager
        pnl_manager = await initialize_pnl_tracking(trading_client)
        logger.info("PNL tracking initialized successfully")

        # Mark initial sync as complete
        initial_sync_done = True
        logger.info("Initial state sync complete. Starting trading.")

        # Create trading logic wrapper
        trading_logic = TradingLogicWrapper()

        # Create tasks for background processes with proper naming

        # State synchronization
        state_sync_task = asyncio.create_task(
            state_sync_worker(), name="state_sync_worker"
        )

        # Trade history persistence
        persist_task = asyncio.create_task(
            persist_trade_history(), name="persist_trade_history"
        )

        # Trading signals handler
        trading_task = asyncio.create_task(
            handle_trading_signals(), name="handle_trading_signals"
        )

        # PnL logging task
        pnl_task = asyncio.create_task(
            log_pnl(), name="log_pnl"
        )

        # PnL reconciliation with Alpaca
        pnl_reconciliation_task = asyncio.create_task(
            reconcile_pnl_with_alpaca(), name="reconcile_pnl_with_alpaca"
        )

        # Heartbeat monitor
        heartbeat_task = asyncio.create_task(
            heartbeat_monitor(), name="heartbeat_monitor"
        )

        # Log cleanup worker
        log_cleanup_task = asyncio.create_task(
            log_cleanup_worker(), name="log_cleanup_worker"
        )

        # Entry records validation
        entry_records_validation_task = asyncio.create_task(
            validate_entry_records(), name="validate_entry_records"
        )

        # Scaling manager for position scaling
        if config and hasattr(config, 'SCALING_ENABLED') and config.SCALING_ENABLED:
            scaling_manager_task = asyncio.create_task(
                scaling_manager(), name="scaling_manager"
            )
        else:
            scaling_manager_task = None

        # Daily PNL reset check task
        daily_pnl_reset_task = asyncio.create_task(
            check_daily_pnl_reset(), name="check_daily_pnl_reset"
        )

        # Create a list of all tasks for gather
        tasks = [
            state_sync_task,
            persist_task,
            trading_task,
            pnl_task,
            pnl_reconciliation_task,
            heartbeat_task,
            log_cleanup_task,
            entry_records_validation_task,
            daily_pnl_reset_task
        ]

        # Add scaling task if enabled
        if scaling_manager_task:
            tasks.append(scaling_manager_task)

        # Make sure background_tasks is initialized
        if 'background_tasks' not in globals():
            global background_tasks
            background_tasks = []

        # Add tasks to global list for proper shutdown management
        background_tasks.extend(tasks)

        # Wait for all tasks
        try:
            await asyncio.gather(*tasks, return_exceptions=True)
        except asyncio.CancelledError:
            logger.info("Tasks were cancelled as part of normal shutdown")
        except Exception as e:
            logger.error(f"Error in task gather: {e}")
            raise  # Re-raise to be caught by outer try/except

    except asyncio.CancelledError:
        logger.info("Trading tasks were cancelled, possibly due to shutdown")
    except Exception as e:
        logger.error(f"Critical error in run_trader: {e}")
        logger.error(traceback.format_exc())
        # Only attempt shutdown if not already in progress
        if not is_shutdown_in_progress():
            await shutdown()


async def main():
    """Main function to start and manage the trading bot."""
    try:
        # Print initial greeting
        print_greeting()

        # Set up global variables needed for the bot to run
        setup_global_variables()

        # Create a wrapper event loop policy where needed
        configure_event_loop_policy()

        # Begin execution by registering signal handlers
        register_signal_handlers()

        # Start the trader and monitoring functions
        await run_trader()

    except asyncio.CancelledError:
        logger.info("Main task was cancelled, possibly due to shutdown")

        # If we're in a shutdown process, wait for it to complete
        global pending_shutdown_future, shutdown_in_progress
        if shutdown_in_progress and pending_shutdown_future and not pending_shutdown_future.done():
            logger.info("Waiting for shutdown sequence to complete before exiting...")
            try:
                # Wait with a reasonable timeout to prevent hanging indefinitely
                await asyncio.wait_for(pending_shutdown_future, timeout=60)
                logger.info("Shutdown sequence completed, now exiting main function")
            except asyncio.TimeoutError:
                logger.error("Timed out waiting for shutdown to complete")
            except Exception as shutdown_e:
                logger.error(f"Error waiting for shutdown: {shutdown_e}")
        else:
            # Allow some time for other tasks to clean up
            await asyncio.sleep(5)
    except Exception as e:
        logger.error(f"Critical error in main: {e}")
        return 1

    # Clean up any remaining tasks
    try:
        await cleanup_tasks()
    except Exception as cleanup_e:
        logger.error(f"Error during final task cleanup: {cleanup_e}")

    logger.info("Main function exiting")
    return 0


def handle_signal(sig):
    """Handle shutdown signals (SIGINT, SIGTERM) by initiating the graceful shutdown process.

    This handler ensures the full shutdown sequence completes by preventing Python's
    default signal handlers from terminating the program prematurely.

    Args:
        sig: The signal received (e.g., signal.SIGINT for Ctrl+C)
    """
    global is_shutting_down, shutdown_requested, shutdown_in_progress, pending_shutdown_future

    # Check if shutdown is already in progress
    if is_shutting_down or shutdown_requested or shutdown_in_progress:
        logger.warning("Shutdown already in progress. Please wait...")
        return

    # Mark shutdown flags
    is_shutting_down = True
    shutdown_requested = True
    shutdown_in_progress = True

    # Critical: Replace default SIGINT handler to prevent premature termination
    # This is the key to allowing steps 4-5 to complete
    if sig == signal.SIGINT:
        try:
            # Replace with a no-op handler that just logs
            signal.signal(signal.SIGINT, lambda s, f:
            logger.warning("Additional Ctrl+C received. Ignoring to allow shutdown to complete."))
            logger.debug("Default SIGINT handler disabled to allow complete shutdown")
        except Exception as e:
            logger.error(f"Failed to replace SIGINT handler: {e}")

    # Log the shutdown request
    logger.warning(
        f"⚠ Received exit signal {'SIGINT' if sig == signal.SIGINT else 'SIGTERM' if sig == signal.SIGTERM else str(sig)}. Initiating graceful shutdown..."
    )

    # Create a Future to track shutdown completion
    # This ensures the main thread can wait for it to complete
    loop = asyncio.get_event_loop()
    pending_shutdown_future = loop.create_future()

    # Create task for shutdown sequence
    try:
        # Create the shutdown task with a specific name for tracing
        shutdown_task = asyncio.create_task(shutdown(), name="complete_shutdown_sequence")

        # Add an error handler to the shutdown task
        def on_shutdown_done(task):
            try:
                # Retrieve result to handle any exceptions
                task.result()
                logger.info("✓ Shutdown sequence completed successfully.")
                global main_shutdown_complete
                main_shutdown_complete = True

                # Mark the future as done to signal completion
                if not pending_shutdown_future.done():
                    pending_shutdown_future.set_result(True)

            except asyncio.CancelledError:
                logger.error("Shutdown sequence was cancelled unexpectedly.")
                if not pending_shutdown_future.done():
                    pending_shutdown_future.set_exception(Exception("Shutdown cancelled"))
            except Exception as e:
                logger.error(f"Error during shutdown sequence: {e}")
                if not pending_shutdown_future.done():
                    pending_shutdown_future.set_exception(e)

        shutdown_task.add_done_callback(on_shutdown_done)
        logger.info("Graceful shutdown process started - please wait for completion")

    except Exception as e:
        logger.error(f"Failed to start shutdown sequence: {e}")
        if not pending_shutdown_future.done():
            pending_shutdown_future.set_exception(e)


async def cancel_background_tasks():
    """
    Cancels non-critical background tasks while preserving those needed for order monitoring.

    This function carefully preserves the following critical tasks during shutdown:
    - Order monitoring tasks
    - Pegged order management
    - Position verification tasks
    - Any other tasks essential for position exit during shutdown
    """
    try:
        logger.info("Starting selective background task cancellation...")

        # Get the current task to exclude it
        current = asyncio.current_task()
        all_tasks = [t for t in asyncio.all_tasks() if t is not current]

        # Define patterns for critical tasks that should NOT be canceled during shutdown
        # (using partial matching for more flexible pattern recognition)
        critical_patterns = [
            "monitor",
            "pegged",
            "order",
            "position",
            "sync",
            "exit",
            "shutdown",
        ]

        # Skip shutdown-related tasks to prevent deadlocks
        shutdown_patterns = ["shutdown", "exit_all_positions"]

        # Filter tasks into critical (preserve) and non-critical (cancel) groups
        tasks_to_cancel = []
        preserved_tasks = []

        # Count tasks by type for logging
        task_counts = {"total": len(all_tasks), "preserved": 0, "to_cancel": 0}

        # Rather than use asyncio.gather which can block, we'll cancel tasks and move on
        for task in all_tasks:
            # Skip already completed or cancelled tasks
            if task.done() or task.cancelled():
                continue

            task_str = str(task)
            task_name = task.get_name()

            # Determine if this is a critical task
            is_critical = False

            # First check for shutdown-specific tasks we should never cancel
            for pattern in shutdown_patterns:
                if pattern in task_name.lower() or pattern in task_str.lower():
                    is_critical = True
                    break

            # Then check for monitoring/order processing tasks if not already marked critical
            if not is_critical:
                for pattern in critical_patterns:
                    if pattern in task_name.lower() or pattern in task_str.lower():
                        is_critical = True
                        break

            # Preserve or cancel based on criticality
            if is_critical:
                preserved_tasks.append(task)
                task_counts["preserved"] += 1
            else:
                tasks_to_cancel.append(task)
                task_counts["to_cancel"] += 1

        # Log task statistics
        logger.info(
            f"Task cancellation analysis: {task_counts['total']} total tasks found"
        )
        logger.info(
            f"- Preserving {task_counts['preserved']} critical tasks for order monitoring"
        )
        logger.info(f"- Cancelling {task_counts['to_cancel']} non-critical tasks")

        # Actually cancel the non-critical tasks with individual error handling
        if tasks_to_cancel:
            cancel_count = 0
            for task in tasks_to_cancel:
                try:
                    if not task.done() and not task.cancelled():
                        task.cancel()
                        cancel_count += 1
                except Exception as e:
                    logger.error(f"Error cancelling task: {e}")

            logger.info(f"Successfully requested cancellation of {cancel_count} tasks")

        # No blocking wait for task completion - this allows shutdown to continue
        logger.info("Background task cancellation completed successfully")
        return True

    except Exception as e:
        logger.error(f"Critical error in cancel_background_tasks: {e}")
        # Use safer error logging
        logger.error(f"Error type: {type(e).__name__}")
        # Continue with shutdown despite errors
        return False


async def shutdown():
    """
    Initiates a graceful shutdown of the trading system, ensuring all positions are properly exited.

    This function follows these steps:
    1. Set shutdown flags to prevent new positions from being entered
    2. Selectively cancel background tasks that aren't needed for order processing
    3. Cancel any pending orders to clear the order book
    4. Exit any open positions using pegged orders when possible
    5. Verify positions are fully exited by checking with Alpaca API
    6. Persist final trade history
    7. Perform final cleanup steps

    The process prioritizes using pegged orders for controlled exits and verifies that positions
    are completely exited before finalizing the shutdown.
    """
    global is_shutting_down, shutdown_requested, main_shutdown_complete

    # --- Set shutdown flags to prevent new positions and signal other tasks ---
    try:
        async with shutdown_lock:
            # Check if this is a duplicate shutdown call from the same signal handler
            if main_shutdown_complete:
                logger.debug("Full shutdown sequence already completed.")
                return

            # Even if is_shutting_down is True, we want to ensure the sequence runs
            # We just won't set the flags again if they're already set
            if not is_shutting_down:
                logger.info("Setting shutdown flags to prevent new positions...")
                is_shutting_down = True
                shutdown_requested = True

                # Also mark the state manager's shutdown flag
                if state_manager:
                    await state_manager.mark_shutdown_initiated()
                    logger.info("State manager successfully marked as shutting down")
            else:
                logger.info("Shutdown flags already set, proceeding with shutdown sequence...")
    except Exception as e:
        logger.error(f"Error setting shutdown flags: {e}")
        # Continue anyway - force the flags
        is_shutting_down = True
        shutdown_requested = True

        # Set state manager shutdown flag directly as emergency fallback
        if state_manager:
            try:
                state_manager.is_shutting_down = True
                logger.info("State manager emergency shutdown flag applied")
            except Exception as state_err:
                logger.error(f"Failed to set state manager shutdown flag: {state_err}")

    logger.info("Initiating graceful shutdown sequence...")

    # --- Step 1: Cancel non-essential background tasks ---
    try:
        logger.info("Step 1/5: Stopping non-essential background tasks...")
        # Continue regardless of success/failure
        cancel_result = await cancel_background_tasks()
        if cancel_result:
            logger.info("✓ Non-essential background tasks stopped successfully.")
        else:
            logger.warning(
                "Background task cancellation had issues but proceeding with shutdown."
            )
    except Exception as e:
        logger.error(f"Error during background task cancellation: {e}")
        logger.warning("Continuing with shutdown despite background task errors...")

    # --- Step 2: Stop data fetching and non-critical processes ---
    try:
        logger.info("Step 2/5: Stopping data fetching and analytics...")
        await stop_non_critical_tasks()
        logger.info("✓ Data fetching and analytics stopped successfully.")
    except Exception as e:
        logger.error(f"Error stopping non-critical tasks: {e}")
        logger.warning("Continuing with shutdown despite non-critical task errors...")

    # --- Step 3: Cancel pending orders ---
    logger.info("Step 3/5: Canceling any pending orders...")
    try:
        # Use the enhanced direct cancellation method for shutdown
        await cancel_all_existing_orders(is_shutdown=True)
        logger.info("✓ All pending orders canceled.")
    except Exception as e:
        logger.error(f"Error canceling orders: {e}")
        logger.warning(
            "Continuing with position exit despite order cancellation issues..."
        )

    # --- Step 4: Close open positions - This is the critical step ---
    logger.info("Step 4/5: Exiting any open positions...")

    max_exit_attempts = 3  # Allow multiple exit attempts
    max_exit_time = (
        240  # Allow up to 4 minutes for position exits (increased from 3 minutes)
    )

    # Initialize exit_success with a default value
    exit_success = False
    position_exit_error = None

    try:
        # Simple direct call to the exit function with more specific error handling
        logger.info(f"Attempting position exit with {max_exit_attempts} attempts...")

        # Set a timeout for the entire position exit operation
        try:
            exit_success = await asyncio.wait_for(
                exit_all_positions_for_shutdown(max_exit_attempts, max_exit_time),
                timeout=max_exit_time + 30  # Add 30s buffer to prevent indefinite hanging
            )

            if exit_success:
                logger.info("✓ Position exit completed successfully!")
            else:
                logger.warning("⚠ Could not confirm all positions were exited")

        except asyncio.TimeoutError:
            logger.error("Position exit operation timed out after maximum wait time")
            position_exit_error = "TIMEOUT"
            # Continue with shutdown despite timeout

    except Exception as e:
        # Detailed error handling with traceback
        import traceback
        logger.error(f"Error during position exit: {str(e)}")
        logger.error(f"Error type: {type(e).__name__}")
        logger.error(f"Traceback: {traceback.format_exc()}")
        position_exit_error = f"{type(e).__name__}: {str(e)}"
        exit_success = False

    # Verify position status directly with Alpaca as a final check
    if not exit_success:
        logger.warning("Performing final verification of position status with Alpaca API...")
        try:
            # Get current positions directly from Alpaca as a final verification
            loop = asyncio.get_running_loop()
            positions = await asyncio.wait_for(
                loop.run_in_executor(None, lambda: trading_client.get_all_positions()),
                timeout=10
            )

            # Check if our symbol is in the positions
            has_position = any(pos.symbol == config.SYMBOL for pos in positions)

            if not has_position:
                logger.info("✓ Final verification confirms no positions remain for our symbol!")
                # Override the exit_success value since we've confirmed no positions exist
                exit_success = True
            else:
                logger.warning(f"⚠ Final verification shows positions still exist for {config.SYMBOL}")

        except Exception as verify_e:
            logger.error(f"Error during final position verification: {verify_e}")
            # Continue with shutdown process despite verification error

    # --- Step 5: Persist trade history ---
    logger.info("Step 5/5: Persisting final trade history...")
    try:
        # Use our lock-free version specifically for shutdown
        success = await persist_trade_history_for_shutdown()
        if success:
            logger.info("✓ Trade history persisted successfully.")
        else:
            logger.warning("Trade history persistence was unsuccessful.")
    except Exception as e:
        logger.error(f"Error persisting trade history: {e}")
        logger.warning(
            "Continuing with shutdown despite trade history persistence error..."
        )

    # --- Final status message ---
    if exit_success:
        logger.info("✓ All positions successfully exited.")
    else:
        # Record detailed error information
        error_details = f"Error: {position_exit_error}" if position_exit_error else "Unknown issue"
        logger.warning(
            f"⚠ Could not confirm all positions were exited. Check your Alpaca account. {error_details}"
        )

        # Log a specific instruction for manual cleanup if needed
        logger.warning(
            "MANUAL INTERVENTION REQUIRED: You may need to manually close positions in your Alpaca account."
        )

    # Final cleanup - force reset any lingering state
    try:
        # Clear any remaining global flags that might prevent clean termination
        logger.info("Performing final cleanup...")

        # Await the cleanup tasks function to ensure proper task management
        # This is critical to ensure all tasks are properly awaited before shutdown completes
        try:
            logger.info("Awaiting final task cleanup...")
            await cleanup_tasks()
            logger.info("✓ Task cleanup completed successfully")
        except Exception as task_cleanup_e:
            logger.error(f"Error during task cleanup: {task_cleanup_e}")

        # Log all remaining tasks for diagnostics
        remaining_tasks = []
        for task in asyncio.all_tasks():
            if (
                    task is not asyncio.current_task()
                    and not task.done()
                    and not task.cancelled()
                    and task.get_name() != "complete_shutdown_sequence"
            ):
                # Just log remaining tasks, don't try to cancel as it could block
                task_name = task.get_name()
                remaining_tasks.append(task_name)
                logger.debug(f"Remaining task at shutdown: {task_name}")

        if remaining_tasks:
            logger.warning(f"Shutdown completed with {len(remaining_tasks)} uncancelled tasks: {remaining_tasks}")
        else:
            logger.info("✓ All background tasks were properly cancelled")

        # Ensure state manager is properly reset
        if "state_manager" in globals() and state_manager is not None:
            state_manager.current_position = "none"
            state_manager.is_shutting_down = True
            state_manager.positions = {}
            logger.info("State manager forcibly reset during final cleanup")

        # Give a clear message about the bot being in shutdown state
        logger.info("Bot is now in a shutdown state - remaining tasks will be cleaned up before exit")

    except Exception as e:
        logger.error(f"Error in final cleanup: {e}")

    # Mark main shutdown as complete (this informs signal handlers)
    main_shutdown_complete = True

    logger.info("Graceful shutdown sequence complete.")
    logger.info("Bot stopped.")


async def exit_all_positions_for_shutdown(max_attempts=3, max_total_time=180):
    """
    Exits all open positions during shutdown process, with multiple verification steps.

    This function performs the following steps:
    1. Gets position information directly from Alpaca API
    2. Uses market orders or pegged orders to exit positions
    3. Verifies with Alpaca API that positions are fully closed
    4. Has multiple fallback mechanisms to ensure positions are closed

    Args:
        max_attempts (int): Maximum number of exit attempts before giving up
        max_total_time (int): Maximum total time in seconds to spend on exiting positions

    Returns:
        bool: True if all positions were successfully exited, False otherwise
    """
    # Critical diagnostic logging on function entry
    logger.critical("🔴 SHUTDOWN: EXIT_ALL_POSITIONS_FOR_SHUTDOWN FUNCTION CALLED")

    exit_start_time = time.time()
    exit_success = False
    attempt = 0
    loop = asyncio.get_running_loop()

    # Ensure we've marked all shutdown flags
    global is_shutting_down
    is_shutting_down = True
    logger.critical("🔴 SHUTDOWN: Global is_shutting_down flag set to True")

    # Mark the state manager as shutting down if it exists
    if "state_manager" in globals() and state_manager is not None:
        try:
            # Directly set the flag to avoid any potential lock issues
            state_manager.is_shutting_down = True
            logger.critical("🔴 SHUTDOWN: State manager marked as shutting down for position exit")
        except Exception as e:
            logger.critical(f"🔴 SHUTDOWN ERROR: Failed to set state manager flag: {e}")

    try:
        logger.info(
            f"Starting position exit process. Max time: {max_total_time}s, Max attempts: {max_attempts}."
        )
        # Create detailed tracking information to diagnose shutdown issues
        exit_tracking = {
            "attempts": 0,
            "api_failures": 0,
            "order_placement_failures": 0,
            "verification_failures": 0,
            "last_error": None,
            "has_positions": False,
            "position_details": None,
            "market_open": False
        }

        # First, check if we actually have any positions - directly with Alpaca API
        # to avoid potential issues with sync_positions
        try:
            # Get all positions directly with Alpaca API
            logger.critical("🔴 SHUTDOWN: Checking positions directly with Alpaca API...")
            alpaca_positions = await loop.run_in_executor(
                None, lambda: trading_client.get_all_positions()
            )
            logger.critical(f"🔴 SHUTDOWN: Received {len(alpaca_positions)} positions from Alpaca API")

            # Check specifically for our symbol
            symbol_position = None
            for pos in alpaca_positions:
                logger.critical(f"🔴 SHUTDOWN: Found position: {pos.symbol} {pos.side} {pos.qty} shares")
                if pos.symbol == config.SYMBOL:
                    symbol_position = pos
                    break

            if not symbol_position:
                logger.critical(
                    f"🔴 SHUTDOWN: No positions found for {config.SYMBOL} in Alpaca. Nothing to exit."
                )

                # Clear internal state to be consistent
                try:
                    if state_manager.current_position != "none":
                        logger.warning(
                            "Internal state indicates a position but Alpaca has none. Clearing internal state."
                        )
                        async with timeout_lock(position_lock, timeout=2):
                            state_manager.current_position = "none"
                            state_manager.positions = {}
                            await state_manager.clear_entry_records()
                except Exception as e:
                    logger.error(f"Error clearing internal state: {e}")

                return True

            # Position exists, proceed with exit
            position_side = "long" if float(symbol_position.qty) > 0 else "short"
            position_qty = abs(float(symbol_position.qty))
            logger.critical(
                f"🔴 SHUTDOWN: Found {position_side.upper()} position of {position_qty} shares for {config.SYMBOL}"
            )

        except Exception as e:
            logger.critical(f"🔴 SHUTDOWN ERROR: Checking positions with Alpaca API failed: {e}")
            logger.critical(f"🔴 SHUTDOWN ERROR type: {type(e).__name__}")
            import traceback
            logger.critical(f"🔴 SHUTDOWN ERROR traceback: {traceback.format_exc()}")
            # We'll continue and try again in the loop

        # Begin exit attempts loop
        while (
                attempt < max_attempts
                and time.time() - exit_start_time < max_total_time
                and not exit_success
        ):
            attempt += 1
            logger.info(f"Position exit attempt {attempt}/{max_attempts}...")

            try:
                # 1. Get all positions directly from Alpaca
                logger.info("Fetching current positions from Alpaca...")
                try:
                    # Add timeout protection for API calls
                    alpaca_positions = await asyncio.wait_for(
                        loop.run_in_executor(None, lambda: trading_client.get_all_positions()),
                        timeout=10  # 10 second timeout for API calls
                    )
                    # Track that we successfully got positions
                    exit_tracking["api_failures"] = 0
                except asyncio.TimeoutError:
                    logger.error("Timeout while fetching positions from Alpaca API")
                    exit_tracking["api_failures"] += 1
                    exit_tracking["last_error"] = "API_TIMEOUT"
                    # Wait briefly before retry
                    await asyncio.sleep(2)
                    continue
                except Exception as api_e:
                    logger.error(f"Error fetching positions from Alpaca API: {api_e}")
                    logger.error(f"Error type: {type(api_e).__name__}, Details: {str(api_e)}")
                    exit_tracking["api_failures"] += 1
                    exit_tracking["last_error"] = f"{type(api_e).__name__}: {str(api_e)}"
                    # Wait briefly before retry
                    await asyncio.sleep(2)
                    continue

                # Log the positions we found
                for pos in alpaca_positions:
                    logger.critical(
                        f"🔴 SHUTDOWN: Alpaca position: {pos.symbol} {pos.side} {pos.qty} shares"
                    )
                    # Track position details in our exit tracking
                    if pos.symbol == config.SYMBOL:
                        exit_tracking["has_positions"] = True
                        exit_tracking["position_details"] = {
                            "symbol": pos.symbol,
                            "side": pos.side,
                            "qty": pos.qty,
                            "current_price": pos.current_price
                        }

                # Check if we already have no positions
                if not alpaca_positions:
                    logger.info("✓ Alpaca reports no open positions. Exit successful!")
                    exit_success = True
                    break

                # Find our specific symbol position
                symbol_position = None
                for pos in alpaca_positions:
                    if pos.symbol == config.SYMBOL:
                        symbol_position = pos
                        break

                if not symbol_position:
                    logger.info(
                        f"✓ No position for {config.SYMBOL} found in Alpaca. Exit successful!"
                    )
                    exit_success = True
                    break

                # Position exists, proceed with exit
                position_side = "long" if float(symbol_position.qty) > 0 else "short"
                position_qty = abs(float(symbol_position.qty))

                logger.info(
                    f"Found {position_side.upper()} position of {position_qty} shares for {config.SYMBOL}"
                )

                # 2. Check for existing exit orders before trying to cancel them
                try:
                    # Correct parameters for alpaca-py TradingClient.get_orders method
                    from alpaca.trading.enums import QueryOrderStatus
                    from alpaca.trading.requests import GetOrdersRequest

                    # Create a request object for filtering orders
                    request_params = GetOrdersRequest(
                        status=QueryOrderStatus.OPEN
                    )

                    # Get all open orders first
                    existing_orders = await loop.run_in_executor(
                        None, lambda: trading_client.get_orders(request_params)
                    )

                    # Filter for our symbol
                    existing_orders = [order for order in existing_orders if order.symbol == config.SYMBOL]

                    # Check if we already have exit orders that match our position side
                    has_matching_exit_order = False
                    for order in existing_orders:
                        # For long positions, a SELL order is an exit order
                        # For short positions, a BUY order is an exit order
                        if (position_side == "long" and order.side == "sell") or \
                                (position_side == "short" and order.side == "buy"):
                            logger.info(
                                f"Found existing exit order: {order.id} ({order.side} {order.qty} shares at ${order.limit_price if order.type == 'limit' else 'market'})")
                            has_matching_exit_order = True
                            # If we already have a good exit order, we can skip placing a new one
                            # Just monitor the existing order instead
                            logger.info("Using existing exit order - will monitor for completion")
                            order_placed = True
                            break

                    # Only cancel orders if we don't have a matching exit order or if we have conflicting orders
                    if not has_matching_exit_order or len(existing_orders) > 1:
                        # Cancel any existing orders to avoid conflicts
                        await cancel_all_existing_orders()
                except Exception as e:
                    logger.error(f"Error checking existing orders: {e}")
                    # Proceed with cancellation as a safety measure
                    await cancel_all_existing_orders()

                # 3. Check market status - define both sync and async versions for flexibility
                # Define the async function first
                async def async_check_market_status():
                    """Async helper function to check market status"""
                    logger.critical("🔴 SHUTDOWN: Inside async_check_market_status function")
                    try:
                        # Get market state and extended hours state directly with await
                        market_state_tuple = await get_market_state()
                        extended_hours_tuple = await get_extended_hours_state()

                        # Parse the tuple results correctly
                        market_state_str, clock = market_state_tuple
                        extended_hours_str, _ = extended_hours_tuple

                        # Set boolean flags for market conditions
                        is_market_open = market_state_str == 'open' and (clock is not None and clock.is_open)
                        is_extended_hours = extended_hours_str in ['premarket', 'afterhours']

                        # Log with critical level for visibility during shutdown
                        logger.critical(
                            f"🔴 SHUTDOWN: Async market check - Status: {'OPEN' if is_market_open else 'CLOSED'}, "
                            f"Extended hours: {extended_hours_str}, Regular: {market_state_str}"
                        )

                        # Store in tracking dict for diagnostics
                        exit_tracking["market_open"] = is_market_open
                        exit_tracking["extended_hours"] = is_extended_hours

                        return is_market_open, is_extended_hours
                    except Exception as e:
                        logger.critical(f"🔴 SHUTDOWN ERROR: Async market check failed: {e}")
                        import traceback
                        logger.critical(f"🔴 SHUTDOWN ERROR traceback: {traceback.format_exc()}")
                        # Use safe defaults on failure
                        exit_tracking["market_open"] = False
                        exit_tracking["extended_hours"] = True
                        return False, True  # Safer default for extended hours - more aggressive pricing

                # Also define the sync version for compatibility
                def check_market_status():
                    """Helper function to check market status"""
                    logger.critical("🔴 SHUTDOWN: Inside check_market_status function")
                    try:
                        # Get market state and extended hours state - these return tuples, not dictionaries
                        market_state_tuple = asyncio.run_coroutine_threadsafe(get_market_state(), loop).result()
                        extended_hours_tuple = asyncio.run_coroutine_threadsafe(get_extended_hours_state(),
                                                                                loop).result()

                        # Parse the tuple results correctly
                        # market_state returns (state, clock) where state is 'open' or 'closed'
                        # extended_hours_state returns (state, seconds_remaining) where state is 'premarket', 'afterhours', or 'closed'
                        market_state_str, clock = market_state_tuple
                        extended_hours_str, _ = extended_hours_tuple

                        # Set boolean flags for market conditions
                        is_market_open = market_state_str == 'open' and (clock is not None and clock.is_open)
                        is_extended_hours = extended_hours_str in ['premarket', 'afterhours']

                        logger.info(
                            f"Market status: {'OPEN' if is_market_open else 'CLOSED'}, Extended hours: {extended_hours_str}, Regular: {market_state_str}"
                        )

                        # Store in tracking dict for diagnostics
                        exit_tracking["market_open"] = is_market_open
                        exit_tracking["extended_hours"] = is_extended_hours

                        return is_market_open, is_extended_hours
                    except Exception as e:
                        logger.error(f"Error checking market status: {e}")
                        logger.critical(f"🔴 SHUTDOWN ERROR: Error checking market status: {e}")
                        # SAFETY CHANGE: On market status check failure, assume market is CLOSED to prevent market orders
                        # This forces the use of limit orders which is safer during uncertain market conditions
                        logger.error(f"🔴 SHUTDOWN ERROR: Assuming market is CLOSED for safety.")
                        exit_tracking["market_open"] = False
                        exit_tracking["extended_hours"] = False
                        return False, False

                # Critical diagnostic to see if we reach this point
                logger.critical(f"🔴 SHUTDOWN: About to check market status for exit of {position_side} position")

                # Check market status using our helper function - use the async version directly
                try:
                    is_market_open, is_extended_hours = await async_check_market_status()
                    logger.critical(
                        f"🔴 SHUTDOWN: Market status from async check: Open={is_market_open}, Extended={is_extended_hours}")
                except Exception as market_e:
                    # Handle exception and use safe defaults
                    logger.critical(f"🔴 SHUTDOWN ERROR: Async market status check failed: {market_e}")
                    import traceback
                    logger.critical(f"🔴 SHUTDOWN ERROR traceback: {traceback.format_exc()}")
                    # Assume conservative values
                    is_market_open = False
                    is_extended_hours = True  # Assume extended hours for more aggressive pricing
                    logger.critical("🔴 SHUTDOWN: Using fallback market status: Open=False, Extended=True")

                # Always use pegged limit orders for graceful shutdown
                # Market orders don't get filled during extended hours and will only execute during next market open
                logger.critical("🔴 SHUTDOWN: Using pegged limit orders for position exit with progressive pricing.")

                # Set up placement flag
                order_placed = False
                logger.critical(f"🔴 SHUTDOWN: Initialized order_placed={order_placed}")

                # 4. Place exit order
                # Always use limit orders for all market conditions as requested
                # This ensures consistent behavior between regular and extended hours
                logger.critical("🔴 SHUTDOWN: Starting exit order placement process")

                # Initialize variables to default values to avoid unbound local variable errors
                current_price = None
                limit_price = None
                bid_price = None
                ask_price = None
                spread = Decimal("0.02")  # Default spread

                try:
                    logger.critical(f"🔴 SHUTDOWN: Getting current price for {config.SYMBOL}")
                    # Get current price and bid/ask for detailed market context
                    current_price = await get_current_price(config.SYMBOL)
                    if current_price is None:
                        logger.critical(
                            "🔴 SHUTDOWN: Could not get current price for exit order; using position average price")
                        # Fall back to position average entry price if available from symbol_position
                        if symbol_position and hasattr(symbol_position, 'avg_entry_price'):
                            current_price = Decimal(
                                str(symbol_position.avg_entry_price))  # Use position's average entry price
                        else:
                            current_price = Decimal('14.0')  # Ultimate fallback if no position data available
                        logger.critical(f"🔴 SHUTDOWN: Using fallback price: {current_price}")
                    else:
                        current_price = Decimal(str(current_price))
                        logger.critical(f"🔴 SHUTDOWN: Got current price: {current_price}")

                    logger.info(f"Current price for {config.SYMBOL} is {current_price}")

                    # Get bid/ask prices for spread calculation
                    try:
                        # Fetch latest quote to get bid/ask
                        quote_request = StockLatestQuoteRequest(symbol_or_symbols=config.SYMBOL)
                        quote_response = await loop.run_in_executor(
                            None, lambda: historical_data_client.get_stock_latest_quote(quote_request)
                        )

                        # Extract bid/ask prices
                        if config.SYMBOL in quote_response:
                            quote_data = quote_response[config.SYMBOL]
                            bid_price = Decimal(str(quote_data.bid_price))
                            ask_price = Decimal(str(quote_data.ask_price))
                            spread = ask_price - bid_price
                            logger.debug(f"Quote data: Bid={bid_price}, Ask={ask_price}, Spread={spread}")
                        else:
                            # Fallback if quote not available
                            logger.debug("Quote data not available, using estimated bid/ask")
                            bid_price = current_price - Decimal("0.01")
                            ask_price = current_price + Decimal("0.01")
                            spread = Decimal("0.02")
                    except Exception as quote_e:
                        # Handle quote fetch error gracefully
                        logger.debug(f"Could not fetch bid/ask prices: {quote_e}")
                        bid_price = current_price - Decimal("0.01")
                        ask_price = current_price + Decimal("0.01")
                        spread = Decimal("0.02")

                    # For graceful shutdown, use a minimal offset to make orders more competitive
                    # This ensures faster fills by making the price slightly more aggressive
                    base_offset = Decimal("0.01")

                    logger.critical(
                        f"🔴 SHUTDOWN: Using minimal offset of $0.01 for graceful shutdown to ensure competitive pricing")

                    # Determine final limit price with minimal offset in appropriate direction
                    # For long positions (sell orders), go slightly below market to attract buyers
                    # For short positions (buy orders), go slightly above market to attract sellers
                    if position_side == "long":
                        limit_price = current_price - base_offset  # Slightly below market for sell orders
                        logger.info(
                            f"GRACEFUL SHUTDOWN: Setting sell price at ${limit_price} (market-$0.01) to improve fill probability")
                    else:  # short position
                        limit_price = current_price + base_offset  # Slightly above market for buy orders
                        logger.info(
                            f"GRACEFUL SHUTDOWN: Setting buy price at ${limit_price} (market+$0.01) to improve fill probability")

                    # Format price to 2 decimal places
                    limit_price = limit_price.quantize(Decimal("0.01"), rounding=ROUND_HALF_UP)
                    logger.debug(f"Calculated limit price: {limit_price} for {position_side} position")

                    # Enhanced logging with detailed order context
                    logger.info(
                        f"EXIT ORDER: Setting {position_side.upper()} position limit price at ${limit_price:.2f} "
                        f"[current: ${current_price:.2f}, offset: ${base_offset:.2f}, "
                        f"market: {'EXTENDED' if is_extended_hours else 'REGULAR'}, "
                        f"attempt: {attempt + 1}/{max_attempts}, "
                        f"spread: {spread:.4f}]"
                    )

                    if position_side == "long":
                        # Create sell limit order using alpaca-py request objects
                        from alpaca.trading.requests import LimitOrderRequest
                        from alpaca.trading.enums import OrderSide, TimeInForce

                        # Create the proper request object
                        order_request = LimitOrderRequest(
                            symbol=config.SYMBOL,
                            qty=float(position_qty),
                            side=OrderSide.SELL,
                            time_in_force=TimeInForce.DAY,
                            limit_price=float(limit_price)
                        )

                        exit_order = await loop.run_in_executor(
                            None,
                            lambda: trading_client.submit_order(order_request)
                        )
                        logger.info(
                            f"Submitted SELL limit order at ${limit_price} for {position_qty} shares"
                        )
                        order_placed = True

                    else:  # Short position
                        # Create buy limit order using alpaca-py request objects
                        from alpaca.trading.requests import LimitOrderRequest
                        from alpaca.trading.enums import OrderSide, TimeInForce

                        # Create the proper request object
                        order_request = LimitOrderRequest(
                            symbol=config.SYMBOL,
                            qty=float(position_qty),
                            side=OrderSide.BUY,
                            time_in_force=TimeInForce.DAY,
                            limit_price=float(limit_price)
                        )

                        exit_order = await loop.run_in_executor(
                            None,
                            lambda: trading_client.submit_order(order_request)
                        )
                        logger.info(
                            f"Submitted BUY limit order at ${limit_price} for {position_qty} shares"
                        )
                        order_placed = True

                except Exception as e:
                    logger.error(f"Error submitting direct limit order: {e}")
                    logger.error(f"Error type: {type(e).__name__}")
                    logger.info("Falling back to standard place_order method...")

                    # Fall back to standard place_order
                    try:
                        if position_side == "long":
                            try:
                                # Make sure limit_price is not None and convert to float
                                float_limit_price = float(limit_price) if limit_price is not None else None
                                logger.critical(
                                    f"🔴 SHUTDOWN: Placing fallback SELL order with limit price: {float_limit_price}")

                                # For long positions, we need to place a SELL order
                                order_placed = await place_order(
                                    config.SYMBOL,
                                    position_qty,
                                    "sell",
                                    order_type="limit",
                                    limit_price=float_limit_price,
                                    is_close=True,
                                )
                            except Exception as e:
                                logger.critical(f"🔴 SHUTDOWN ERROR: Error in fallback SELL order: {e}")
                                import traceback
                                logger.critical(f"🔴 SHUTDOWN ERROR traceback: {traceback.format_exc()}")
                                # If limit order fails, try a market order as last resort
                                logger.critical("🔴 SHUTDOWN: Trying market order as final fallback")
                                order_placed = await place_order(
                                    config.SYMBOL,
                                    position_qty,
                                    "sell",
                                    order_type="market",  # Use market order as last resort
                                    is_close=True,
                                )
                        else:  # Short position
                            try:
                                # Make sure limit_price is not None and convert to float
                                float_limit_price = float(limit_price) if limit_price is not None else None
                                logger.critical(
                                    f"🔴 SHUTDOWN: Placing fallback BUY order with limit price: {float_limit_price}")

                                # For short positions, we need to place a BUY order
                                order_placed = await place_order(
                                    config.SYMBOL,
                                    position_qty,
                                    "buy",
                                    order_type="limit",
                                    limit_price=float_limit_price,
                                    is_close=True,
                                )
                            except Exception as e:
                                logger.critical(f"🔴 SHUTDOWN ERROR: Error in fallback BUY order: {e}")
                                import traceback
                                logger.critical(f"🔴 SHUTDOWN ERROR traceback: {traceback.format_exc()}")
                                # If limit order fails, try a market order as last resort
                                logger.critical("🔴 SHUTDOWN: Trying market order as final fallback")
                                order_placed = await place_order(
                                    config.SYMBOL,
                                    position_qty,
                                    "buy",
                                    order_type="market",  # Use market order as last resort
                                    is_close=True,
                                )
                    except Exception as e:
                        logger.error(f"Fallback order placement also failed: {e}")
                        logger.error(f"Error type: {type(e).__name__}")

                # Check if order placement succeeded
                if not order_placed:
                    logger.warning(
                        f"Failed to place exit order on attempt {attempt}. Will retry."
                    )
                    exit_tracking["order_placement_failures"] += 1
                    await asyncio.sleep(3)  # Wait before retry
                    continue

                # 5. Wait for order to complete
                wait_start = time.time()
                # Increase wait time based on market conditions
                max_order_wait = min(45,
                                     config.PEGGED_ORDER_TIMEOUT_SEC) if is_market_open else config.PEGGED_ORDER_TIMEOUT_SEC  # Use config timeout value

                logger.info(f"Waiting up to {max_order_wait}s for position exit...")

                # Monitor order completion
                while time.time() - wait_start < max_order_wait:
                    # Direct position check with Alpaca
                    try:
                        current_positions = await loop.run_in_executor(
                            None, lambda: trading_client.get_all_positions()
                        )

                        # Check if our symbol is still in positions
                        symbol_still_exists = False
                        for pos in current_positions:
                            if pos.symbol == config.SYMBOL:
                                symbol_still_exists = True
                                break

                        if not symbol_still_exists:
                            logger.info("✓ Position successfully exited!")
                            exit_success = True
                            break
                    except Exception as e:
                        logger.error(f"Error checking position status: {e}")
                        logger.error(f"Error type: {type(e).__name__}")

                    # Briefly sleep before next check
                    await asyncio.sleep(2)

                # Check if exit was successful
                if exit_success:
                    break

                # If we're here, order didn't complete in time
                logger.warning(f"Order didn't complete within {max_order_wait}s.")
                exit_tracking["verification_failures"] += 1

                # Try to cancel if it's a limit order and market is closed
                if not is_market_open:
                    try:
                        logger.info(
                            "Cancelling pending limit order and will try again..."
                        )
                        await cancel_all_existing_orders()
                    except Exception as e:
                        logger.error(f"Error cancelling orders: {e}")

            except Exception as e:
                logger.error(f"Error during exit attempt {attempt}: {e}")
                logger.error(f"Error type: {type(e).__name__}, Details: {str(e)}")
                exit_tracking["last_error"] = f"{type(e).__name__}: {str(e)}"

                # Log detailed traceback for better debugging
                import traceback
                logger.error(f"Traceback: {traceback.format_exc()}")

            # Wait before next attempt with incremental backoff
            backoff_time = min(3 * (attempt + 1), 10)  # Incremental backoff capped at 10s
            logger.info(f"Waiting {backoff_time}s before next exit attempt...")
            await asyncio.sleep(backoff_time)

            # Update attempt counter in tracking
            exit_tracking["attempts"] += 1

        # Last resort: force exit if all attempts failed
        if not exit_success:
            logger.warning(
                "All standard exit attempts failed. Trying emergency force exit..."
            )

            # Log detailed diagnostics about what happened during normal exit attempts
            logger.warning(f"Exit diagnostics: {exit_tracking}")

            # Add outer try-except for the entire emergency exit block
            try:
                # Critical log message to track start of emergency exit
                logger.critical(f"🔴 SHUTDOWN EMERGENCY: Starting emergency exit procedure")

                # First, cancel any orders and get positions in a properly structured try-except block
                try:
                    # Cancel any lingering orders
                    await cancel_all_existing_orders()

                    # Get final position status
                    final_positions = await loop.run_in_executor(
                        None, lambda: trading_client.get_all_positions()
                    )
                except Exception as e:
                    logger.critical(f"🔴 SHUTDOWN EMERGENCY: Error getting positions for emergency exit: {e}")
                    import traceback
                    logger.critical(f"🔴 SHUTDOWN EMERGENCY: Traceback: {traceback.format_exc()}")
                    # Continue with empty list if positions can't be fetched
                    final_positions = []

                # Now process positions in a new block
                # Check if we still have the position
                for pos in final_positions:
                    if pos.symbol == config.SYMBOL:
                        position_side = "long" if float(pos.qty) > 0 else "short"
                        position_qty = abs(float(pos.qty))

                        logger.warning(
                            f"Emergency exit for {position_side.upper()} position with {position_qty} shares"
                        )

                    # Place aggressive limit order for emergency exit
                    order_placed = False  # Track if we successfully placed an order
                    try:
                        logger.critical("🔴 SHUTDOWN EMERGENCY: Attempting to place aggressive limit order")
                        # Initialize variables to default values to avoid unbound local variable errors
                        current_price = None
                        limit_price = None
                        emergency_offset = Decimal("0.15")
                        logger.critical(f"🔴 SHUTDOWN EMERGENCY: Using emergency offset of {emergency_offset}")

                        # Get current price for extremely aggressive limit order
                        logger.critical(f"🔴 SHUTDOWN EMERGENCY: Getting current price for {config.SYMBOL}")
                        current_price = await get_current_price(config.SYMBOL)
                        if current_price is None:
                            # Fallback to position data if price fetch fails
                            logger.critical(
                                "🔴 SHUTDOWN EMERGENCY: Could not get current price, using position average price")
                            current_price = Decimal(str(pos.avg_entry_price))
                        else:
                            current_price = Decimal(str(current_price))
                        logger.critical(f"🔴 SHUTDOWN EMERGENCY: Current price: {current_price}")

                        logger.info(f"Current price for {config.SYMBOL} is {current_price}")

                        # Use much larger offset for emergency exit (200% more aggressive than regular exits)
                        # This ensures we get filled while still using limit orders

                        # Access the check_market_status function we created earlier, or define it again if needed
                        if 'check_market_status' in locals():
                            # Use the existing function if available
                            is_market_open, is_extended_hours = check_market_status()
                        else:
                            # Define the function here for emergency exit if not available in scope
                            def emergency_check_market_status():
                                """Helper function to check market status for emergency exit"""
                                try:
                                    # Set a timeout to prevent hanging
                                    market_state_tuple = asyncio.run_coroutine_threadsafe(get_market_state(),
                                                                                          loop).result(timeout=10)
                                    extended_hours_tuple = asyncio.run_coroutine_threadsafe(get_extended_hours_state(),
                                                                                            loop).result(timeout=10)

                                    market_state_str, clock = market_state_tuple
                                    extended_hours_str, _ = extended_hours_tuple

                                    mkt_open = market_state_str == 'open' and (clock is not None and clock.is_open)
                                    ext_hours = extended_hours_str in ['premarket', 'afterhours']

                                    logger.critical(
                                        f"🔴 SHUTDOWN EMERGENCY: Market status: {'OPEN' if mkt_open else 'CLOSED'}, Extended hours: {extended_hours_str}")
                                    return mkt_open, ext_hours
                                except Exception as e:
                                    logger.critical(
                                        f"🔴 SHUTDOWN EMERGENCY: Error checking market status: {e}. Using safe defaults.")
                                    import traceback
                                    logger.critical(f"🔴 SHUTDOWN EMERGENCY: Traceback: {traceback.format_exc()}")
                                    return False, True  # Assume extended hours for more aggressive pricing in emergency

                            # Call our emergency function
                            is_market_open, is_extended_hours = emergency_check_market_status()

                        # Double the offset during extended hours for even more aggressive pricing
                        if is_extended_hours and not is_market_open:
                            logger.debug(
                                f"Emergency exit: Extended hours detected, doubling offset from {emergency_offset} to {emergency_offset * Decimal('2')}")
                            emergency_offset *= Decimal('2')  # Use Decimal to avoid float multiplication error

                        # Determine limit price based on position side with aggressive offset
                        limit_price = (current_price + emergency_offset) if position_side == "short" else (
                                current_price - emergency_offset)
                        limit_price = limit_price.quantize(Decimal("0.01"), rounding=ROUND_HALF_UP)
                        logger.critical(
                            f"🔴 SHUTDOWN EMERGENCY: Calculated limit price: {limit_price} for {position_side} position")

                        logger.info(
                            f"EMERGENCY EXIT: Using {'high' if position_side == 'short' else 'low'} limit price at ${limit_price} [current: ${current_price}, emergency offset: ${emergency_offset}]"
                        )

                        # Define order_side here to ensure it's in scope for both try blocks
                        order_side = "buy" if position_side == "short" else "sell"

                        # First try direct order placement for emergency exit
                        try:
                            # Create order object
                            logger.critical(
                                f"🔴 SHUTDOWN EMERGENCY: Placing {order_side} limit order for {position_qty} shares at ${limit_price}")

                            # Make sure all variables needed for the order are defined and in scope
                            # Replace submission module with direct call to place_order function
                            if position_side == "short":
                                # For short positions, we need a buy order to close
                                order = await place_order(
                                    symbol=config.SYMBOL,
                                    qty=position_qty,
                                    side="buy",
                                    order_type="limit" if limit_price is not None else "market",
                                    limit_price=limit_price,
                                    is_close=True
                                )
                            else:
                                # For long positions, we need a sell order to close
                                order = await place_order(
                                    symbol=config.SYMBOL,
                                    qty=position_qty,
                                    side="sell",
                                    order_type="limit" if limit_price is not None else "market",
                                    limit_price=limit_price,
                                    is_close=True
                                )

                            if order:
                                logger.critical(
                                    f"🔴 SHUTDOWN EMERGENCY: Exit order placed successfully: {order.id} for {position_qty} shares at ${limit_price}")
                                exit_tracking["last_order_id"] = order.id
                                logger.critical(f"🔴 SHUTDOWN EMERGENCY: Waiting 15 seconds for order to fill")
                                await asyncio.sleep(15)  # Give the order time to fill
                                logger.critical(f"🔴 SHUTDOWN EMERGENCY: Wait completed, checking order status")

                                # Check fill status - use a timeout to prevent hanging on order status check
                                try:
                                    await asyncio.wait_for(check_if_order_filled(order.id), timeout=15)
                                    order_placed = True
                                except asyncio.TimeoutError:
                                    logger.critical(f"🔴 SHUTDOWN EMERGENCY: Order status check timed out after 15s")
                                    # Continue execution instead of breaking with timeout
                                    order_placed = True  # We assume order is placed even if we can't check it
                                break
                        except Exception as direct_e:
                            logger.critical(f"🔴 SHUTDOWN EMERGENCY ERROR: Direct order placement failed: {direct_e}")
                            logger.critical(f"🔴 SHUTDOWN EMERGENCY ERROR type: {type(direct_e).__name__}")
                            import traceback
                            logger.critical(f"🔴 SHUTDOWN EMERGENCY ERROR traceback: {traceback.format_exc()}")

                            # Then try fallback to normal place_order function if direct method failed
                            logger.critical("🔴 SHUTDOWN EMERGENCY: Falling back to standard place_order method...")
                            try:
                                # Define fallback order arguments explicitly - must include order_type
                                try:
                                    # First try with limit order
                                    float_limit_price = float(limit_price) if limit_price is not None else None
                                    logger.critical(
                                        f"🔴 SHUTDOWN EMERGENCY: Placing fallback {order_side} limit order with price ${float_limit_price}")

                                    order = await place_order(
                                        symbol=config.SYMBOL,
                                        qty=position_qty,
                                        side=order_side,
                                        order_type="limit",  # MUST specify order_type
                                        limit_price=float_limit_price,
                                        is_close=True  # Mark as closing order
                                    )
                                except Exception as limit_e:
                                    logger.critical(
                                        f"🔴 SHUTDOWN EMERGENCY: Limit order failed: {limit_e}, trying market order")
                                    # If limit order fails, try market order as absolute last resort
                                    logger.critical(
                                        f"🔴 SHUTDOWN EMERGENCY: Final attempt with market order for {position_qty} shares")

                                    order = await place_order(
                                        symbol=config.SYMBOL,
                                        qty=position_qty,
                                        side=order_side,
                                        order_type="market",  # Market order as absolute last resort
                                        is_close=True  # Mark as closing order
                                    )

                                if order:
                                    logger.critical(f"🔴 SHUTDOWN EMERGENCY: Fallback exit order placed: {order.id}")
                                    exit_tracking["last_order_id"] = order.id
                                    logger.critical(
                                        f"🔴 SHUTDOWN EMERGENCY: Waiting 15 seconds for fallback order to fill")
                                    await asyncio.sleep(15)  # Give the order time to fill
                                    logger.critical(
                                        f"🔴 SHUTDOWN EMERGENCY: Wait completed, checking fallback order status")

                                    # Check fill status with timeout protection
                                    try:
                                        # Use the properly defined check_if_order_filled function
                                        await asyncio.wait_for(
                                            check_if_order_filled(order.id),
                                            timeout=15
                                        )
                                        order_placed = True
                                    except asyncio.TimeoutError:
                                        logger.critical(
                                            f"🔴 SHUTDOWN EMERGENCY: Fallback order status check timed out after 15s")
                                        # Continue execution instead of breaking with timeout
                                        order_placed = True  # We assume order is placed even if we can't check it
                                    break

                            except Exception as fallback_e:
                                logger.critical(
                                    f"🔴 SHUTDOWN EMERGENCY ERROR: Fallback order placement failed: {fallback_e}")
                                logger.critical(f"🔴 SHUTDOWN EMERGENCY ERROR type: {type(fallback_e).__name__}")
                                import traceback
                                logger.critical(f"🔴 SHUTDOWN EMERGENCY ERROR traceback: {traceback.format_exc()}")

                            # Only continue with verification if we didn't already break out of the loop
                            if not order_placed:
                                # Brief wait for processing before final verification
                                logger.critical(
                                    "🔴 SHUTDOWN EMERGENCY: No order was successfully placed, waiting 5 seconds before verification")
                                await asyncio.sleep(5)
                                logger.critical("🔴 SHUTDOWN EMERGENCY: Proceeding to final verification")

                                try:
                                    # Final verification
                                    last_check = await loop.run_in_executor(
                                        None, lambda: trading_client.get_all_positions()
                                    )

                                    position_closed = True
                                    for final_pos in last_check:
                                        if final_pos.symbol == config.SYMBOL:
                                            position_closed = False
                                            logger.critical(
                                                f"🔴 SHUTDOWN EMERGENCY: Position still exists after all exit attempts: {final_pos.symbol} {final_pos.side} {final_pos.qty}")
                                            break

                                    if position_closed:
                                        logger.critical("🔴 SHUTDOWN EMERGENCY: Position has been closed successfully")
                                        exit_success = True
                                    else:
                                        logger.critical(
                                            "🔴 SHUTDOWN EMERGENCY: Position still exists after all exit attempts - manual intervention required")
                                except Exception as e:
                                    logger.critical(f"🔴 SHUTDOWN EMERGENCY: Error during final verification: {e}")
                                    import traceback
                                    logger.critical(f"🔴 SHUTDOWN EMERGENCY: Traceback: {traceback.format_exc()}")
                    except Exception as e:
                        logger.critical(f"🔴 SHUTDOWN EMERGENCY: Critical error during emergency exit: {e}")
                        import traceback
                        logger.critical(f"🔴 SHUTDOWN EMERGENCY: Traceback: {traceback.format_exc()}")
            # Add the missing except clause for the outer try block
            except Exception as outer_e:
                logger.critical(f"🔴 SHUTDOWN EMERGENCY: Fatal error in emergency exit procedure: {outer_e}")
                import traceback
                logger.critical(f"🔴 SHUTDOWN EMERGENCY: Outer traceback: {traceback.format_exc()}")

        # Clean up internal state regardless of exit success
        try:
            # Temporarily disable position syncing to avoid lock contentions during shutdown
            global perform_position_sync, perform_state_sync

            # Disable position and state syncing to prevent lock contention
            if "perform_position_sync" in globals():
                old_position_sync = perform_position_sync
                perform_position_sync = False
                logger.info("Position syncing disabled for shutdown")

            if "perform_state_sync" in globals():
                old_state_sync = perform_state_sync
                perform_state_sync = False
                logger.info("State syncing disabled for shutdown")

            # Try to acquire locks with shorter timeout during shutdown
            try:
                async with timeout_lock(position_lock, timeout=2):
                    async with timeout_lock(state_lock, timeout=2):
                        # Reset state manager to have no positions
                        if state_manager.current_position != "none":
                            logger.info("Resetting internal position state...")
                            state_manager.current_position = "none"
                            state_manager.positions = {}
                            await state_manager.clear_entry_records()
                            logger.info("Internal position state successfully reset")
            except asyncio.TimeoutError:
                # If we can't get the locks, force reset the state anyway
                logger.warning(
                    "Could not acquire locks for state reset - forcing state reset"
                )

                # Force reset the state without locks
                try:
                    state_manager.current_position = "none"
                    state_manager.positions = {}
                    # Don't await here as we might not have the lock
                    state_manager.entry_records = []
                    logger.info("Forced state reset completed")
                except Exception as e:
                    logger.error(f"Error resetting internal state: {e}")
        except Exception as internal_e:
            logger.error(f"Error during internal state cleanup: {internal_e}")

        # Final elapsed time calculation
        try:
            elapsed = time.time() - exit_start_time

            # Log complete exit diagnostics for troubleshooting
            exit_tracking["total_time"] = f"{elapsed:.1f}s"
            exit_tracking["final_result"] = "SUCCESS" if exit_success else "FAILURE"

            # Log detailed results
            logger.info(
                f"Position exit process completed in {elapsed:.1f}s with result: {'SUCCESS' if exit_success else 'FAILURE'}"
            )
            logger.info(f"Complete exit diagnostics: {exit_tracking}")
        except Exception as final_e:
            logger.error(f"Error during final logging: {final_e}")
            elapsed = 0  # Default value if calculation fails
    except Exception as outer_e:
        # Catch-all for any unexpected errors in the entire function
        logger.critical(f"🔴 SHUTDOWN EMERGENCY: Critical error in exit_all_positions_for_shutdown: {outer_e}")
        import traceback
        logger.critical(f"🔴 SHUTDOWN EMERGENCY: Traceback: {traceback.format_exc()}")
        exit_success = False  # Mark as failure if we had an unhandled error

    # Return result outside of all try/except blocks
    return exit_success


# Helper function to check if the bot is shutting down from any source
def is_shutdown_in_progress():
    """
    Centralized function to check if shutdown is in progress from any source.
    This checks multiple flags to ensure we catch all shutdown scenarios.

    Returns:
        bool: True if shutdown is in progress, False otherwise
    """
    # Check the global shutdown flag
    if "is_shutting_down" in globals() and globals()["is_shutting_down"]:
        return True

    # Check the state manager shutdown flag if available
    if "state_manager" in globals() and globals()["state_manager"] is not None:
        if getattr(globals()["state_manager"], "is_shutting_down", False):
            return True

    # Check if new entries are disabled (prefer centralized state manager when available)
    try:
        if "state_manager" in globals() and globals()["state_manager"] is not None:
            if not getattr(globals()["state_manager"], "allow_new_entries", True):
                return True
    except Exception:
        pass
    if "allow_new_entries" in globals() and not globals()["allow_new_entries"]:
        return True

    # Check if the shutdown was requested
    if "shutdown_requested" in globals() and globals()["shutdown_requested"]:
        return True

    return False


# ---------------- Scaling Manager Task ----------------
async def scaling_manager():
    """
    Manages position scaling based on price movement and configured rules.

    This function runs as a separate task and is responsible for:
    1. Tracking position size changes
    2. Placing scaling orders when appropriate conditions are met
    3. Managing scaling parameters and backoff timing

    Will immediately exit if shutdown is in progress to avoid placing new orders during shutdown.

    Enhanced with:
    - Improved backoff strategy with configurable maximum times
    - Flag timeout mechanisms to prevent stuck states
    - Better order size calculations with minimum thresholds
    - Enhanced position size tracking for large-scale entries
    """
    global last_logged_price, is_shutting_down, initial_entry_done
    last_scaling_price = None
    initial_entry_done = False
    current_position_size = Decimal("0")
    previous_position_size = Decimal("0")  # Track previous size to detect changes
    max_position_size = Decimal("0")
    debug_logged = False  # Track if we've logged debug info this cycle
    last_scaling_attempt = 0  # Track the time of the last scaling attempt
    consecutive_rejections = 0  # Track consecutive rejected scaling attempts
    order_just_completed = False  # Flag to track if an order was just completed
    last_log_time = 0  # Track last time we logged to prevent flooding

    # New tracking variables for timeouts
    scaling_order_active_since = 0  # Track when the scaling_order_active flag was set
    initial_entry_in_progress_since = 0  # Track when the initial_entry_in_progress flag was set

    # Add mutex lock to prevent multiple concurrent executions
    scaling_lock = asyncio.Lock()

    # First check for shutdown before even starting the loop
    if is_shutdown_in_progress():
        logger.warning("Scaling manager not starting due to shutdown in progress")
        return

    while True:
        # Check for shutdown signal immediately at the top of each loop iteration
        if is_shutdown_in_progress():
            logger.warning(
                "Shutdown detected in scaling manager - exiting immediately to prevent new orders"
            )
            # Cancel any pending scaling orders to avoid race conditions
            if getattr(state_manager, "scaling_order_active", False):
                try:
                    logger.info(
                        "Attempting to cancel any active scaling orders during shutdown"
                    )
                    # Reset the centralized flag
                    state_manager.scaling_order_active = False
                except Exception as e:
                    logger.error(
                        f"Error cancelling active scaling order during shutdown: {e}"
                    )
            break
        # Use a lock to prevent multiple instances of the loop from running
        if scaling_lock.locked():
            await asyncio.sleep(0.5)
            continue

        async with scaling_lock:
            try:
                # Check if initial entry is currently being placed by handle_trading_signals
                if getattr(state_manager, "initial_entry_in_progress", False):
                    current_time = time.time()

                    # Initialize timeout tracking if not already set
                    if initial_entry_in_progress_since == 0:
                        initial_entry_in_progress_since = current_time

                    # Check for timeout on initial entry flag
                    max_flag_timeout = getattr(config, 'SCALING_MAX_FLAG_TIMEOUT', 120)  # Default 2 minutes
                    if current_time - initial_entry_in_progress_since > max_flag_timeout:
                        logger.warning(
                            f"Initial entry flag has been active for over {max_flag_timeout} seconds; auto-resetting to prevent deadlock"
                        )
                        state_manager.initial_entry_in_progress = False
                        initial_entry_in_progress_since = 0
                        continue

                    # Regular throttled logging
                    if current_time - last_log_time > 5:  # Throttle logging
                        logger.debug(
                            f"Initial entry in progress from trading signals; waiting for completion before scaling. "
                            f"(Active for {int(current_time - initial_entry_in_progress_since)}s)"
                        )
                        last_log_time = current_time
                    await asyncio.sleep(1)
                    continue

                # Check if we're in a backoff period after rejections
                current_time = time.time()
                backoff_until = getattr(state_manager, "scaling_backoff_until", 0) or 0
                if current_time < backoff_until:
                    remaining = int(backoff_until - current_time)
                    if (
                            remaining % 10 == 0 or remaining <= 5
                    ) and current_time - last_log_time > 5:
                        logger.debug(
                            f"Scaling backoff active: {remaining}s remaining before next scaling attempt"
                        )
                        last_log_time = current_time

                    # If backoff is excessive, check if we should reset it based on config
                    max_backoff_seconds = getattr(config, 'SCALING_MAX_BACKOFF_SECONDS', 300)  # Default 5 minutes
                    if remaining > max_backoff_seconds:
                        logger.info(
                            f"Reducing excessive backoff from {remaining}s to {max_backoff_seconds}s based on configuration"
                        )
                        state_manager.scaling_backoff_until = current_time + max_backoff_seconds

                    await asyncio.sleep(1)
                    continue

                # Check if a scaling order is already in progress
                if getattr(state_manager, "scaling_order_active", False):
                    current_time = time.time()

                    # Initialize timeout tracking if not already set
                    if scaling_order_active_since == 0:
                        scaling_order_active_since = current_time

                    # Check for timeout on scaling_order_active flag
                    max_flag_timeout = getattr(config, 'SCALING_MAX_FLAG_TIMEOUT', 120)  # Default 2 minutes
                    if current_time - scaling_order_active_since > max_flag_timeout:
                        logger.warning(
                            f"Scaling order flag has been active for over {max_flag_timeout} seconds; auto-resetting to prevent deadlock"
                        )
                        state_manager.scaling_order_active = False
                        scaling_order_active_since = 0
                        continue

                    # Regular throttled logging
                    if current_time - last_log_time > 5:  # Throttle logging
                        logger.debug(
                            f"Scaling order is already active; waiting for current scaling order to complete. "
                            f"(Active for {int(current_time - scaling_order_active_since)}s)"
                        )
                        last_log_time = current_time
                    await asyncio.sleep(1)
                    continue

                # Only attempt scaling when there is an open position
                if state_manager.current_position == "none":
                    # Reset tracking variables when no position is open
                    if (
                            initial_entry_done
                    ):  # Only log this once when a position is closed
                        logger.info(
                            "Position closed - resetting scaling state for next position"
                        )
                        initial_entry_done = False
                    current_position_size = Decimal("0")
                    previous_position_size = Decimal("0")
                    max_position_size = Decimal("0")
                    debug_logged = False
                    consecutive_rejections = 0
                    state_manager.scaling_backoff_until = 0
                    order_just_completed = False
                    await asyncio.sleep(1)
                    continue

                # Get current position size and max allowed size for logging
                try:
                    # Get the exact position size from Alpaca for consistency
                    loop = asyncio.get_running_loop()
                    api_position = None

                    try:
                        api_position = await loop.run_in_executor(
                            None,
                            lambda: trading_client.get_open_position(config.SYMBOL),
                        )
                    except Exception as e:
                        if "position does not exist" in str(e).lower():
                            if current_time - last_log_time > 10:  # Throttle this log
                                logger.debug(
                                    f"No position found in Alpaca - still establishing position"
                                )
                                last_log_time = current_time
                        else:
                            if current_time - last_log_time > 10:  # Throttle this log
                                logger.debug(f"No Alpaca position found: {e}")
                                last_log_time = current_time

                    max_allowed = await get_desired_quantity()
                    # Get current position size
                    if api_position is not None:
                        # Use Alpaca's position data (most reliable source)
                        current_position_qty = abs(
                            safe_decimal_conversion(api_position.qty)
                        )
                    elif state_manager.current_position in state_manager.positions:
                        # Fallback to local state
                        current_position_qty = abs(
                            safe_decimal_conversion(
                                state_manager.positions[state_manager.current_position][
                                    "qty"
                                ]
                            )
                        )
                    else:
                        # Default to 0 if no position data
                        current_position_qty = Decimal("0")

                    # Debug current scaling state periodically
                    if (
                            not debug_logged
                            or current_position_qty != current_position_size
                    ):
                        debug_logged = True
                        current_time = time.time()
                        if (
                                current_time - last_log_time > 5
                        ):  # Throttle to prevent flooding
                            logger.debug(
                                f"Scaling status: Position {state_manager.current_position} is {current_position_qty} out of {max_allowed} shares "
                                + f"(SCALING_ENABLED={config.SCALING_ENABLED}, TRIGGER_TYPE={config.SCALING_TRIGGER_TYPE}, "
                                + f"AMOUNT={config.SCALING_AMOUNT}, TRIGGER_CENTS={config.SCALING_TRIGGER_CENTS})"
                            )
                            last_log_time = current_time

                    # Detect if position size has changed (order filled)
                    if current_position_qty > previous_position_size:
                        order_just_completed = True
                        logger.info(
                            f"Position size increased from {previous_position_size} to {current_position_qty} shares - order filled"
                        )
                    previous_position_size = current_position_qty

                    # Log initial position status if this is the first time we're seeing it
                    if (
                            not initial_entry_done
                            or current_position_qty != current_position_size
                            or max_allowed != max_position_size
                    ):
                        if not initial_entry_done:
                            logger.info(
                                f"Initial position established: {current_position_qty} out of {max_allowed} shares "
                                + f"({float(current_position_qty / max_allowed * 100):.1f}% of target)"
                            )
                            initial_entry_done = True
                            order_just_completed = (
                                True  # Treat initial entry as a completed order
                            )
                        elif current_position_qty != current_position_size:
                            # Log position size change (could be from partial fills or other orders)
                            logger.info(
                                f"Position size changed: Now {current_position_qty} out of {max_allowed} shares "
                                + f"({float(current_position_qty / max_allowed * 100):.1f}% of target)"
                            )

                        # Update our tracking variables
                        current_position_size = current_position_qty
                        max_position_size = max_allowed

                        # If we're at max size, log completion
                        if current_position_qty >= max_allowed:
                            logger.info(
                                f"Scaling complete: Full position of {max_allowed} shares reached (100% of target)"
                            )
                            # Set a 60-second backoff since we're at max size
                            state_manager.scaling_backoff_until = current_time + 60
                            logger.debug(
                                f"Scaling at max size, pausing scaling attempts for 60 seconds."
                            )
                            await asyncio.sleep(1)
                            continue
                except Exception as e:
                    logger.error(f"Error tracking position sizes: {e}")
                    await asyncio.sleep(1)
                    continue

                # If this is a new position but we don't have a last_scaling_price yet,
                # set it from entry records or get the current price
                if last_scaling_price is None:
                    # Try to get entry price from entry records
                    if state_manager.entry_records:
                        last_scaling_price = state_manager.entry_records[0]["price"]
                        logger.debug(
                            f"Initialized last_scaling_price to {last_scaling_price} from entry record"
                        )
                    else:
                        # Try to get entry price from Alpaca position
                        try:
                            loop = asyncio.get_running_loop()
                            api_position = await loop.run_in_executor(
                                None,
                                lambda: trading_client.get_open_position(config.SYMBOL),
                            )
                            if api_position is not None:
                                last_scaling_price = float(api_position.avg_entry_price)
                                logger.debug(
                                    f"Initialized last_scaling_price to {last_scaling_price} from Alpaca position entry price"
                                )
                            else:
                                # Get current price as fallback
                                current_price = await get_current_price(config.SYMBOL)
                                if current_price is not None:
                                    last_scaling_price = current_price
                                    logger.debug(
                                        f"Initialized last_scaling_price to {last_scaling_price} from current price (fallback)"
                                    )
                                else:
                                    await asyncio.sleep(1)
                                    continue
                        except Exception as e:
                            if "position does not exist" in str(e).lower():
                                logger.debug(
                                    "Position not yet established in Alpaca for price initialization"
                                )
                            else:
                                logger.error(
                                    f"Error getting Alpaca position entry price: {e}"
                                )
                            # Get current price as fallback
                            current_price = await get_current_price(config.SYMBOL)
                            if current_price is not None:
                                last_scaling_price = current_price
                                logger.debug(
                                    f"Initialized last_scaling_price to {last_scaling_price} from current price (fallback after error)"
                                )
                            else:
                                await asyncio.sleep(1)
                                continue

                # Get scaling trigger type and normalize it to fix case sensitivity issues
                trigger_type = str(config.SCALING_TRIGGER_TYPE).strip().lower()
                scaling_triggered = False

                # Handle different scaling trigger types with throttling
                if trigger_type == "sequential":
                    if order_just_completed:
                        # Check if we need to place another scaling order
                        if current_position_qty < max_allowed:
                            logger.info(
                                f"Sequential scaling triggered: Previous order completed, immediately placing next scaling order. "
                                + f"Position now {current_position_qty}/{max_allowed} shares ({float(current_position_qty / max_allowed * 100):.1f}% of target)"
                            )
                            scaling_triggered = True
                            # Reset the flag to avoid repeated triggers
                            order_just_completed = False
                        else:
                            logger.info(
                                f"Position complete ({current_position_qty}/{max_allowed} shares), no more scaling needed"
                            )
                            order_just_completed = False
                    else:
                        # Log that we're waiting for the previous order to be filled - but throttle this message
                        current_time = time.time()
                        if (
                                current_time - last_log_time > 15
                        ):  # Only log every 15 seconds
                            logger.debug(
                                f"Sequential scaling: Waiting for order to be filled. "
                                + f"Position {current_position_qty}/{max_allowed} shares ({float(current_position_qty / max_allowed * 100):.1f}% complete)"
                            )
                            last_log_time = current_time
                        # For sequential mode, we need to check more frequently but still avoid tight loops
                        await asyncio.sleep(0.5)
                        continue
                elif trigger_type == "price":
                    # Only check price if we haven't checked recently to avoid API rate limits
                    if (
                            current_time - last_scaling_attempt >= 5
                    ):  # Check price at most every 5 seconds
                        current_price = await get_current_price(config.SYMBOL)
                        if current_price is None:
                            await asyncio.sleep(1)
                            continue

                        # Detailed logging of price comparison for debugging - with throttling
                        if state_manager.current_position == "long":
                            trigger_price = (
                                    safe_decimal_conversion(last_scaling_price)
                                    + config.SCALING_TRIGGER_CENTS
                            )
                            # Only log price checks occasionally to avoid flooding
                            if (
                                    current_time - last_log_time > 10
                            ):  # Log at most every 10 seconds
                                logger.debug(
                                    f"Price scaling check (LONG): Current={current_price}, Last scale={last_scaling_price}, "
                                    + f"Trigger threshold={trigger_price}, Diff={(safe_decimal_conversion(current_price) - trigger_price):.4f}"
                                )
                                last_log_time = current_time

                            if safe_decimal_conversion(current_price) >= trigger_price:
                                scaling_triggered = True
                                logger.info(
                                    f"Price-based scaling triggered: Current price ${current_price} exceeds threshold "
                                    + f"(last scale price ${last_scaling_price} + ${float(config.SCALING_TRIGGER_CENTS)} cents)"
                                )
                        elif state_manager.current_position == "short":
                            trigger_price = (
                                    safe_decimal_conversion(last_scaling_price)
                                    - config.SCALING_TRIGGER_CENTS
                            )
                            # Only log price checks occasionally to avoid flooding
                            if (
                                    current_time - last_log_time > 10
                            ):  # Log at most every 10 seconds
                                logger.debug(
                                    f"Price scaling check (SHORT): Current={current_price}, Last scale={last_scaling_price}, "
                                    + f"Trigger threshold={trigger_price}, Diff={(trigger_price - safe_decimal_conversion(current_price)):.4f}"
                                )
                                last_log_time = current_time

                            if safe_decimal_conversion(current_price) <= trigger_price:
                                scaling_triggered = True
                                logger.info(
                                    f"Price-based scaling triggered: Current price ${current_price} below threshold "
                                    + f"(last scale price ${last_scaling_price} - ${float(config.SCALING_TRIGGER_CENTS)} cents)"
                                )
                        # Update the last attempt time
                        last_scaling_attempt = current_time
                    await asyncio.sleep(1)  # Always sleep to prevent tight loops
                elif trigger_type == "time":
                    # Time-based scaling is controlled by the rate limiter and timestamps
                    if (
                            current_time - last_scaling_attempt
                            < config.SCALING_INTERVAL_SECONDS
                    ):
                        # Only log this occasionally to avoid flood
                        if (
                                int(current_time) % 30 == 0
                                and current_time - last_log_time > 15
                        ):
                            seconds_remaining = config.SCALING_INTERVAL_SECONDS - (
                                    current_time - last_scaling_attempt
                            )
                            logger.debug(
                                f"Time scaling: waiting {int(seconds_remaining)}s until next scaling attempt"
                            )
                            last_log_time = current_time
                        await asyncio.sleep(1)
                        continue
                    scaling_triggered = True
                    logger.info(
                        f"Time-based scaling triggered after {config.SCALING_INTERVAL_SECONDS} seconds"
                    )
                elif trigger_type == "bar":
                    # Only check for new bars occasionally
                    if (
                            current_time - last_scaling_attempt >= 5
                    ):  # Check at most every 5 seconds
                        if aggregated_data is not None and not aggregated_data.empty:
                            scaling_triggered = True
                            logger.info("Bar-based scaling triggered on new bar data")
                        # Update the last attempt time
                        last_scaling_attempt = current_time
                    # Sleep to avoid tight loop
                    await asyncio.sleep(config.CHECK_INTERVAL)
                else:
                    scaling_triggered = False
                    # Only log warning about unknown trigger type once per minute
                    if (
                            int(current_time) % 60 == 0
                            and current_time - last_log_time > 30
                    ):
                        logger.warning(f"Unknown scaling trigger type: {trigger_type}")
                        last_log_time = current_time
                    # Sleep to avoid tight loop
                    await asyncio.sleep(1)

                # Reset debug logging flag every 30 seconds (but keep the flag)
                if int(current_time) % 30 == 0:
                    debug_logged = False

                # Only process the order if scaling is triggered
                if not scaling_triggered:
                    await asyncio.sleep(1)
                    continue

                # Update last scaling attempt timestamp regardless of success
                last_scaling_attempt = time.time()

                # Check the current position size vs the maximum allowed
                current_position_qty = Decimal("0")
                if api_position is not None:
                    current_position_qty = abs(
                        safe_decimal_conversion(api_position.qty)
                    )
                elif state_manager.current_position in state_manager.positions:
                    current_position_qty = abs(
                        safe_decimal_conversion(
                            state_manager.positions[state_manager.current_position][
                                "qty"
                            ]
                        )
                    )
                try:
                    max_allowed = await get_desired_quantity()
                except Exception as e:
                    logger.error(f"Error getting desired quantity: {e}")
                    max_allowed = Decimal("0")

                remaining_allowed = max_allowed - current_position_qty
                if remaining_allowed <= 0:
                    logger.info(
                        f"Scaling complete: Full position of {max_allowed} shares reached (100% of target)"
                    )
                    # Set a 60-second backoff since we're at max size
                    state_manager.scaling_backoff_until = current_time + 60
                    logger.debug(
                        f"Scaling at max size, pausing scaling attempts for 60 seconds."
                    )
                    await asyncio.sleep(1)
                    continue

                # Determine the order size according to scaling method
                # Get minimum order size from config (default to 1)
                min_order_size = safe_decimal_conversion(getattr(config, 'SCALING_MIN_ORDER_SIZE', 1))

                if config.SCALING_SIZE_METHOD.lower() == "fixed":
                    # Always use fixed SCALING_AMOUNT for all orders
                    scaling_amount = safe_decimal_conversion(config.SCALING_AMOUNT)

                    # Validate the scaling amount is reasonable
                    if scaling_amount <= 0 or scaling_amount > 1000000:  # Sanity check for extreme values
                        logger.warning(
                            f"Potentially invalid SCALING_AMOUNT: {scaling_amount}. Using default 100 shares.")
                        scaling_amount = Decimal("100")

                    # Only adjust if remaining is less than scaling amount
                    if remaining_allowed < scaling_amount:
                        # This is truly the final order to reach target
                        order_size = remaining_allowed
                        logger.info(
                            f"Placing final scaling order of {order_size} shares (adjusted to exactly reach target)"
                        )
                    else:
                        # Regular scaling order with fixed size
                        order_size = scaling_amount
                        logger.info(
                            f"Placing fixed scaling order of {order_size} shares (using configured SCALING_AMOUNT)"
                        )
                elif config.SCALING_SIZE_METHOD.lower() == "percentage":
                    # Validate percentage is reasonable
                    scaling_percentage = safe_decimal_conversion(config.SCALING_PERCENTAGE)
                    if scaling_percentage <= 0 or scaling_percentage > 100:  # Sanity check
                        logger.warning(f"Invalid SCALING_PERCENTAGE: {scaling_percentage}. Using default 10%.")
                        scaling_percentage = Decimal("10")

                    order_size = (
                            max_allowed
                            * scaling_percentage
                            / Decimal("100")
                    ).quantize(Decimal("1"), rounding=ROUND_DOWN)

                    # Adjust order size if it would exceed max allowed
                    if order_size > remaining_allowed:
                        order_size = remaining_allowed
                        logger.info(
                            f"Adjusting final percentage scaling order to {order_size} shares to reach target"
                        )
                else:
                    order_size = Decimal("0")
                    logger.warning(
                        f"Unknown scaling method: {config.SCALING_SIZE_METHOD}. Using fixed amount of 100 shares."
                    )
                    order_size = Decimal("100")

                # Safety check to ensure we don't exceed max allowed quantity
                if order_size > remaining_allowed:
                    logger.info(
                        f"Capping scaling order from {order_size} to {remaining_allowed} shares to avoid exceeding target"
                    )
                    order_size = remaining_allowed

                # Ensure order size is at least the minimum configured size
                if order_size < min_order_size:
                    if remaining_allowed >= min_order_size:
                        logger.info(
                            f"Increasing scaling order from {order_size} to minimum {min_order_size} shares"
                        )
                        order_size = min_order_size
                    else:
                        # Can't meet minimum, use whatever is remaining
                        logger.info(
                            f"Using remaining {remaining_allowed} shares for final order (below minimum {min_order_size})"
                        )
                        order_size = remaining_allowed

                if order_size <= 0:
                    logger.warning(
                        f"Invalid scaling order size: {order_size}. Skipping this scaling event."
                    )
                    await asyncio.sleep(1)
                    continue

                # Ensure we're always dealing with whole share amounts using proper rounding
                order_size = order_size.quantize(Decimal("1"), rounding=ROUND_DOWN)

                # Calculate what position size will be after this order (for logging)
                next_position_size = current_position_qty + order_size
                next_position_pct = (next_position_size / max_allowed * 100).quantize(
                    Decimal("0.1")
                )

                # Check if this will be the final order to complete the position
                is_final_order = next_position_size >= max_allowed

                # Check buying power before placing a scaling order.
                try:
                    loop = asyncio.get_running_loop()
                    account_info = await loop.run_in_executor(
                        None, lambda: trading_client.get_account()
                    )
                    buying_power = safe_decimal_conversion(account_info.buying_power)
                except Exception as e:
                    logger.error(f"Error fetching buying power: {e}")
                    await asyncio.sleep(1)
                    continue

                current_price = await get_current_price(config.SYMBOL)
                if current_price is None:
                    await asyncio.sleep(1)
                    continue

                estimated_cost = order_size * safe_decimal_conversion(current_price)
                if buying_power < estimated_cost:
                    adjusted_order_size = (
                            buying_power / safe_decimal_conversion(current_price)
                    ).quantize(Decimal("1"), rounding=ROUND_DOWN)
                    if adjusted_order_size < order_size:
                        logger.info(
                            f"Adjusting scaling order size from {order_size} to {adjusted_order_size} due to buying power constraints."
                        )
                        order_size = adjusted_order_size
                        # Recalculate position metrics with adjusted size
                        next_position_size = current_position_qty + order_size
                        next_position_pct = (
                                next_position_size / max_allowed * 100
                        ).quantize(Decimal("0.1"))
                        is_final_order = next_position_size >= max_allowed

                    if order_size <= 0:
                        logger.warning("Insufficient buying power for scaling order.")
                        await asyncio.sleep(1)
                        continue

                # Make sure we only have one scaling attempt at a time
                state_manager.scaling_order_active = True
                try:
                    attempt_start_time = time.time()
                    direction = (
                        "buy"
                        if state_manager.current_position == "long"
                        else (
                            "sell"
                            if state_manager.current_position == "short"
                            else None
                        )
                    )
                    if direction is None:
                        logger.warning(
                            "Cannot determine order direction, skipping scaling"
                        )
                        continue

                    # Improved scaling log message
                    if is_final_order:
                        logger.info(
                            f"Placing final scaling order for {order_size} shares in {direction.upper()} direction "
                            + f"(will reach {next_position_size} out of {max_allowed} shares, 100% of target)"
                        )
                    else:
                        logger.info(
                            f"Scaling in: Placing order for {order_size} shares in {direction.upper()} direction "
                            + f"(will reach {next_position_size} out of {max_allowed} shares, {float(next_position_pct)}% of target)"
                        )

                    # Place a single order with retries handled by place_order
                    # Flag this as a scaling order to ensure consistent size
                    scaling_order_placed = await place_order(
                        config.SYMBOL, order_size, direction,
                        is_scaling_order=True  # Mark this as a scaling order for consistent sizing
                    )

                    if not scaling_order_placed:
                        logger.error("Scaling order failed. Implementing backoff.")
                        # Track consecutive rejections and implement more moderate backoff
                        consecutive_rejections += 1

                        # Get retry interval from config (default to 10 seconds)
                        retry_interval = getattr(config, 'SCALING_RETRY_INTERVAL', 10)

                        # Calculate backoff with linear growth instead of exponential
                        # This is more moderate and recovers faster from temporary issues
                        backoff_seconds = min(
                            retry_interval * consecutive_rejections,
                            getattr(config, 'SCALING_MAX_BACKOFF_SECONDS', 300)  # Default max 5 minutes
                        )

                        state_manager.scaling_backoff_until = current_time + backoff_seconds
                        logger.warning(
                            f"Scaling rejected (attempt {consecutive_rejections}). Using linear backoff strategy: {backoff_seconds} seconds until next attempt."
                        )
                    else:
                        # After successful order placement
                        consecutive_rejections = (
                            0  # Reset consecutive rejections counter
                        )

                        # Update last_scaling_price
                        if trigger_type == "sequential":
                            logger.info(
                                f"Sequential scaling: Order placed successfully, waiting for fill..."
                            )
                            order_just_completed = False

                        # Update last_scaling_price based on price data or entry records if available
                        if state_manager.entry_records:
                            # Try to get the most recent entry
                            last_entry = state_manager.entry_records[-1]
                            if last_entry and "price" in last_entry:
                                last_scaling_price = last_entry["price"]
                                logger.info(
                                    f"Updated last_scaling_price to {last_scaling_price} from latest entry record"
                                )
                            else:
                                last_scaling_price = current_price
                                logger.info(
                                    f"Updated last_scaling_price to {last_scaling_price} from current price (no entry record price)"
                                )
                        else:
                            last_scaling_price = current_price
                            logger.info(
                                f"Updated last_scaling_price to {last_scaling_price} from current price (no entry records)"
                            )

                        # For sequential mode, add a short cooldown to avoid immediate retries
                        if trigger_type == "sequential":
                            state_manager.scaling_backoff_until = time.time() + 3
                            logger.debug(
                                "Added brief cooldown (3s) after sequential scaling order placement"
                            )

                        # Update position size after order (for next scaling verification)
                        if state_manager.current_position in state_manager.positions:
                            updated_position_qty = abs(
                                safe_decimal_conversion(
                                    state_manager.positions[
                                        state_manager.current_position
                                    ]["qty"]
                                )
                            )
                            current_position_size = updated_position_qty

                            # Log actual position size after order placed
                            actual_percent = (
                                    updated_position_qty / max_allowed * 100
                            ).quantize(Decimal("0.1"))
                            logger.info(
                                f"Scaling progress: Now at {updated_position_qty} out of {max_allowed} shares ({float(actual_percent)}% of target)"
                            )

                            # Log completion if we're at max allowed
                            if updated_position_qty >= max_allowed:
                                logger.info(
                                    f"Scaling complete: Full position of {max_allowed} shares reached (100% of target)"
                                )
                except Exception as e:
                    logger.error(f"Error in scaling order process: {e}")
                finally:
                    state_manager.scaling_order_active = False

                # Sleep after each scaling attempt to avoid tight loops
                await asyncio.sleep(1)

            except Exception as e:
                logger.error(f"Unexpected error in scaling manager: {e}")
                await asyncio.sleep(1)


async def place_order(
        symbol,
        qty,
        side,
        order_type="market",
        limit_price=None,
        is_close=False,
        custom_offset=None,
        is_scaling_order=False,
):
    """Delegates order placement to the centralized OrderExecutor."""
    global order_executor
    if order_executor is None:
        logger.error("Order executor not initialized")
        return False
    return await order_executor.place_order(
        symbol=symbol,
        qty=qty,
        side=side,
        order_type=order_type,
        limit_price=limit_price,
        is_close=is_close,
        custom_offset=custom_offset,
        is_scaling_order=is_scaling_order,
    )


# ---------------- Main Trading Signals Loop ----------------
async def handle_trading_signals():
    global initial_entry_done, trailing_stop, last_update_time, waiting_for_crossover
    global last_closed_side, in_overbought_zone, in_oversold_zone, signal_warmed_up

    # Calculate required data interval based on indicator parameters
    TIME_INTERVAL_DAYS = calculate_time_interval(
        config.TIMEFRAME, config.SLOW_LENGTH, config.MACD_LENGTH
    )

    logger.info(
        f"Bot scanning {config.TIMEFRAME_STR} bars using {config.INDICATOR_TYPE}"
    )

    while True:
        if is_shutdown_in_progress():
            logger.debug("Shutdown flag detected in trading signals; exiting loop.")
            break

        try:
            # Get market state
            market_state, _ = await get_market_state()
            extended_state, _ = await get_extended_hours_state()

            # Determine if we should be trading
            effective_state = (
                extended_state if extended_state != "closed" else market_state
            )
            if effective_state == "closed":
                logger.info("Market is closed. Waiting...")
                await asyncio.sleep(60)
                continue

            # Log current market state and indicator type for debugging
            logger.debug(f"Market state: {effective_state}, Using indicator: {config.INDICATOR_TYPE}")

            # Always use the configured indicator type, regardless of market hours
            # The bot will respect the indicator type specified in config.yaml at all times

            # Fetch data in the correct timeframe
            data = await fetch_data(
                config.SYMBOL,
                config.TIMEFRAME_STR,  # Use the formatted timeframe string for alpaca-py
                TIME_INTERVAL_DAYS,
            )

            if data is None or data.empty:
                logger.warning(f"No {config.TIMEFRAME_STR} bars available")
                await asyncio.sleep(10)
                continue

            if config.INDICATOR_TYPE.lower() == "tsi":
                required_bars = max(
                    config.TSI_SHORT, config.TSI_LONG, config.TSI_SIGNAL
                )
            elif config.INDICATOR_TYPE.lower() == "rsi":
                required_bars = max(
                    config.RSI_LENGTH,
                    config.K_PERIOD,
                    config.SLOWING_PERIOD,
                    config.D_PERIOD,
                )
            else:
                required_bars = (
                        max(config.FAST_LENGTH, config.SLOW_LENGTH) + config.MACD_LENGTH
                )
            if len(data) < required_bars:
                logger.warning(
                    "Indicator not warmed up: only %s bars available, %s required. Waiting for warm‑up.",
                    len(data),
                    required_bars,
                )
                await asyncio.sleep(10)
                continue
            else:
                if not signal_warmed_up:
                    logger.info(
                        "Indicator warmed up with %s bars. Processing signals.",
                        len(data),
                    )
                    signal_warmed_up = True
            global aggregated_data
            aggregated_data = data.copy(deep=True)
            if config.INDICATOR_TYPE.lower() == "tsi":
                data = calculate_tsi(
                    data,
                    config.TSI_SHORT,
                    config.TSI_LONG,
                    config.TSI_SIGNAL,
                    config.TSI_MA_METHOD,
                )
                if (
                        data is None
                        or "TSI" not in data.columns
                        or data["TSI"].isnull().all()
                ):
                    logger.error("TSI calculation failed or produced all null values.")
                    await asyncio.sleep(60)
                    continue
                try:
                    current_tsi = float(data["TSI"].iloc[-1])
                    current_signal = float(data["TSI_Signal"].iloc[-1])

                    if pd.isna(current_tsi) or pd.isna(current_signal):
                        logger.warning(
                            "TSI or Signal value is NaN, skipping this update"
                        )
                        await asyncio.sleep(config.CHECK_INTERVAL)
                        continue

                    territory = "long" if current_tsi > current_signal else "short"

                    logger.info("TSI: %.4f, Signal: %.4f", current_tsi, current_signal)
                    # Log TSI signal to trade_history.log
                    log_trading_signal("TSI", {"tsi": current_tsi, "signal": current_signal}, config.TSI_MA_METHOD,
                                       force_log=False)
                except IndexError as e:
                    logger.warning("IndexError in TSI values: %s", e)
                    await asyncio.sleep(60)
                    continue
            elif config.INDICATOR_TYPE.lower() == "rsi":
                data = calculate_stochrsi(
                    data,
                    config.RSI_LENGTH,
                    config.K_PERIOD,
                    config.SLOWING_PERIOD,
                    config.D_PERIOD,
                    config.RSI_AVERAGE_TYPE,
                    config.STOCHRSI_AVERAGE_TYPE,
                    config.RSI_PRICE,
                )
                if data is None or "StochRSI_K" not in data.columns:
                    logger.error("StochRSI calculation failed.")
                    await asyncio.sleep(60)
                    continue
                try:
                    global in_overbought_zone, in_oversold_zone
                    current_k = safe_decimal_conversion(data["StochRSI_K"].iloc[-1])
                    previous_k = (
                        safe_decimal_conversion(data["StochRSI_K"].iloc[-2])
                        if len(data) > 1
                        else current_k
                    )
                    current_d = safe_decimal_conversion(data["StochRSI_D"].iloc[-1])
                    previous_d = (
                        safe_decimal_conversion(data["StochRSI_D"].iloc[-2])
                        if len(data) > 1
                        else current_d
                    )
                    logger.info(
                        "StochRSI_K: %.4f, StochRSI_D: %.4f", current_k, current_d
                    )
                    # Enhanced diagnostic info for trade_history.log
                    stochrsi_log_data = {
                        "k": current_k,
                        "d": current_d
                    }

                    # Add diagnostic information to trade_history.log if enabled
                    if config.STOCHRSI_DIAGNOSTIC_LOGGING.lower() == "on":
                        # Enable enhanced diagnostics logging
                        stochrsi_log_data["diagnostics_enabled"] = True

                        # Add signal direction
                        signal_direction = "Bullish" if current_k > current_d else "Bearish"
                        stochrsi_log_data["direction"] = signal_direction
                        stochrsi_log_data["signal_direction"] = signal_direction

                        # Add overbought/oversold state
                        is_overbought = current_k > safe_decimal_conversion(config.OVER_BOUGHT)
                        is_oversold = current_k < safe_decimal_conversion(config.OVER_SOLD)
                        stochrsi_log_data["is_overbought"] = is_overbought
                        stochrsi_log_data["is_oversold"] = is_oversold

                        # Add trend information
                        previous_k = safe_decimal_conversion(data["StochRSI_K"].iloc[-2]) if len(
                            data) > 1 else current_k
                        previous_d = safe_decimal_conversion(data["StochRSI_D"].iloc[-2]) if len(
                            data) > 1 else current_d
                        k_trend = "Up" if current_k > previous_k else "Down"
                        d_trend = "Up" if current_d > previous_d else "Down"
                        stochrsi_log_data["k_trend"] = k_trend
                        stochrsi_log_data["d_trend"] = d_trend
                        # Combined trend information for logging
                        stochrsi_log_data["trend"] = f"K: {k_trend}, D: {d_trend}"

                        # Add crossover information
                        bullish_crossover = (previous_k < previous_d) and (current_k > current_d)
                        bearish_crossover = (previous_k > previous_d) and (current_k < current_d)
                        stochrsi_log_data["bullish_crossover"] = bullish_crossover
                        stochrsi_log_data["bearish_crossover"] = bearish_crossover
                        # Add crossover info in format expected by log_trading_signal
                        stochrsi_log_data["k_crossover_d"] = bullish_crossover or bearish_crossover
                        stochrsi_log_data["k_above_d"] = current_k > current_d

                        # Define oversold and overbought variables early
                        oversold = safe_decimal_conversion(config.OVER_SOLD)
                        overbought = safe_decimal_conversion(config.OVER_BOUGHT)

                        # Add signal quality metrics if near crossover
                        if abs(current_k - current_d) < 5:  # Close to crossover
                            # Calculate volatility of recent K values
                            recent_k_values = data["StochRSI_K"].iloc[-5:]
                            recent_k_volatility = recent_k_values.std()
                            distance_from_extreme = min(abs(float(current_k) - float(overbought)),
                                                        abs(float(current_k) - float(oversold)))
                            stochrsi_log_data["k_volatility"] = recent_k_volatility
                            stochrsi_log_data["distance_from_extreme"] = distance_from_extreme

                            # Add quality metrics in format expected by log_trading_signal
                            # Breakout strength - how far K is from D (normalized)
                            breakout_strength = abs(float(current_k) - float(
                                current_d)) / 5.0  # Normalized to 0-1 scale within 5 point range
                            stochrsi_log_data["breakout_strength"] = min(1.0, breakout_strength)

                            # Directional conviction - based on recent trend consistency
                            # Higher volatility means lower conviction
                            directional_conviction = 1.0 - min(1.0, float(recent_k_volatility) / 20.0)
                            stochrsi_log_data["directional_conviction"] = directional_conviction

                            # Signal consistency - inverse of distance from extreme (normalized)
                            # Closer to extreme = higher consistency
                            signal_consistency = 1.0 - min(1.0, float(distance_from_extreme) / 50.0)
                            stochrsi_log_data["signal_consistency"] = signal_consistency

                            # Volatility factor - based on K volatility (normalized)
                            stochrsi_log_data["volatility_factor"] = min(1.0, float(recent_k_volatility) / 10.0)

                    # Log StochRSI signal with enhanced diagnostic data to trade_history.log
                    # Only force log on the first signal or when values change significantly
                    log_trading_signal("StochRSI", stochrsi_log_data, force_log=False)

                    # Enhanced diagnostic logging when enabled
                    if config.STOCHRSI_DIAGNOSTIC_LOGGING.lower() == "on":
                        # 1. Signal Detection Logging
                        signal_direction = "Bullish" if current_k > current_d else "Bearish"
                        logger.debug(
                            f"[StochRSI Signal] Breakout detected: K={current_k}, D={current_d}, Direction={signal_direction}"
                        )

                        # 2. Zone Transition Notifications is handled in the existing code below

                        # 3. Detailed Crossover Analysis
                        # Define crossover conditions (used later for trading signals)
                        bullish_crossover = (previous_k < previous_d) and (current_k > current_d)
                        bearish_crossover = (previous_k > previous_d) and (current_k < current_d)
                        is_crossover = bullish_crossover or bearish_crossover

                        if is_crossover:
                            price_move = float(data["close"].iloc[-1] - data["close"].iloc[-2])
                            logger.debug(
                                f"[StochRSI Crossover] K={float(current_k):.2f}, D={float(current_d):.2f}, " +
                                f"Price movement: {price_move:.2f}, RSI: {float(data['RSI'].iloc[-1]):.2f}"
                            )

                        # 4. Statistical Information for Signal Quality
                        is_potential_signal = abs(current_k - current_d) < 5  # Close to crossover
                        if is_potential_signal:
                            # Calculate volatility (standard deviation) of recent K values
                            recent_k_values = data["StochRSI_K"].iloc[-5:]
                            recent_k_volatility = recent_k_values.std()
                            distance_from_extreme = min(abs(float(current_k) - float(overbought)),
                                                        abs(float(current_k) - float(oversold)))
                            logger.debug(
                                f"[StochRSI Quality] Signal quality metrics: K volatility={recent_k_volatility:.2f}, " +
                                f"Distance from extreme zones={distance_from_extreme:.2f}"
                            )

                        # 5. Condition State Tracking
                        current_in_overbought = current_k > overbought
                        current_in_oversold = current_k < oversold
                        k_trend = "Up" if current_k > previous_k else "Down"
                        d_trend = "Up" if current_d > previous_d else "Down"
                        logger.debug(
                            f"[StochRSI State] Conditions: In Overbought={current_in_overbought}, " +
                            f"In Oversold={current_in_oversold}, K trend={k_trend}, D trend={d_trend}"
                        )

                        # 6. Divergence Detection
                        # Check several bars back to detect divergence patterns
                        if len(data) >= 5:  # Need at least 5 bars of data
                            # Check for bullish divergence (price making lower lows while StochRSI makes higher lows)
                            price_downtrend = data["close"].iloc[-3] > data["close"].iloc[-2] > data["close"].iloc[-1]
                            k_uptrend = data["StochRSI_K"].iloc[-3] < data["StochRSI_K"].iloc[-2] < \
                                        data["StochRSI_K"].iloc[-1]

                            if price_downtrend and k_uptrend and current_k < 30:  # Bullish divergence in lower range
                                logger.info(
                                    f"[StochRSI Divergence] Potential bullish divergence detected (Price: {data['close'].iloc[-3]:.2f}→{data['close'].iloc[-2]:.2f}→{data['close'].iloc[-1]:.2f}, " +
                                    f"StochRSI K: {data['StochRSI_K'].iloc[-3]:.2f}→{data['StochRSI_K'].iloc[-2]:.2f}→{data['StochRSI_K'].iloc[-1]:.2f})"
                                )

                            # Check for bearish divergence (price making higher highs while StochRSI makes lower highs)
                            price_uptrend = data["close"].iloc[-3] < data["close"].iloc[-2] < data["close"].iloc[-1]
                            k_downtrend = data["StochRSI_K"].iloc[-3] > data["StochRSI_K"].iloc[-2] > \
                                          data["StochRSI_K"].iloc[-1]

                            if price_uptrend and k_downtrend and current_k > 70:  # Bearish divergence in upper range
                                logger.info(
                                    f"[StochRSI Divergence] Potential bearish divergence detected (Price: {data['close'].iloc[-3]:.2f}→{data['close'].iloc[-2]:.2f}→{data['close'].iloc[-1]:.2f}, " +
                                    f"StochRSI K: {data['StochRSI_K'].iloc[-3]:.2f}→{data['StochRSI_K'].iloc[-2]:.2f}→{data['StochRSI_K'].iloc[-1]:.2f})"
                                )

                    if current_k > overbought and not in_overbought_zone:
                        in_overbought_zone = True
                        logger.info(
                            "StochRSI_K %.2f entered overbought zone (> %s).",
                            current_k,
                            overbought,
                        )
                    elif current_k <= overbought and in_overbought_zone:
                        in_overbought_zone = False
                        logger.info(
                            "StochRSI_K %.2f left overbought zone (<= %s).",
                            current_k,
                            overbought,
                        )
                    if current_k < oversold and not in_oversold_zone:
                        in_oversold_zone = True
                        logger.info(
                            "StochRSI_K %.2f entered oversold zone (< %s).",
                            current_k,
                            oversold,
                        )
                    elif current_k >= oversold and in_oversold_zone:
                        in_oversold_zone = False
                        logger.info(
                            "StochRSI_K %.2f left oversold zone (>= %s).",
                            current_k,
                            oversold,
                        )
                    # bullish_crossover and bearish_crossover are already defined in the diagnostic logging section above
                    if config.STOCHRSI_TRADE_STYLE.lower() == "crossover":
                        if bullish_crossover:
                            logger.info(
                                "Bullish crossover detected (crossover mode); going LONG immediately."
                            )
                            if state_manager.current_position == "short":
                                state_manager.pending_reversal = True
                                await close_position(config.SYMBOL, "short")
                                remaining = await calculate_remaining_entry_qty("buy")
                                if remaining > 0:
                                    try:
                                        # Set flag before placing order
                                        state_manager.initial_entry_in_progress = True
                                        # Log the initial position entry to trade_history.log
                                        log_position_change("none", "long")
                                        await place_order(
                                            config.SYMBOL, remaining, "buy"
                                        )
                                    finally:
                                        # Reset flag after order attempt (whether successful or not)
                                        state_manager.initial_entry_in_progress = False
                            elif state_manager.current_position == "none":
                                remaining = await calculate_remaining_entry_qty("buy")
                                if remaining > 0:
                                    try:
                                        # Set flag before placing order
                                        state_manager.initial_entry_in_progress = True
                                        # Log the initial position entry to trade_history.log
                                        log_position_change("none", "long")
                                        await place_order(
                                            config.SYMBOL, remaining, "buy"
                                        )
                                    finally:
                                        # Reset flag after order attempt (whether successful or not)
                                        state_manager.initial_entry_in_progress = False
                            else:
                                logger.info("Already LONG; no action.")
                        elif bearish_crossover:
                            logger.info(
                                "Bearish crossover detected (crossover mode); going SHORT immediately."
                            )
                            if state_manager.current_position == "long":
                                state_manager.pending_reversal = True
                                await close_position(config.SYMBOL, "long")
                                remaining = await calculate_remaining_entry_qty("sell")
                                if remaining > 0:
                                    try:
                                        # Set flag before placing order
                                        state_manager.initial_entry_in_progress = True
                                        # Log the initial position entry to trade_history.log
                                        log_position_change("none", "short")
                                        await place_order(
                                            config.SYMBOL, remaining, "sell"
                                        )
                                    finally:
                                        # Reset flag after order attempt (whether successful or not)
                                        state_manager.initial_entry_in_progress = False
                            elif state_manager.current_position == "none":
                                remaining = await calculate_remaining_entry_qty("sell")
                                if remaining > 0:
                                    try:
                                        # Set flag before placing order
                                        state_manager.initial_entry_in_progress = True
                                        # Log the initial position entry to trade_history.log
                                        log_position_change("none", "short")
                                        await place_order(
                                            config.SYMBOL, remaining, "sell"
                                        )
                                    finally:
                                        # Reset flag after order attempt (whether successful or not)
                                        state_manager.initial_entry_in_progress = False
                            else:
                                logger.info("Already SHORT; no action.")
                        else:
                            logger.info(
                                "No immediate StochRSI trade signal this bar (crossover mode)."
                            )
                        territory = (
                            state_manager.current_position
                            if state_manager.current_position != "none"
                            else ("long" if current_k < Decimal("50") else "short")
                        )
                    else:
                        if bullish_crossover and current_k < oversold:
                            logger.info(
                                "Bullish crossover while oversold detected (conventional mode); going LONG immediately."
                            )
                            if state_manager.current_position == "short":
                                state_manager.pending_reversal = True
                                await close_position(config.SYMBOL, "short")
                                remaining = await calculate_remaining_entry_qty("buy")
                                if remaining > 0:
                                    try:
                                        # Set flag before placing order
                                        state_manager.initial_entry_in_progress = True
                                        # Log the initial position entry to trade_history.log
                                        log_position_change("none", "long")
                                        await place_order(
                                            config.SYMBOL, remaining, "buy"
                                        )
                                    finally:
                                        # Reset flag after order attempt (whether successful or not)
                                        state_manager.initial_entry_in_progress = False
                            elif state_manager.current_position == "none":
                                remaining = await calculate_remaining_entry_qty("buy")
                                if remaining > 0:
                                    try:
                                        # Set flag before placing order
                                        state_manager.initial_entry_in_progress = True
                                        # Log the initial position entry to trade_history.log
                                        log_position_change("none", "long")
                                        await place_order(
                                            config.SYMBOL, remaining, "buy"
                                        )
                                    finally:
                                        # Reset flag after order attempt (whether successful or not)
                                        state_manager.initial_entry_in_progress = False
                            else:
                                logger.info("Already LONG; no action.")
                        elif bearish_crossover and current_k > overbought:
                            logger.info(
                                "Bearish crossover while overbought detected (conventional mode); going SHORT immediately."
                            )
                            if state_manager.current_position == "long":
                                state_manager.pending_reversal = True
                                await close_position(config.SYMBOL, "long")
                                remaining = await calculate_remaining_entry_qty("sell")
                                if remaining > 0:
                                    try:
                                        # Set flag before placing order
                                        state_manager.initial_entry_in_progress = True
                                        # Log the initial position entry to trade_history.log
                                        log_position_change("none", "short")
                                        await place_order(
                                            config.SYMBOL, remaining, "sell"
                                        )
                                    finally:
                                        # Reset flag after order attempt (whether successful or not)
                                        state_manager.initial_entry_in_progress = False
                            elif state_manager.current_position == "none":
                                remaining = await calculate_remaining_entry_qty("sell")
                                if remaining > 0:
                                    try:
                                        # Set flag before placing order
                                        state_manager.initial_entry_in_progress = True
                                        # Log the initial position entry to trade_history.log
                                        log_position_change("none", "short")
                                        await place_order(
                                            config.SYMBOL, remaining, "sell"
                                        )
                                    finally:
                                        # Reset flag after order attempt (whether successful or not)
                                        state_manager.initial_entry_in_progress = False
                            else:
                                logger.info("Already SHORT; no action.")
                        else:
                            logger.info(
                                "No immediate StochRSI trade signal this bar (conventional mode)."
                            )
                        territory = (
                            state_manager.current_position
                            if state_manager.current_position != "none"
                            else ("long" if current_k < Decimal("50") else "short")
                        )
                except IndexError as e:
                    logger.warning("IndexError in StochRSI values: %s", e)
                    await asyncio.sleep(60)
                    continue
            else:
                data = calculate_macd(
                    data,
                    config.FAST_LENGTH,
                    config.SLOW_LENGTH,
                    config.MACD_LENGTH,
                    config.MACD_AVERAGE_TYPE,
                )
                if (
                        data is None
                        or "MACD" not in data.columns
                        or "Signal" not in data.columns
                ):
                    logger.error("MACD calculation failed.")
                    await asyncio.sleep(60)
                    continue
                try:
                    value_current = safe_decimal_conversion(str(data["MACD"].iloc[-1]))
                    avg_current = safe_decimal_conversion(str(data["Signal"].iloc[-1]))
                    territory = determine_macd_territory(value_current, avg_current)
                    histogram = value_current - avg_current
                    logger.info(
                        "MACD: %.7f, Signal: %.7f",
                        float(value_current),
                        float(avg_current),
                    )

                    # Check if enhanced MACD diagnostics are enabled
                    macd_diagnostics_enabled = getattr(config, "MACD_DIAGNOSTIC_LOGGING", "off").lower() == "on"

                    # Build the signal values dictionary with or without diagnostics
                    signal_values = {"macd": value_current, "signal": avg_current}

                    if macd_diagnostics_enabled:
                        # Get previous values for trend and crossover detection
                        try:
                            prev_macd = safe_decimal_conversion(str(data["MACD"].iloc[-2]))
                            prev_signal = safe_decimal_conversion(str(data["Signal"].iloc[-2]))
                            prev_histogram = prev_macd - prev_signal
                            prev_territory = determine_macd_territory(prev_macd, prev_signal)

                            # Detect trend direction
                            macd_trend = "rising" if value_current > prev_macd else "falling"
                            signal_trend = "rising" if avg_current > prev_signal else "falling"
                            histogram_trend = "rising" if histogram > prev_histogram else "falling"

                            # Detect crossovers
                            signal_crossover = "none"
                            if prev_macd < prev_signal and value_current > avg_current:
                                signal_crossover = "bullish"
                            elif prev_macd > prev_signal and value_current < avg_current:
                                signal_crossover = "bearish"

                            # Detect zero-line crossovers
                            zero_crossover = "none"
                            if prev_macd < Decimal("0") and value_current > Decimal("0"):
                                zero_crossover = "bullish"
                            elif prev_macd > Decimal("0") and value_current < Decimal("0"):
                                zero_crossover = "bearish"

                            # Calculate quality metrics
                            signal_strength = abs(float(histogram))
                            momentum = abs(float(value_current - prev_macd))
                            consistency = 1 if macd_trend == signal_trend else 0

                            # Determine zero-line status
                            zero_line_status = "above" if value_current > Decimal("0") else "below"

                            # Build enhanced diagnostics dictionary
                            signal_values.update({
                                "diagnostics_enabled": True,
                                "direction": territory,
                                "zero_line": zero_line_status,
                                "macd_trend": macd_trend,
                                "signal_trend": signal_trend,
                                "histogram_trend": histogram_trend,
                                "signal_crossover": signal_crossover,
                                "zero_crossover": zero_crossover,
                                "histogram": float(histogram),
                                "signal_strength": signal_strength,
                                "momentum": momentum,
                                "consistency": consistency
                            })
                        except (IndexError, KeyError) as e:
                            # Not enough data points for enhanced diagnostics yet
                            logger.debug(f"Not enough data for enhanced MACD diagnostics: {e}")
                            signal_values.update({"diagnostics_enabled": False})

                    # Log MACD signal to trade_history.log
                    log_trading_signal("MACD", signal_values, config.MACD_AVERAGE_TYPE, force_log=False)
                except IndexError as e:
                    logger.warning("IndexError in MACD values: %s", e)
                    await asyncio.sleep(60)
                    continue
            cur_price = await get_current_price(config.SYMBOL)
            if cur_price is None:
                logger.warning("Current price unavailable.")
                await asyncio.sleep(60)
                continue
            if time.time() - last_update_time >= 30:
                aggregated_log(
                    logger,
                    logging.INFO,
                    "price_update",
                    "Price: $%.2f, Indicator territory: %s" % (cur_price, territory),
                    min_interval=30,
                )
                last_update_time = time.time()
            summary_msg, _ = await prepare_pnl_and_trade_history(cur_price)
            if waiting_for_crossover:
                if territory == last_closed_side:
                    logger.info(
                        "Waiting for crossover; still in same territory as last closed position."
                    )
                else:
                    waiting_for_crossover = False
                    logger.info(
                        "Crossover detected: Switching from %s to %s; entering new position.",
                        last_closed_side,
                        territory,
                    )
                    # Get the last realized PnL info from state manager if available
                    realized_pnl = getattr(state_manager, 'last_realized_pnl', None)
                    capture_pct = getattr(state_manager, 'last_capture_pct', None)

                    # Log position change to trade_history.log with PnL information
                    log_position_change(last_closed_side, territory,
                                        realized_pnl=realized_pnl, capture_pct=capture_pct)

                    if territory == "long":
                        remaining = await calculate_remaining_entry_qty("buy")
                        if remaining > 0:
                            try:
                                # Set flag before placing order
                                state_manager.initial_entry_in_progress = True
                                await place_order(config.SYMBOL, remaining, "buy")
                            finally:
                                # Reset flag after order attempt (whether successful or not)
                                state_manager.initial_entry_in_progress = False
                    elif territory == "short":
                        remaining = await calculate_remaining_entry_qty("sell")
                        if remaining > 0:
                            try:
                                # Set flag before placing order
                                state_manager.initial_entry_in_progress = True
                                await place_order(config.SYMBOL, remaining, "sell")
                            finally:
                                # Reset flag after order attempt (whether successful or not)
                                state_manager.initial_entry_in_progress = False
            else:
                if territory != state_manager.current_position:
                    if state_manager.current_position != "none":
                        logger.info(
                            "Signal change: Switching from %s to %s; closing current position.",
                            state_manager.current_position,
                            territory,
                        )
                        # Close the position first to get PnL information
                        state_manager.pending_reversal = True
                        close_result, realized_pnl, capture_pct = await close_position(
                            config.SYMBOL, state_manager.current_position
                        )

                        # Log position change to trade_history.log with PnL information
                        log_position_change(state_manager.current_position, territory,
                                            realized_pnl=realized_pnl, capture_pct=capture_pct)
                        await asyncio.sleep(config.EXIT_ATTEMPT_DELAY)
                    if state_manager.current_position != territory:
                        if territory == "long":
                            remaining = await calculate_remaining_entry_qty("buy")
                            if remaining > 0:
                                try:
                                    # Set flag before placing order
                                    state_manager.initial_entry_in_progress = True
                                    await place_order(config.SYMBOL, remaining, "buy")
                                finally:
                                    # Reset flag after order attempt (whether successful or not)
                                    state_manager.initial_entry_in_progress = False
                        elif territory == "short":
                            remaining = await calculate_remaining_entry_qty("sell")
                            if remaining > 0:
                                try:
                                    # Set flag before placing order
                                    state_manager.initial_entry_in_progress = True
                                    await place_order(config.SYMBOL, remaining, "sell")
                                finally:
                                    # Reset flag after order attempt (whether successful or not)
                                    state_manager.initial_entry_in_progress = False
                else:
                    aggregated_log(
                        logger,
                        logging.DEBUG,
                        "territory_no_change",
                        "No change in territory; maintaining position.",
                        min_interval=10,
                    )

            # Track if this is the first entry (no position yet)
            is_initial_entry = state_manager.current_position == "none"

            # For initial entry, use territory-based entry
            if is_initial_entry and territory != "none":
                logger.info(f"Initial entry: Entering {territory} position based on territory")
                entry_side = "buy" if territory == "long" else "sell"
                remaining = await calculate_remaining_entry_qty(entry_side)
                if remaining > 0:
                    try:
                        state_manager.initial_entry_in_progress = True
                        log_position_change("none", territory)
                        await place_order(config.SYMBOL, remaining, entry_side)
                    finally:
                        state_manager.initial_entry_in_progress = False

            # For existing positions, check if we're in the correct territory
            elif not is_initial_entry and state_manager.current_position != territory:
                logger.warning(
                    f"Position mismatch detected! Current position: {state_manager.current_position}, "
                    f"Current territory: {territory}. Adjusting position..."
                )
                # Close the current position first
                close_result, realized_pnl, capture_pct = await close_position(
                    config.SYMBOL, state_manager.current_position
                )

                if close_result and territory != "none":
                    # Log position change
                    log_position_change(state_manager.current_position, territory,
                                        realized_pnl=realized_pnl, capture_pct=capture_pct)

                    # Enter new position in the correct territory
                    entry_side = "buy" if territory == "long" else "sell"
                    remaining = await calculate_remaining_entry_qty(entry_side)
                    if remaining > 0:
                        try:
                            state_manager.initial_entry_in_progress = True
                            await place_order(config.SYMBOL, remaining, entry_side)
                        finally:
                            state_manager.initial_entry_in_progress = False

            # Update trailing stops for open positions
            if state_manager.current_position != "none":
                await update_trailing_stop(state_manager.current_position, cur_price)
                await check_trailing_stop(state_manager.current_position, cur_price)
            await asyncio.sleep(config.CHECK_INTERVAL)
        except asyncio.TimeoutError:
            logger.debug("Timeout in handle_trading_signals; exiting loop.")
            break
        except Exception as e:
            logger.error("Unhandled exception in handle_trading_signals: %s", e)
            await asyncio.sleep(config.CHECK_INTERVAL)
    # End of trading signals loop


# BEGIN MOVED FUNCTION
# END MOVED FUNCTION


async def place_pegged_limit_order(
        symbol,
        qty,
        side,
        offset=Decimal("0.01"),
        is_close=False,
        peak_price=None,
        state_machine=None,
):
    """
    Places a pegged limit order using the unified state machine with defensive quantity adjustments.
    For exit orders, retrieves the available quantity from Alpaca and ensures the order quantity does not exceed available shares.
    If an "insufficient qty available" error is detected upon submission,
    the function reduces the order quantity by one share and resubmits the order automatically.

    """
    # Rate limiting to prevent excessive order placement loops
    order_key = f"{symbol}_{side}_{is_close}"
    current_time = time.time()
    if (
            hasattr(place_pegged_limit_order, "_last_order_time")
            and order_key in place_pegged_limit_order._last_order_time
    ):
        time_since_last = current_time - place_pegged_limit_order._last_order_time.get(
            order_key, 0
        )
        if time_since_last < 1.0:  # Minimum 1 second between identical order types
            logger.warning(
                f"Rate limiting triggered - order attempt too frequent ({time_since_last:.2f}s). Waiting."
            )
            await asyncio.sleep(1.0 - time_since_last)

    # Initialize or update rate limiter state
    if not hasattr(place_pegged_limit_order, "_last_order_time"):
        place_pegged_limit_order._last_order_time = {}
    place_pegged_limit_order._last_order_time[order_key] = time.time()

    # Track retry attempts for this specific order
    if not hasattr(place_pegged_limit_order, "_retry_counts"):
        place_pegged_limit_order._retry_counts = {}

    # Get current retry count or initialize to 0
    retry_key = (
        f"{state_machine.order_id}"
        if state_machine
        else f"{symbol}_{side}_{time.time()}"
    )
    current_retries = place_pegged_limit_order._retry_counts.get(retry_key, 0)

    # Set maximum retries to prevent infinite loops
    MAX_RETRIES = 3
    if current_retries >= MAX_RETRIES:
        logger.error(
            f"Maximum retry attempts ({MAX_RETRIES}) reached for order {retry_key}. Aborting order placement."
        )
        if state_machine:
            state_machine.error_trigger()
        return None

    # Update retry counter
    place_pegged_limit_order._retry_counts[retry_key] = current_retries + 1

    # Before submission for exit orders, log available quantity:
    if is_close:
        try:
            # Force a position sync to ensure accurate data
            await sync_positions(force=True)

            active_exits = await get_active_exit_orders(symbol, side)
            if active_exits:
                for order in active_exits:
                    logger.info(
                        "Active exit order %s detected; cancelling it.", order.id
                    )
                    await cancel_order(order.id)
                await asyncio.sleep(config.EXIT_ATTEMPT_DELAY)

            # Fetch position data with timeout and error handling
            try:
                loop = asyncio.get_running_loop()
                api_position = await asyncio.wait_for(
                    loop.run_in_executor(
                        None, lambda: trading_client.get_open_position(symbol)
                    ),
                    timeout=5.0,  # 5 second timeout for API call
                )
                if api_position is not None:
                    available_qty = abs(safe_decimal_conversion(api_position.qty))
                else:
                    available_qty = Decimal("0")
                logger.info(
                    "Available quantity from Alpaca for exit: %s", available_qty
                )
            except asyncio.TimeoutError:
                logger.error("Timeout while fetching position data from Alpaca")
                available_qty = Decimal("0")
            except Exception as e:
                if "position does not exist" in str(e).lower():
                    logger.warning(f"No API position found for {symbol}")
                else:
                    logger.warning(f"Error fetching open position during exit: {e}")
                available_qty = Decimal("0")

            # Get local state quantity for comparison
            position_side = "long" if side.lower() == "sell" else "short"
            local_qty = Decimal("0")
            if position_side in state_manager.positions:
                local_qty = abs(
                    safe_decimal_conversion(
                        state_manager.positions[position_side].get("qty", "0")
                    )
                )
                logger.debug(
                    f"Local position for {symbol}: {local_qty} shares ({position_side})"
                )

            # If major discrepancy detected (API shows zero but local shows a position)
            if available_qty <= 0 and local_qty > 0:
                logger.warning(
                    f"Quantity discrepancy detected: API shows {available_qty}, local state shows {local_qty}. API has priority for safety."
                )
                # If API shows no position, we should cancel rather than place an order
                if state_machine:
                    state_machine.cancel_trigger()
                # Clean up retry tracking for this order
                place_pegged_limit_order._retry_counts.pop(retry_key, None)
                # Force a state resync to correct the issue
                await sync_positions(force=True)
                return None

            desired_close_qty = await calculate_remaining_close_qty(side, symbol)
            qty = min(qty, available_qty, desired_close_qty)
            if qty <= 0:
                logger.info("No shares to close for %s order.", side.upper())
                if state_machine:
                    state_machine.cancel_trigger()
                # Clean up retry tracking for this order
                place_pegged_limit_order._retry_counts.pop(retry_key, None)
                return None
        except Exception as e:
            logger.error(f"Error during exit order preparation: {e}")
            if state_machine:
                state_machine.error_trigger()
            # Clean up retry tracking for this order
            place_pegged_limit_order._retry_counts.pop(retry_key, None)
            return None
    else:
        # For entry orders, verify current position size with Alpaca
        try:
            # Force a position sync to ensure accurate data
            await sync_positions(force=True)

            # Check for open position in Alpaca with error handling
            try:
                loop = asyncio.get_running_loop()
                api_position = await asyncio.wait_for(
                    loop.run_in_executor(
                        None, lambda: trading_client.get_open_position(symbol)
                    ),
                    timeout=5.0,
                )
                if api_position is not None:
                    current_size = abs(safe_decimal_conversion(api_position.qty))
                    logger.debug(f"API position for {symbol}: {current_size} shares")
                else:
                    current_size = Decimal("0")
            except asyncio.TimeoutError:
                logger.error("Timeout while fetching position data from Alpaca")
                current_size = Decimal("0")
            except Exception as e:
                # Position may not exist yet, which is expected sometimes
                logger.debug(
                    f"No position found in Alpaca when checking entry qty: {e}"
                )
                current_size = Decimal("0")

            # Calculate target and current position sizes
            try:
                max_allowed = await asyncio.wait_for(
                    get_desired_quantity(), timeout=2.0
                )
            except asyncio.TimeoutError:
                logger.error("Timeout while getting desired quantity")
                # Fallback to config quantity
                max_allowed = Decimal(str(config.QUANTITY))
            except Exception as e:
                logger.error(f"Error getting desired quantity: {e}")
                max_allowed = Decimal(str(config.QUANTITY))

            # Also check local state for comparison
            position_side = "long" if side.lower() == "buy" else "short"
            local_size = Decimal("0")
            if position_side in state_manager.positions:
                local_size = abs(
                    safe_decimal_conversion(
                        state_manager.positions[position_side].get("qty", "0")
                    )
                )

            # If API position is larger, prefer that value (safety first)
            if current_size < local_size:
                logger.warning(
                    f"Size discrepancy detected: API shows {current_size}, local state shows {local_size}. Using larger value."
                )
                current_size = local_size

            # Calculate remaining size to target
            remaining_allowed = max_allowed - current_size

            if remaining_allowed <= 0:
                logger.info(
                    f"Target position of {max_allowed} shares already reached for {side.upper()} order (current size: {current_size})."
                )
                if state_machine:
                    state_machine.cancel_trigger()
                # Clean up retry tracking for this order
                place_pegged_limit_order._retry_counts.pop(retry_key, None)
                return None

            # Limit order size to remaining allowed
            original_qty = qty
            qty = min(qty, remaining_allowed)
            if qty != original_qty:
                logger.info(
                    f"Order size adjusted from {original_qty} to {qty} based on remaining allowed {remaining_allowed} (current: {current_size}, max: {max_allowed})"
                )
        except Exception as e:
            # Defensively fall back to calculate_remaining_entry_qty for consistency with old behavior
            logger.warning(
                f"Error calculating remaining position size: {e}. Falling back to standard calculation."
            )
            try:
                new_qty = await asyncio.wait_for(
                    calculate_remaining_entry_qty(side), timeout=2.0
                )
                if new_qty <= 0:
                    logger.info(
                        "Target position of %s shares already reached for %s order.",
                        config.QUANTITY,
                        side.upper(),
                    )
                    if state_machine:
                        state_machine.cancel_trigger()
                    # Clean up retry tracking for this order
                    place_pegged_limit_order._retry_counts.pop(retry_key, None)
                    return None
                qty = new_qty
            except asyncio.TimeoutError:
                logger.error("Timeout while calculating remaining entry quantity")
                if state_machine:
                    state_machine.error_trigger()
                # Clean up retry tracking for this order
                place_pegged_limit_order._retry_counts.pop(retry_key, None)
                return None

    qty = qty.quantize(Decimal("1"), rounding=ROUND_DOWN)
    if qty <= 0:
        logger.warning(f"Order quantity is zero or negative after adjustments: {qty}")
        if state_machine:
            state_machine.cancel_trigger()
        # Clean up retry tracking for this order
        place_pegged_limit_order._retry_counts.pop(retry_key, None)
        return None

    try:
        await wait_for_no_conflicting_orders(side)
    except Exception as e:
        logger.error(f"Error checking for conflicting orders: {e}")
        # Continue with the order placement attempt

    # Get current market prices
    try:
        bid, ask = await asyncio.wait_for(get_current_bid_ask(symbol), timeout=5.0)
    except asyncio.TimeoutError:
        logger.error("Timeout while fetching bid/ask prices")
        if state_machine:
            state_machine.error_trigger()
        # Clean up retry tracking for this order
        place_pegged_limit_order._retry_counts.pop(retry_key, None)
        return None
    except Exception as e:
        logger.error(f"Error fetching current bid/ask prices: {e}")
        if state_machine:
            state_machine.error_trigger()
        # Clean up retry tracking for this order
        place_pegged_limit_order._retry_counts.pop(retry_key, None)
        return None

    # Get market state to determine if we're in extended hours
    extended_state, _ = await get_extended_hours_state()
    market_state, _ = await get_market_state()
    is_extended_hours = extended_state in ["premarket", "afterhours"]
    is_market_closed = market_state == "closed" and extended_state == "closed"

    # If market is completely closed, don't try to place the order
    if is_market_closed:
        logger.warning(f"Market is closed. Cannot place {side} order for {symbol}.")
        if state_machine:
            state_machine.error_trigger()
        place_pegged_limit_order._retry_counts.pop(retry_key, None)
        return None

    if side.lower() == "buy":
        limit_price = (safe_decimal_conversion(bid) + offset).quantize(
            Decimal("0.01"), rounding=ROUND_HALF_UP
        )
        order_side = OrderSide.BUY
        # Log the bid price used for buy entry order
        logger.info(
            f"Pegged order for {symbol} BUY using bid price: ${bid:.2f}, offset: ${offset:.2f}, limit price: ${limit_price:.2f}" +
            f" ({'ENTRY' if not is_close else 'EXIT'})"
        )
    else:
        limit_price = (safe_decimal_conversion(ask) - offset).quantize(
            Decimal("0.01"), rounding=ROUND_HALF_UP
        )
        order_side = OrderSide.SELL
        # Log the ask price used for sell entry order
        logger.info(
            f"Pegged order for {symbol} SELL using ask price: ${ask:.2f}, offset: ${offset:.2f}, limit price: ${limit_price:.2f}" +
            f" ({'EXIT' if not is_close else 'ENTRY'})"
        )
    # Properly transition state machine to created state
    if state_machine and state_machine.state != "created":
        logger.debug(
            f"Ensuring state machine starts in 'created' state (currently: {state_machine.state})"
        )
        state_machine.machine.set_state("created")

    # Implement exponential backoff for order submission
    max_attempts = 3
    base_delay = 1.0  # seconds

    for attempt in range(1, max_attempts + 1):
        try:
            new_order = await order_executor.place_order(
                symbol=symbol,
                qty=qty,
                side=side,
                order_type="limit",
                limit_price=float(limit_price),
                is_close=is_close,
                return_order=True,
                compute_close_pnl=False,
            )
            if not new_order:
                raise Exception("centralized pegged order submission failed")

            # Explicitly trigger the submit state
            if state_machine:
                state_machine.submit_trigger()

            logger.info(
                "Placed %s limit order for %s shares of %s at $%.2f.",
                side.upper(),
                qty,
                symbol,
                limit_price,
            )
            logger.debug("Limit order submitted with id %s", new_order.id)

            # Order submitted successfully - reset retry counter
            place_pegged_limit_order._retry_counts.pop(retry_key, None)
            break

        except asyncio.TimeoutError:
            logger.error(
                f"Timeout on order submission attempt {attempt}/{max_attempts}"
            )
            if attempt == max_attempts:
                if state_machine:
                    state_machine.error_trigger()
                # Clean up retry tracking
                place_pegged_limit_order._retry_counts.pop(retry_key, None)
                return None
            delay = base_delay * (2 ** (attempt - 1))  # Exponential backoff
            await asyncio.sleep(delay)
            continue

        except Exception as e:
            error_msg = str(e).lower()
            # Defensive adjustment for insufficient quantity errors
            if "insufficient qty available" in error_msg:
                logger.error("Insufficient quantity error on order submission: %s", e)
                # Force a position sync and try again with updated quantity
                await sync_positions(force=True)

                if is_close:
                    # Recalculate available quantity
                    try:
                        available_qty = await calculate_actual_exit_qty(side)
                        if available_qty <= 0:
                            logger.info(
                                f"No shares available to close after sync. Cancelling order."
                            )
                            if state_machine:
                                state_machine.cancel_trigger()
                            place_pegged_limit_order._retry_counts.pop(retry_key, None)
                            return None

                        # Update the order with new quantity
                        new_qty = available_qty
                        logger.info(f"Retrying with updated quantity: {new_qty}")
                        # Clean up retry tracking
                        place_pegged_limit_order._retry_counts.pop(retry_key, None)
                        return await place_pegged_limit_order(
                            symbol,
                            new_qty,
                            side,
                            offset=offset,
                            is_close=is_close,
                            peak_price=peak_price,
                            state_machine=state_machine,
                        )
                    except Exception as qty_err:
                        logger.error(f"Error recalculating quantity: {qty_err}")
                        if state_machine:
                            state_machine.error_trigger()
                        place_pegged_limit_order._retry_counts.pop(retry_key, None)
                        return None
                else:
                    # Decrease quantity by one share, not going below 1
                    new_qty = max(qty - Decimal("1"), Decimal("1"))
                    if new_qty >= 1:
                        logger.info(
                            "Adjusting order quantity to %s and resubmitting.", new_qty
                        )
                        # Clean up retry tracking
                        place_pegged_limit_order._retry_counts.pop(retry_key, None)
                        return await place_pegged_limit_order(
                            symbol,
                            new_qty,
                            side,
                            offset=offset,
                            is_close=is_close,
                            peak_price=peak_price,
                            state_machine=state_machine,
                        )
                    else:
                        logger.error("Cannot adjust quantity below 1 share")
                        if state_machine:
                            state_machine.error_trigger()
                        # Clean up retry tracking
                        place_pegged_limit_order._retry_counts.pop(retry_key, None)
                        return None
            # Check if position does not exist (for close orders)
            elif is_close and (
                    "position does not exist" in error_msg
                    or "no position available" in error_msg
            ):
                logger.warning(f"No position found for {symbol} when trying to close.")
                if state_machine:
                    state_machine.cancel_trigger()
                await sync_positions(
                    force=True
                )  # Sync positions to ensure state is correct
                place_pegged_limit_order._retry_counts.pop(retry_key, None)
                return None
            # Handle rate limit errors with backoff
            elif "rate limit" in error_msg or "too many requests" in error_msg:
                if attempt == max_attempts:
                    logger.error(f"Rate limit error on final attempt: {e}")
                    if state_machine:
                        state_machine.error_trigger()
                    # Clean up retry tracking
                    place_pegged_limit_order._retry_counts.pop(retry_key, None)
                    return None
                delay = base_delay * (2 ** (attempt - 1)) + random.uniform(
                    0, 1
                )  # Add jitter
                logger.warning(
                    f"Rate limit error on attempt {attempt}/{max_attempts}. Retrying in {delay:.2f}s"
                )
                await asyncio.sleep(delay)
                continue
            else:
                aggregated_log(
                    logger,
                    logging.ERROR,
                    "pegged_order_error",
                    f"Error in pegged order submission attempt {attempt}/{max_attempts}: {e}",
                    debounce_interval=STATE_SYNC_THRESHOLD,
                )
                if attempt == max_attempts:
                    if state_machine:
                        state_machine.error_trigger()
                    # Clean up retry tracking
                    place_pegged_limit_order._retry_counts.pop(retry_key, None)
                    return None
                delay = base_delay * (2 ** (attempt - 1))
                await asyncio.sleep(delay)
                continue

    # Clear any stored partial updates for this order
    order_partial_updates.pop(new_order.id, None)

    # Transition state to pending
    if state_machine:
        # Ensure proper state transition
        if state_machine.state != "submitted":
            logger.warning(
                f"Unexpected state before transitioning to pending: {state_machine.state}, expected 'submitted'"
            )
            # Force correct state if needed
            if state_machine.state != "submitted":
                state_machine.machine.set_state("submitted")

        # Now trigger pending state
        state_machine.start_pending_trigger()

    # Adjust wait parameters for extended hours
    if is_extended_hours:
        logger.debug(f"Extended hours detected, adjusting fill wait parameters")
        max_attempts_for_fill = 8  # More attempts for extended hours
        poll_interval = 2.0  # Longer interval for extended hours
    elif is_close:
        # For close orders, use config timeout but with more frequent polling
        # to ensure we respect the configured timeout while still being responsive
        poll_interval = 1.0  # 1 second polling interval for close orders
        max_attempts_for_fill = max(5, int(config.PEGGED_ORDER_TIMEOUT_SEC / poll_interval))
        logger.debug(f"Using close order parameters: {max_attempts_for_fill} attempts with {poll_interval}s interval")
    else:
        max_attempts_for_fill = 5
        poll_interval = 1.0

    try:
        order_filled = await asyncio.wait_for(
            wait_for_order_fill(
                new_order.id,
                max_attempts=max_attempts_for_fill,
                poll_interval=poll_interval,
            ),
            timeout=max_attempts_for_fill
                    * poll_interval
                    * 2,  # Double the expected wait time as timeout
        )
        if not order_filled:
            logger.error(
                "Pegged order %s not filled after waiting; cancelling.", new_order.id
            )
            await cancel_order(new_order.id)
            if state_machine:
                state_machine.cancel_trigger()
            # Clean up retry tracking
            place_pegged_limit_order._retry_counts.pop(retry_key, None)
            return None
    except asyncio.TimeoutError:
        logger.error(f"Timeout while waiting for order {new_order.id} to fill")
        try:
            await cancel_order(new_order.id)
        except Exception as e:
            logger.error(f"Error cancelling order after timeout: {e}")
        if state_machine:
            state_machine.cancel_trigger()
        # Clean up retry tracking
        place_pegged_limit_order._retry_counts.pop(retry_key, None)
        return None
    except Exception as e:
        logger.error(f"Error while waiting for order fill: {e}")
        try:
            await cancel_order(new_order.id)
        except Exception as cancel_error:
            logger.error(f"Error cancelling order after exception: {cancel_error}")
        if state_machine:
            state_machine.cancel_trigger()
        # Clean up retry tracking
        place_pegged_limit_order._retry_counts.pop(retry_key, None)
        return None

    # Process fill information
    aggregated_result = await accumulate_order_updates(new_order.id, grace_period=0)
    if aggregated_result is None:
        fallback_order = await loop.run_in_executor(
            None, lambda: trading_client.get_order_by_id(new_order.id)
        )
        fallback_order_info = extract_order_info(fallback_order)
        try:
            filled_qty_raw = fallback_order_info.get("filled_qty")
            avg_fill_raw = fallback_order_info.get("filled_avg_price")
            filled_qty = safe_decimal_conversion(
                filled_qty_raw if filled_qty_raw not in [None, ""] else "0"
            )
            avg_fill = safe_decimal_conversion(
                avg_fill_raw if avg_fill_raw not in [None, ""] else "0"
            )
        except Exception as e:
            logger.error(
                "Error parsing fallback order info for order %s: %s",
                new_order.id,
                e,
            )
            filled_qty = Decimal("0")
            avg_fill = Decimal("0")
    else:
        filled_qty = aggregated_result["total_filled"]
        avg_fill = aggregated_result["avg_fill"]

    logger.info("Got fill for %s shares at avg price $%.2f", filled_qty, avg_fill)
    if state_machine:
        state_machine.filled_qty = filled_qty
        state_machine.avg_fill = avg_fill
        state_machine.fill_trigger()

    return new_order


# ---------------- New PNL Reconciliation Function ----------------
def process_alpaca_orders(trading_client, start_date, end_date=None, symbol=None):
    """
    Process Alpaca orders to extract trade data for PNL reconstruction.

    Args:
        trading_client: Alpaca trading client instance
        start_date (str): Start date in YYYY-MM-DD format
        end_date (str, optional): End date in YYYY-MM-DD format, defaults to current date
        symbol (str, optional): Filter orders for specific symbol

    Returns:
        tuple: (trades_by_date, open_positions) where:
            - trades_by_date is a dict mapping dates to lists of trades with realized PNL
            - open_positions is a dict tracking remaining open positions
    """
    try:
        # Format dates for Alpaca API
        start_dt = datetime.strptime(start_date, "%Y-%m-%d").replace(
            hour=0, minute=0, second=0, microsecond=0
        )
        start_iso = start_dt.isoformat() + "Z"

        if end_date:
            end_dt = datetime.strptime(end_date, "%Y-%m-%d").replace(
                hour=23, minute=59, second=59, microsecond=999999
            )
            end_iso = end_dt.isoformat() + "Z"
        else:
            # Use current date if no end date provided
            end_dt = datetime.now().replace(hour=23, minute=59, second=59, microsecond=999999)
            end_iso = end_dt.isoformat() + "Z"

        logger.info(f"Fetching orders from {start_date} to {end_date or 'today'}")

        # Import required Alpaca types
        from alpaca.trading.requests import GetOrdersRequest
        from alpaca.trading.enums import QueryOrderStatus, OrderSide, TimeInForce

        # Convert date strings to datetime objects for Alpaca API
        # Get orders from Alpaca using the proper request object
        request_params = GetOrdersRequest(
            status=QueryOrderStatus.ALL,  # Get all orders including filled ones
            after=start_iso,
            until=end_iso,
            limit=500  # Max limit allowed
        )

        # Add symbol filter if provided
        if symbol:
            request_params.symbols = [symbol]

        # Get orders from Alpaca with error handling
        try:
            orders = trading_client.get_orders(request_params)
        except TypeError as e:
            # Handle incorrect parameter errors
            logger.error(f"API parameter error: {e}")
            # Try with different parameters (simpler version)
            try:
                logger.info("Trying simplified order parameters")
                orders = trading_client.get_orders()
                logger.info(f"Successfully retrieved {len(orders)} orders with default parameters")
            except Exception as fallback_error:
                logger.error(f"Failed to get orders with simplified parameters: {fallback_error}")
                return {}, {}
        except Exception as e:
            logger.error(f"Failed to get orders: {e}")
            return {}, {}

        # Process orders
        trades_by_date = {}  # Dict to store trades by date
        open_positions = {}  # Dict to track open positions
        short_positions = {}  # Special tracking for short positions

        # Import necessary Alpaca enums
        from alpaca.trading.enums import OrderStatus, OrderSide

        # Add debugging info
        logger.info(f"Retrieved {len(orders)} orders in total")

        # Check if we have any orders
        if not orders:
            logger.info("No orders found in the specified time period")
            return {}, {}

        # Filter for filled orders
        try:
            # Filter for filled orders and sort by filled time
            filled_orders = [o for o in orders if o.status == OrderStatus.FILLED and o.filled_at]
            logger.info(f"Found {len(filled_orders)} filled orders")

            # Sort orders by filled time to ensure FIFO processing
            filled_orders.sort(key=lambda o: o.filled_at)

            # First pass to identify short sell entries
            for order in filled_orders:
                if order.side == OrderSide.SELL and (not hasattr(order, 'position_qty') or not order.position_qty):
                    # This is potentially a short entry, not an exit of a long position
                    symbol = order.symbol
                    if symbol not in short_positions:
                        short_positions[symbol] = []
        except Exception as e:
            logger.error(f"Error processing order list: {e}")
            return {}, {}

        for order in filled_orders:
            # Skip orders with no quantity
            if not order.filled_qty or float(order.filled_qty) <= 0:
                continue

            # Extract order details with precise decimal handling
            symbol = order.symbol
            side = order.side.value.lower()  # Convert enum to string and lowercase
            qty = Decimal(str(order.filled_qty))

            # Use Decimal for price calculations to avoid floating point errors
            if order.filled_avg_price:
                filled_price = Decimal(str(order.filled_avg_price))
            elif order.limit_price:
                filled_price = Decimal(str(order.limit_price))
            else:
                filled_price = Decimal("0.0")
                logger.warning(f"No price found for order {order.id}, using 0.0")

            order_id = order.id

            # Get filled timestamp and convert to date string
            # Handle filled_at which may be a string or datetime depending on Alpaca version
            if isinstance(order.filled_at, str):
                # Parse ISO format string to datetime
                from datetime import datetime as dt
                filled_at = dt.fromisoformat(order.filled_at.replace('Z', '+00:00'))
            else:
                filled_at = order.filled_at

            filled_date = filled_at.strftime("%Y-%m-%d")

            # Initialize date in trades dictionary if needed
            if filled_date not in trades_by_date:
                trades_by_date[filled_date] = []

            # Process orders based on side and context
            if side == 'buy':
                # This could be either:
                # 1. A long position entry
                # 2. A short position exit (covering)

                # Check if this is covering a short position
                if symbol in short_positions and short_positions[symbol]:
                    # Process as a short cover (exit)
                    remaining_buy_qty = qty
                    total_realized_pnl = Decimal("0.0")
                    matched_shorts = []

                    # Match against existing short sells using FIFO
                    while remaining_buy_qty > Decimal("0") and short_positions[symbol]:
                        oldest_short = short_positions[symbol][0]
                        short_qty = Decimal(str(oldest_short["quantity"]))

                        # Calculate quantity to match in this iteration
                        match_qty = min(short_qty, remaining_buy_qty)

                        # Calculate realized PNL for this match (short profit = sell high, buy low)
                        short_price = Decimal(str(oldest_short["entry_price"]))  # Original sell price
                        short_proceeds = short_price * match_qty  # Money received when shorting
                        cover_cost = filled_price * match_qty  # Cost to buy back shares

                        # For shorts: profit = sell price - buy price (if positive)
                        match_pnl = short_proceeds - cover_cost
                        logger.debug(
                            f"Short cover PNL calculation: {short_price} * {match_qty} - {filled_price} * {match_qty} = {match_pnl}")
                        total_realized_pnl += match_pnl

                        # Track this match
                        matched_shorts.append({
                            "short_order_id": oldest_short["order_id"],
                            "quantity": match_qty,
                            "short_price": short_price,
                            "realized_pnl": match_pnl
                        })

                        # Update or remove the short position
                        if match_qty >= short_qty:
                            # Short fully covered
                            short_positions[symbol].pop(0)
                        else:
                            # Short partially covered
                            oldest_short["quantity"] -= match_qty

                        # Reduce remaining buy quantity
                        remaining_buy_qty -= match_qty

                    # Record the cover trade with realized PNL
                    if matched_shorts:
                        trade = {
                            "order_id": order_id,
                            "symbol": symbol,
                            "quantity": qty - remaining_buy_qty,  # Actual matched quantity
                            "exit_price": filled_price,
                            "exit_time": filled_at.isoformat(),
                            "realized_pnl": total_realized_pnl,
                            "matched_shorts": matched_shorts,
                            "position_type": "short"
                        }

                        # Add to trades for this date
                        if filled_date not in trades_by_date:
                            trades_by_date[filled_date] = []
                        trades_by_date[filled_date].append(trade)

                        logger.info(f"Processed short cover: {symbol} - {qty} shares, PNL: ${total_realized_pnl:.2f}")

                    # If we still have remaining quantity after matching all shorts,
                    # treat it as a new long position entry
                    if remaining_buy_qty > Decimal("0"):
                        position_cost = remaining_buy_qty * filled_price

                        if symbol not in open_positions:
                            open_positions[symbol] = []

                        position = {
                            "order_id": order_id,
                            "symbol": symbol,
                            "quantity": remaining_buy_qty,
                            "entry_price": filled_price,
                            "entry_time": filled_at.isoformat(),
                            "entry_date": filled_date,
                            "cost_basis": position_cost,
                            "position_type": "long"
                        }

                        open_positions[symbol].append(position)
                        logger.debug(f"Added remaining {remaining_buy_qty} shares as new long position")
                else:
                    # Process as a standard long position entry
                    position_cost = qty * filled_price

                    # Track the position
                    if symbol not in open_positions:
                        open_positions[symbol] = []

                    # Create position entry record
                    position = {
                        "order_id": order_id,
                        "symbol": symbol,
                        "quantity": qty,
                        "entry_price": filled_price,
                        "entry_time": filled_at.isoformat(),
                        "entry_date": filled_date,
                        "cost_basis": position_cost,
                        "position_type": "long"
                    }

                    # Add to open positions for this symbol
                    open_positions[symbol].append(position)

            # Process sell orders
            elif side == 'sell':
                # This could be either:
                # 1. A long position exit (selling shares)
                # 2. A short position entry (selling borrowed shares)

                # First try to match with existing open long positions
                if symbol in open_positions and open_positions[symbol]:
                    remaining_sell_qty = qty
                    total_realized_pnl = Decimal("0.0")
                    matched_buys = []

                    # Match against existing buys using FIFO
                    while remaining_sell_qty > Decimal("0") and open_positions[symbol]:
                        # Get oldest buy using FIFO
                        oldest_buy = open_positions[symbol][0]
                        buy_qty = Decimal(str(oldest_buy["quantity"]))

                        # Calculate quantity to match in this iteration
                        match_qty = min(buy_qty, remaining_sell_qty)

                        # Calculate realized PNL for this match with precise Decimal arithmetic
                        buy_price = Decimal(str(oldest_buy["entry_price"]))
                        buy_cost = buy_price * match_qty
                        sell_proceeds = filled_price * match_qty

                        # Calculate realized PNL
                        match_pnl = sell_proceeds - buy_cost
                        logger.debug(
                            f"Long exit PNL calculation: {filled_price} * {match_qty} - {buy_price} * {match_qty} = {match_pnl}")
                        total_realized_pnl += match_pnl

                        # Track this match
                        matched_buys.append({
                            "buy_order_id": oldest_buy["order_id"],
                            "quantity": match_qty,
                            "buy_price": buy_price,
                            "realized_pnl": match_pnl
                        })

                        # Update or remove the buy position
                        if match_qty >= buy_qty:
                            # Buy fully consumed
                            open_positions[symbol].pop(0)
                        else:
                            # Buy partially consumed - update remaining quantity
                            oldest_buy["quantity"] -= match_qty
                            # Reduce cost basis proportionally
                            oldest_buy["cost_basis"] = oldest_buy["cost_basis"] * (oldest_buy["quantity"] / buy_qty)

                        # Reduce remaining sell quantity
                        remaining_sell_qty -= match_qty

                    # Record the trade with realized PNL
                    if matched_buys:
                        trade = {
                            "order_id": order_id,
                            "symbol": symbol,
                            "quantity": qty - remaining_sell_qty,  # Actual matched quantity
                            "exit_price": filled_price,
                            "exit_time": filled_at.isoformat(),
                            "realized_pnl": total_realized_pnl,
                            "matched_buys": matched_buys,
                            "position_type": "long"
                        }

                        # Add to trades for this date
                        if filled_date not in trades_by_date:
                            trades_by_date[filled_date] = []
                        trades_by_date[filled_date].append(trade)
                        logger.info(
                            f"Processed long exit: {symbol} - {qty - remaining_sell_qty} shares, PNL: ${total_realized_pnl:.2f}")

                    # If we still have remaining quantity after matching all buys,
                    # treat it as a new short position entry
                    if remaining_sell_qty > Decimal("0"):
                        position_proceeds = remaining_sell_qty * filled_price

                        if symbol not in short_positions:
                            short_positions[symbol] = []

                        short_position = {
                            "order_id": order_id,
                            "symbol": symbol,
                            "quantity": remaining_sell_qty,
                            "entry_price": filled_price,
                            "entry_time": filled_at.isoformat(),
                            "entry_date": filled_date,
                            "proceeds": position_proceeds,
                            "position_type": "short"
                        }

                        short_positions[symbol].append(short_position)
                        logger.debug(f"Added {remaining_sell_qty} shares as new short position")
                else:
                    # No matching long positions, so this is a new short position entry
                    position_proceeds = qty * filled_price

                    # Track the short position
                    if symbol not in short_positions:
                        short_positions[symbol] = []

                    # Create short position entry record
                    short_position = {
                        "order_id": order_id,
                        "symbol": symbol,
                        "quantity": qty,
                        "entry_price": filled_price,
                        "entry_time": filled_at.isoformat(),
                        "entry_date": filled_date,
                        "proceeds": position_proceeds,
                        "position_type": "short"
                    }

                    # Add to short positions for this symbol
                    short_positions[symbol].append(short_position)
                    logger.info(f"Recorded new short position: {symbol} - {qty} shares @ ${filled_price}")

        # For debugging
        for symbol, positions in short_positions.items():
            if positions:
                logger.info(
                    f"Remaining short positions for {symbol}: {len(positions)} entries totaling {sum(p['quantity'] for p in positions)} shares")

        # Combine the open_positions and short_positions into a single structure
        # This will be used by the rebuild_day_from_orders function to restore state
        combined_positions = open_positions.copy()
        for symbol, shorts in short_positions.items():
            if symbol not in combined_positions:
                combined_positions[symbol] = []
            combined_positions[symbol].extend(shorts)

        return trades_by_date, combined_positions

    except Exception as e:
        logger.error(f"Error processing Alpaca orders: {e}")
        return {}, {}


async def get_alpaca_portfolio_value(trading_client):
    """
    Fetch the current portfolio value from Alpaca for reconciliation purposes.
    Also verifies position quantities match our internal tracking.

    Args:
        trading_client: Alpaca trading client instance

    Returns:
        tuple: (portfolio_value, cash, equity_value, today_pl_change) or (None, None, None, None) on error
    """
    try:
        # Get account information from Alpaca
        account = trading_client.get_account()

        # Extract relevant values with Decimal precision
        portfolio_value = Decimal(str(account.portfolio_value)) if hasattr(account, 'portfolio_value') else None
        cash = Decimal(str(account.cash)) if hasattr(account, 'cash') else None
        equity_value = Decimal(str(account.equity)) if hasattr(account, 'equity') else None

        # Get the day's PL change if available
        today_pl_change = None
        if hasattr(account, 'equity_change_today'):
            today_pl_change = Decimal(str(account.equity_change_today))
        elif hasattr(account, 'profit_loss_today'):
            today_pl_change = Decimal(str(account.profit_loss_today))

        # Verify position quantities match Alpaca's records
        try:
            # Get positions from Alpaca
            positions = trading_client.get_all_positions()
            position_details = {}

            for position in positions:
                symbol = position.symbol
                qty = float(position.qty)
                side = "long" if float(position.qty) > 0 else "short"
                value = float(position.market_value) if hasattr(position, 'market_value') else None
                cost = float(position.cost_basis) if hasattr(position, 'cost_basis') else None
                unrealized_pl = float(position.unrealized_pl) if hasattr(position, 'unrealized_pl') else None

                position_details[symbol] = {
                    "qty": qty,
                    "side": side,
                    "value": value,
                    "cost": cost,
                    "unrealized_pl": unrealized_pl
                }

                # Log position details for reconciliation
                logger.info(f"Alpaca position: {symbol} {side} {abs(qty)} shares, UPL: ${unrealized_pl:.2f}")

            # Compare with our internal state if available
            if 'state_manager' in globals() and state_manager is not None:
                # Verify if quantities match
                for symbol, details in position_details.items():
                    internal_qty = 0
                    if hasattr(state_manager, 'positions') and symbol in state_manager.positions:
                        internal_qty = state_manager.positions[symbol].get('quantity', 0)

                        # Check for discrepancies
                        if abs(internal_qty - abs(details['qty'])) > 0.01:  # Allow for tiny floating point differences
                            logger.warning(
                                f"POSITION QUANTITY MISMATCH: {symbol} - Alpaca: {abs(details['qty'])}, Internal: {internal_qty}")
                            logger.warning("This may be the source of PNL calculation discrepancies")
        except Exception as e:
            logger.warning(f"Error verifying position quantities: {e}")

        # Convert to float for compatibility with existing code
        portfolio_value_float = float(portfolio_value) if portfolio_value is not None else None
        cash_float = float(cash) if cash is not None else None
        equity_value_float = float(equity_value) if equity_value is not None else None
        today_pl_change_float = float(today_pl_change) if today_pl_change is not None else None

        logger.info(
            f"Alpaca account values - Portfolio: ${portfolio_value_float:.2f}, Cash: ${cash_float:.2f}, Equity: ${equity_value_float:.2f}")
        if today_pl_change is not None:
            logger.info(f"Alpaca reported today's P/L change: ${today_pl_change_float:.2f}")

        return portfolio_value_float, cash_float, equity_value_float, today_pl_change_float
    except Exception as e:
        logger.error(f"Error fetching Alpaca portfolio values: {e}")
        return None, None, None, None


async def reconstruct_pnl_from_orders(trading_client, pnl_manager, lookback_days=3, enable_reconciliation=True):
    """
    Reconstruct PNL from Alpaca order history and update PNL manager.
    Enhanced with reconciliation against Alpaca's reported portfolio value.

    Args:
        trading_client: Alpaca trading client
        pnl_manager: DailyPnlManager instance
        lookback_days: Number of days to look back for orders (default: 3)
        enable_reconciliation: Whether to fetch and reconcile with Alpaca's reported values

    Returns:
        bool: True if successful, False otherwise
    """
    try:
        # Calculate start date
        start_date = (datetime.now() - timedelta(days=lookback_days)).strftime("%Y-%m-%d")
        end_date = datetime.now().strftime("%Y-%m-%d")

        # Fetch Alpaca portfolio values if reconciliation is enabled
        alpaca_pl_change = None
        if enable_reconciliation:
            logger.info("Fetching Alpaca portfolio values for reconciliation...")
            _, _, _, alpaca_pl_change = await get_alpaca_portfolio_value(trading_client)
            if alpaca_pl_change is not None:
                logger.info(f"Alpaca reports today's P/L change as: ${alpaca_pl_change:.2f}")
            else:
                logger.warning("Could not retrieve Alpaca's P/L change for reconciliation")

        # Only process orders if we have a valid PNL manager
        if not pnl_manager:
            logger.warning("Cannot reconstruct PNL: No PNL manager available")
            return False

        logger.info(f"Reconstructing PNL from orders for past {lookback_days} days")

        # Process orders in a background thread to avoid blocking
        loop = asyncio.get_running_loop()
        process_result = await loop.run_in_executor(
            None,
            lambda: process_alpaca_orders(trading_client, start_date, end_date)
        )
        trades_by_date, open_positions = process_result

        logger.info(f"Processed order history from {start_date} to {end_date}")

        # If no trades found, nothing to do
        if not trades_by_date:
            logger.info("No trades found in the specified period")
            return True

        # Rebuild PNL for each date with trades
        for date, trades in trades_by_date.items():
            # Get open positions for this date if available
            date_positions = {}
            for symbol, positions in open_positions.items():
                symbol_positions = [p for p in positions if p.get("entry_date") == date]
                if symbol_positions:
                    date_positions[symbol] = symbol_positions

            # If today's date, add market values to positions for unrealized PNL calculation
            if date == end_date and enable_reconciliation:
                # Update market values for open positions if possible
                for symbol, positions in date_positions.items():
                    try:
                        # Try to get the current market price for this symbol
                        if 'get_current_price' in globals():
                            # Use existing price function if available
                            current_price = await get_current_price(symbol)
                            if current_price:
                                for position in positions:
                                    quantity = float(position.get("quantity", 0))
                                    position_type = position.get("position_type", "long")

                                    # Calculate market value based on position type
                                    if position_type.lower() == "long":
                                        position["market_value"] = quantity * float(current_price)
                                    elif position_type.lower() == "short":
                                        # For shorts, profit is reversed
                                        entry_price = float(position.get("entry_price", 0))
                                        position["market_value"] = quantity * (2 * entry_price - float(current_price))

                                    logger.debug(
                                        f"Updated market value for {symbol} {position_type} position: {position.get('market_value')}")
                    except Exception as e:
                        logger.warning(f"Error updating market values for {symbol}: {e}")

            # Rebuild day PNL from trades and open positions, with Alpaca reconciliation if available
            # Only pass alpaca_pl_change for today's date
            today_alpaca_pl = alpaca_pl_change if date == end_date else None
            pnl_manager.rebuild_day_from_orders(date, trades, date_positions, today_alpaca_pl)

        # Final logging of reconciliation results
        if enable_reconciliation and alpaca_pl_change is not None:
            logger.info("=== PNL RECONCILIATION SUMMARY ===")
            logger.info(f"Date range processed: {start_date} to {end_date}")
            logger.info(f"Alpaca reported P/L change: ${alpaca_pl_change:.2f}")
            logger.info("Check logs above for discrepancy details")
            logger.info("===================================")

        return True
    except Exception as e:
        logger.error(f"Error reconstructing PNL from orders: {e}")
        return False


async def reconcile_pnl_with_alpaca():
    """
    Periodically reconciles internal PNL calculations with Alpaca's official data.
    This helps keep the PNL manager and state_manager's PNL data accurate.
    """
    # Threshold for PNL differences to trigger reconciliation
    PNL_RECONCILIATION_THRESHOLD = Decimal("0.05")  # 5 cents

    while True:
        if is_shutdown_in_progress():
            logger.debug(
                "Shutdown flag detected in reconcile_pnl_with_alpaca; exiting."
            )
            break

        try:
            # Only run during market hours or every hour during off-hours
            current_hour = datetime.now().hour
            is_market_open = await get_market_state()

            if is_market_open or current_hour % 1 == 0:
                logger.debug("Running PNL reconciliation with Alpaca")

                # Get current Alpaca account data
                client = await ensure_trading_client()
                if client is None:
                    logger.warning(
                        "Trading client not available for PNL reconciliation"
                    )
                    await asyncio.sleep(600)  # Sleep for 10 minutes before retry
                    continue

                # STEP 1: Run the order-based PNL reconstruction (new functionality)
                if pnl_manager:
                    try:
                        # Only run full order reconstruction during market hours or at specific times
                        should_run_full_reconstruction = is_market_open or current_hour in [0, 8, 16]
                        if should_run_full_reconstruction:
                            logger.info("Running order-based PNL reconstruction")
                            # Use a shorter lookback period for regular updates
                            lookback_days = 3 if is_market_open else 7
                            await reconstruct_pnl_from_orders(client, pnl_manager, lookback_days)
                    except Exception as e:
                        logger.error(f"Error during order-based PNL reconstruction: {e}")

                # STEP 2: Continue with existing reconciliation logic (as a backup/verification)
                loop = asyncio.get_running_loop()

                try:
                    # Get account information from Alpaca
                    account = await loop.run_in_executor(
                        None, lambda: client.get_account()
                    )

                    if account and hasattr(account, "realized_pl"):
                        # Parse account realized PNL
                        alpaca_realized_pnl = safe_decimal_conversion(
                            account.realized_pl
                        )

                        # Check internal state manager's PNL
                        internal_realized_pnl = state_manager.cumulative_realized_pnl

                        logger.debug(f"Alpaca realized PNL: ${alpaca_realized_pnl}")
                        logger.debug(f"Internal realized PNL: ${internal_realized_pnl}")

                        # Reconcile with PNL Manager if available
                        if pnl_manager:
                            # Get current day's summary from PNL manager
                            current_date = datetime.now().strftime("%Y-%m-%d")
                            pnl_summary = pnl_manager.get_daily_summary(current_date)

                            # Calculate the total realized PNL from the PNL manager (across all days)
                            pnl_manager_total_realized = Decimal("0.0")

                            # Sum up all realized PNL across all dates in PNL manager
                            for date, day_data in pnl_manager.current_data.items():
                                if "closed_positions" in day_data:
                                    for pos in day_data["closed_positions"]:
                                        if "realized_pnl" in pos:
                                            pnl_manager_total_realized += Decimal(str(pos["realized_pnl"]))

                            logger.debug(f"PNL Manager realized PNL: ${pnl_manager_total_realized}")

                            # Check difference between Alpaca and PNL manager
                            pnl_manager_difference = abs(alpaca_realized_pnl - pnl_manager_total_realized)

                            if pnl_manager_difference > PNL_RECONCILIATION_THRESHOLD * 10:  # Use higher threshold after order-based reconciliation
                                logger.warning(
                                    f"PNL Manager discrepancy still detected: Alpaca=${float(alpaca_realized_pnl):.2f}, "
                                    f"PNL Manager=${float(pnl_manager_total_realized):.2f}, "
                                    f"Diff=${float(pnl_manager_difference):.2f}"
                                )

                                # Only update from positions if order-based reconciliation failed
                                try:
                                    positions = await loop.run_in_executor(
                                        None, lambda: client.get_all_positions()
                                    )

                                    # Update PNL Manager with current Alpaca positions
                                    # This will handle any positions that might be missing
                                    for position in positions:
                                        if pnl_manager:
                                            await loop.run_in_executor(
                                                None, lambda p=position: pnl_manager.restore_from_alpaca_position(p)
                                            )

                                    logger.info("PNL Manager refreshed with current Alpaca positions")
                                except Exception as e:
                                    logger.error(f"Error refreshing PNL Manager from Alpaca positions: {e}")
                            else:
                                logger.debug("PNL Manager data is in sync with Alpaca")

                        # Check difference between internal state and Alpaca
                        state_difference = abs(alpaca_realized_pnl - internal_realized_pnl)

                        if state_difference > PNL_RECONCILIATION_THRESHOLD:
                            logger.warning(
                                f"State Manager PNL discrepancy: Alpaca=${float(alpaca_realized_pnl):.2f}, "
                                f"Internal=${float(internal_realized_pnl):.2f}, "
                                f"Diff=${float(state_difference):.2f}"
                            )

                            try:
                                # Only reconcile if the difference is significant and persistent
                                logger.info(
                                    "Reconciling State Manager PNL data with Alpaca's records"
                                )

                                # Reset PNL calculation from trade history (preferred)
                                await validate_realized_pnl()

                            except Exception as e:
                                logger.error(f"Error during State Manager PNL reconciliation: {e}")
                        else:
                            logger.debug("State Manager PNL data is in sync with Alpaca")

                except Exception as e:
                    logger.warning(f"Error getting account data from Alpaca: {e}")

            # Run reconciliation every 30 minutes during market hours, hourly otherwise
            sleep_time = 1800 if is_market_open else 3600
            await asyncio.sleep(sleep_time)

        except Exception as e:
            logger.error(f"Error in PNL reconciliation task: {e}")
            await asyncio.sleep(3600)  # Sleep for an hour on error


async def heartbeat_monitor():
    """
    Monitors the heartbeats of critical tasks and logs warnings if they haven't updated recently.
    Only logs when there's an issue to prevent console flooding.
    Also periodically verifies date alignment with Alpaca's clock to ensure PNL tracking uses the correct date.
    """
    global last_trading_signals_heartbeat, last_pnl_heartbeat, last_state_sync_heartbeat, pnl_manager

    while not is_shutdown_in_progress():
        current_time = time.time()
        tasks_to_check = [
            (
                "Trading signals",
                last_trading_signals_heartbeat,
                10,
            ),  # Allow 10x the check interval
            ("PnL logging", last_pnl_heartbeat, 10),  # Allow 10x the check interval
            (
                "State sync",
                last_state_sync_heartbeat,
                3 * config.REST_SYNC_INTERVAL,
            ),  # Allow 3x the sync interval
        ]

        for task_name, last_beat, max_silence in tasks_to_check:
            if current_time - last_beat > max_silence and last_beat > 0:
                logger.warning(
                    f"Task health warning: {task_name} task hasn't reported a heartbeat in {int(current_time - last_beat)} seconds"
                )

        # Periodically verify date alignment with Alpaca (every 10 minutes)
        # This ensures PNL tracking always uses the date that matches Alpaca's records
        if pnl_manager and (current_time % 600 < 5) and trading_client:  # Every ~10 minutes
            try:
                # Force get date from Alpaca's clock (source of truth)
                if 'force_align_with_alpaca_date' in globals():
                    alpaca_date = force_align_with_alpaca_date()
                    if alpaca_date:
                        logger.info(f"🔄 Date verification check: Alpaca says today is {alpaca_date}")

                        # Store this in the PNL manager to ensure consistent date usage
                        pnl_manager._alpaca_verified_date = alpaca_date

                        # Check if we need to reset the daily PNL for a new day
                        # This forces any outdated content to be archived and reset
                        pnl_manager.check_and_reset_daily_pnl()
            except Exception as e:
                logger.error(f"Error verifying date with Alpaca: {e}")

        await asyncio.sleep(HEARTBEAT_INTERVAL)


async def log_cleanup_worker():
    """Periodically clean up old log files (runs daily)"""
    while not is_shutdown_in_progress():
        try:
            logger.info("Running scheduled log cleanup")
            cleanup_old_logs(7)  # Keep logs for 7 days
            # Wait 24 hours before next cleanup
            await asyncio.sleep(24 * 60 * 60)
        except Exception as e:
            logger.error(f"Error in log cleanup task: {e}")
            await asyncio.sleep(60 * 60)  # Try again in an hour if there was an error


async def ensure_entry_records():
    """
    Ensures that entry records exist for current positions.
    Creates synthetic records if needed to maintain PnL tracking.
    """
    if state_manager.current_position == "none":
        return  # No position, no need for entry records

    if len(state_manager.entry_records) > 0:
        logger.debug(f"Entry records already exist: {state_manager.entry_records}")
        return  # Entry records already exist

    logger.info("Ensuring entry records exist for current position...")

    if state_manager.current_position == "long" and "long" in state_manager.positions:
        entry_price = safe_decimal_conversion(
            state_manager.positions["long"].get("buy_price", 0)
        )
        entry_qty = safe_decimal_conversion(
            state_manager.positions["long"].get("qty", 0)
        )
        if entry_price > 0 and entry_qty > 0:
            record = {
                "side": "long",
                "price": float(entry_price),
                "qty": float(entry_qty),
                "timestamp": current_timestamp(),
                "order_id": f"synthetic_{uuid.uuid4().hex[:8]}",
            }
            await state_manager.add_entry_record(record)
            logger.info(f"Created synthetic long entry record: {record}")

    elif (
            state_manager.current_position == "short" and "short" in state_manager.positions
    ):
        entry_price = safe_decimal_conversion(
            state_manager.positions["short"].get("sell_price", 0)
        )
        entry_qty = abs(
            safe_decimal_conversion(state_manager.positions["short"].get("qty", 0))
        )
        if entry_price > 0 and entry_qty > 0:
            record = {
                "side": "short",
                "price": float(entry_price),
                "qty": float(entry_qty),
                "timestamp": current_timestamp(),
                "order_id": f"synthetic_{uuid.uuid4().hex[:8]}",
            }
            await state_manager.add_entry_record(record)
            logger.info(f"Created synthetic short entry record: {record}")

    logger.debug(
        f"Entry records after ensure_entry_records: {state_manager.entry_records}"
    )


async def validate_entry_records():
    """
    Periodically validates that entry records exist for open positions
    and creates synthetic records if needed to maintain accurate PnL tracking.
    """
    while not is_shutdown_in_progress():
        try:
            if state_manager.current_position != "none":
                # Check if we have entry records for the current position
                if (
                        not state_manager.entry_records
                        or len(state_manager.entry_records) == 0
                ):
                    logger.warning(
                        f"No entry records found for {state_manager.current_position} position during periodic validation."
                    )
                    await ensure_entry_records()
                else:
                    # Verify that entry records match the position type
                    position_side = state_manager.current_position
                    entry_sides = set(
                        record.get("side") for record in state_manager.entry_records
                    )

                    if position_side not in entry_sides:
                        logger.warning(
                            f"Entry record mismatch: Position is {position_side} but entry records are {entry_sides}"
                        )

                        # Clear inconsistent records and create a new synthetic record
                        logger.info(
                            "Clearing inconsistent entry records and creating new synthetic record"
                        )
                        await state_manager.clear_entry_records()
                        await ensure_entry_records()
                    else:
                        # Check the total quantity in entry records vs position
                        total_entry_qty = sum(
                            safe_decimal_conversion(r.get("qty", 0))
                            for r in state_manager.entry_records
                        )

                        if (
                                position_side == "long"
                                and "long" in state_manager.positions
                        ):
                            position_qty = safe_decimal_conversion(
                                state_manager.positions["long"].get("qty", 0)
                            )
                        elif (
                                position_side == "short"
                                and "short" in state_manager.positions
                        ):
                            position_qty = abs(
                                safe_decimal_conversion(
                                    state_manager.positions["short"].get("qty", 0)
                                )
                            )
                        else:
                            position_qty = Decimal("0")

                        # Allow for small tolerance in quantity differences
                        if abs(position_qty - total_entry_qty) > Decimal(
                                "0.1"
                        ):  # More than 0.1 shares difference
                            logger.warning(
                                f"Entry records quantity mismatch: Position has {position_qty} shares but entry records total {total_entry_qty} shares"
                            )

                            # Recreate entry records if the difference is significant
                            if abs(position_qty - total_entry_qty) > Decimal(
                                    "1.0"
                            ):  # More than 1 share difference
                                logger.info(
                                    "Significant quantity mismatch - recreating entry records"
                                )
                                await state_manager.clear_entry_records()
                                await ensure_entry_records()

            # Run every 5 minutes during active trading, hourly otherwise
            is_market_open = (await get_market_state())[0] == "open"
            sleep_time = 300 if is_market_open else 3600  # 5 minutes or 1 hour
            await asyncio.sleep(sleep_time)

        except Exception as e:
            logger.error(f"Error in validate_entry_records: {e}")
            await asyncio.sleep(300)  # On error, retry after 5 minutes


async def cleanup_tasks():
    """Cleanup and await background tasks during shutdown.

    This function handles the proper cancellation and awaiting of all background tasks
    during shutdown to ensure graceful termination.

    It safely checks if each task exists before attempting to cancel or await it,
    making it robust against cases where tasks may not have been initialized.

    The function is designed to be called from multiple points in the shutdown process
    and is idempotent - calling it multiple times will not cause issues.
    """
    global trading_task, persist_task, pnl_task, pnl_reconciliation_task, heartbeat_task
    global log_cleanup_task, entry_records_validation_task, state_sync_task, scaling_manager_task

    # Determine if we're in the shutdown sequence
    current_task = asyncio.current_task()
    in_shutdown_sequence = current_task and current_task.get_name() == "complete_shutdown_sequence"

    if in_shutdown_sequence:
        logger.debug("Cleanup tasks called from within shutdown sequence - using direct task cancellation")
    else:
        logger.info("Beginning cleanup of background tasks for graceful shutdown")

    # Get all tasks in the current event loop
    all_tasks = asyncio.all_tasks()
    this_task = asyncio.current_task()
    tasks_to_cancel = []

    # When called from the shutdown sequence, we'll cancel ALL tasks except ourselves
    if in_shutdown_sequence:
        # Cancel all tasks except the current one
        for task in all_tasks:
            if task is not this_task:
                task_name = task.get_name()
                if not task.done() and not task.cancelled():
                    tasks_to_cancel.append((task_name, task))
    else:
        # Standard behavior - only cancel our known background tasks
        if trading_task and not trading_task.done() and not trading_task.cancelled():
            tasks_to_cancel.append(('trading_task', trading_task))

        if persist_task and not persist_task.done() and not persist_task.cancelled():
            tasks_to_cancel.append(('persist_task', persist_task))

        if pnl_task and not pnl_task.done() and not pnl_task.cancelled():
            tasks_to_cancel.append(('pnl_task', pnl_task))

        if pnl_reconciliation_task and not pnl_reconciliation_task.done() and not pnl_reconciliation_task.cancelled():
            tasks_to_cancel.append(('pnl_reconciliation_task', pnl_reconciliation_task))

        if heartbeat_task and not heartbeat_task.done() and not heartbeat_task.cancelled():
            tasks_to_cancel.append(('heartbeat_task', heartbeat_task))

        if log_cleanup_task and not log_cleanup_task.done() and not log_cleanup_task.cancelled():
            tasks_to_cancel.append(('log_cleanup_task', log_cleanup_task))

        if entry_records_validation_task and not entry_records_validation_task.done() and not entry_records_validation_task.cancelled():
            tasks_to_cancel.append(('entry_records_validation_task', entry_records_validation_task))

        if state_sync_task and not state_sync_task.done() and not state_sync_task.cancelled():
            tasks_to_cancel.append(('state_sync_task', state_sync_task))

        if config and hasattr(config,
                              'SCALING_ENABLED') and config.SCALING_ENABLED and scaling_manager_task and not scaling_manager_task.done() and not scaling_manager_task.cancelled():
            tasks_to_cancel.append(('scaling_manager_task', scaling_manager_task))

    # First cancel all tasks
    for task_name, task in tasks_to_cancel:
        if in_shutdown_sequence:
            logger.debug(f"Force cancelling task: {task_name}")
        else:
            logger.info(f"Cancelling {task_name}")
        task.cancel()

    # For direct shutdown, we don't wait - just let the process exit
    if in_shutdown_sequence:
        num_cancelled = len(tasks_to_cancel)
        logger.info(f"✓ Task cleanup completed successfully (cancelled {num_cancelled} tasks)")
        return

    # For normal operation, await task completion with timeouts
    for task_name, task in tasks_to_cancel:
        try:
            logger.debug(f"Awaiting cancelled task: {task_name}")
            # Use a timeout to prevent hanging indefinitely on any single task
            await asyncio.wait_for(asyncio.shield(task), timeout=5)  # Reduced timeout to avoid long waits
            logger.debug(f"Task {task_name} completed")
        except asyncio.TimeoutError:
            logger.warning(f"Timeout waiting for {task_name} to complete")
        except asyncio.CancelledError:
            logger.debug(f"Task {task_name} was cancelled as expected")
        except Exception as e:
            logger.error(f"Error while awaiting {task_name}: {e}")

    logger.info("All background tasks have been properly cleaned up")


async def aggressive_extended_hours_exit(symbol, position_type, qty, max_attempts=3):
    """
    Attempts to close a position during extended hours using increasingly aggressive limit prices.

    Instead of falling back to market orders (which remain pending until market open),
    this approach uses limit orders with increasingly aggressive pricing to improve
    fill probability during extended hours.

    Args:
        symbol (str): The symbol to trade
        position_type (str): The position type ("long" or "short")
        qty (Decimal): Quantity to close
        max_attempts (int): Maximum number of attempts with increasingly aggressive pricing

    Returns:
        bool: True if successful, False otherwise
    """
    # First, cancel any existing exit orders to avoid conflicts
    close_side = "sell" if position_type == "long" else "buy"
    existing_orders = await get_active_exit_orders(symbol, close_side)

    if existing_orders:
        logger.info(f"Canceling {len(existing_orders)} existing exit orders before aggressive exit")
        for order in existing_orders:
            await cancel_order(order.id)
        # Wait briefly for cancellations to process
        await asyncio.sleep(1)

    # Check if we're in extended hours
    extended_state, _ = await get_extended_hours_state()
    is_extended_hours = extended_state in ["premarket", "afterhours"]

    if not is_extended_hours:
        logger.info("Not in extended hours - using standard exit approach")
        return False  # Let the standard approach handle it

    logger.info(f"Using aggressive extended hours exit strategy for {position_type} position")

    # Get current bid/ask
    bid, ask = await get_current_bid_ask(symbol)
    if bid <= 0 or ask <= 0:
        logger.warning("Invalid bid/ask prices for aggressive exit, falling back to current price")
        current_price = await get_current_price(symbol)
        # Set fallback bid/ask values
        if current_price > 0:
            spread = current_price * Decimal('0.001')  # Assume 0.1% spread
            bid = current_price - spread
            ask = current_price + spread
        else:
            logger.error("Unable to get valid pricing information for exit")
            return False

    # Base offset progression - each attempt uses a more aggressive price
    base_offset = config.PEGGED_ORDER_OFFSET

    for attempt in range(max_attempts):
        # Calculate an increasingly aggressive offset for each attempt
        aggression_multiplier = 1 + (attempt * 2)  # 1x, 3x, 5x, etc.
        current_offset = base_offset * Decimal(str(aggression_multiplier))

        # Calculate limit price based on position type
        if position_type == "long":
            # For long positions (selling), use a more aggressive (lower) price
            # Start slightly below ask, then move toward (or below) bid
            price_point = ask - current_offset
            # Ensure we don't go too far below market
            price_point = max(price_point, bid * Decimal("0.98"))
            limit_price = price_point.quantize(Decimal("0.01"), rounding=ROUND_HALF_UP)
        else:
            # For short positions (buying), use a more aggressive (higher) price
            # Start slightly above bid, then move toward (or above) ask
            price_point = bid + current_offset
            # Ensure we don't go too far above market
            price_point = min(price_point, ask * Decimal("1.02"))
            limit_price = price_point.quantize(Decimal("0.01"), rounding=ROUND_HALF_UP)

        logger.info(
            f"Aggressive exit attempt {attempt + 1}/{max_attempts}: "
            f"Placing {close_side.upper()} limit order for {qty} shares at ${float(limit_price)} "
            f"(Aggression: {aggression_multiplier}x)"
        )

        # Create exit order
        try:
            # Create a unique order ID
            exit_order_id = f"{BOT_ID}_exit_aggressive_{uuid.uuid4().hex[:8]}"

            # Create state machine for this order
            exit_state_machine = TradeStateMachine(
                order_id=exit_order_id,
                order_type="exit",
                symbol=symbol,
                qty=qty
            )

            # Submit the order via centralized OrderExecutor to reuse submission logic
            order = await order_executor.place_order(
                symbol=symbol,
                qty=qty,
                side=close_side,
                order_type="limit",
                limit_price=float(limit_price),
                is_close=True,
                return_order=True,
                compute_close_pnl=False,
            )
            if not order:
                raise Exception("centralized order submission failed")

            # Update state machine
            exit_state_machine.submit_trigger()
            exit_state_machine.start_pending_trigger()

            logger.info(f"Aggressive exit order placed: ID {order.id}")

            # Wait for the order to fill
            wait_time = 5 + (attempt * 2)  # Wait longer for each attempt

            # Check if order filled
            filled = await wait_for_order_fill(order.id, max_attempts=2, poll_interval=wait_time / 2)

            if filled:
                logger.info(f"Aggressive exit order filled successfully on attempt {attempt + 1}")
                exit_state_machine.fill_trigger()
                return True

            # If order didn't fill, cancel it before trying again with more aggressive pricing
            logger.info(f"Aggressive exit order not filled after {wait_time}s, cancelling and retrying")
            await cancel_order(order.id)
            exit_state_machine.cancel_trigger()

        except Exception as e:
            logger.error(f"Error placing aggressive exit order (attempt {attempt + 1}): {e}")
            # Small sleep to avoid rate limits
            await asyncio.sleep(1)

    logger.warning(f"All aggressive exit attempts failed for {position_type} position")
    return False


async def close_position(symbol, position_type, peak_price=None):
    """
    Closes the open position using either pegged limit orders (if USE_PEGGED_ORDERS=true) or market orders.
    """
    global trailing_stop, trailing_extreme, waiting_for_crossover, last_closed_side

    # Initialize PnL tracking variables
    realized_pnl = None
    capture_pct = None

    try:
        # Determine the side for the close order
        close_side = "sell" if position_type == "long" else "buy"

        # First, check for position in either direction (handle flipped positions)
        loop = asyncio.get_running_loop()
        try:
            # Direct API check to get the most accurate position data
            api_position = await loop.run_in_executor(
                None, lambda: trading_client.get_open_position(symbol)
            )

            # Check if position exists but in the opposite direction from what we expected
            if api_position is not None:
                api_position_type = api_position.side.lower()
                api_qty = abs(safe_decimal_conversion(api_position.qty))
                expected_position_type = position_type.lower()

                # If position exists but in opposite direction from what we expected
                if api_position_type != expected_position_type:
                    logger.warning(
                        f"Position direction mismatch: Expected {expected_position_type} but found {api_position_type}. "
                        f"Cleaning up internal state and considering this exit successful."
                    )
                    # Clean up internal state for the expected position type
                    await clean_up_position_state(position_type)
                    await sync_positions(force=True)
                    return True, None, None

                # Get available quantity for closing
                available_qty = safe_decimal_conversion(getattr(api_position, 'qty_available', api_position.qty))
                available_qty = abs(available_qty)

                logger.info(f"API shows {available_qty} shares available to close for {position_type} position")
                if available_qty <= 0:
                    logger.warning(f"No shares available to close for {position_type} position (qty_available=0). Checking for blocking open orders…")
                    try:
                        # Cancel any of our active exit orders that might be holding shares
                        active_exit_orders = await get_active_exit_orders(symbol, close_side)
                        if active_exit_orders:
                            for o in active_exit_orders:
                                await cancel_order(str(o.id))
                            # Give Alpaca a moment to release the shares
                            await asyncio.sleep(2)
                            # Re-fetch the position to see if qty_available has updated
                            api_position = await asyncio.get_running_loop().run_in_executor(
                                None, lambda: trading_client.get_open_position(symbol)
                            )
                            if api_position is not None:
                                available_qty = abs(safe_decimal_conversion(getattr(api_position, 'qty_available', api_position.qty)))
                                logger.info(f"Post-cancel qty_available for {symbol}: {available_qty}")
                    except Exception as e:
                        logger.warning(f"Error while cancelling blocking orders or refreshing position: {e}")

                    if available_qty <= 0:
                        # Still nothing available. Treat as already closed and clean up.
                        await clean_up_position_state(position_type)
                        await sync_positions(force=True)
                        return True, realized_pnl, capture_pct

                # Continue with the available quantity
                actual_qty = available_qty
            else:
                # No position found in API
                actual_qty = Decimal("0")

        except Exception as e:
            # If API check fails, fall back to calculated values
            logger.warning(f"Error checking position directly: {e}. Falling back to calculated values.")
            actual_qty = await calculate_actual_exit_qty(close_side)

        # Get the quantity to close from internal state for comparison
        internal_qty = await calculate_remaining_close_qty(close_side, config.SYMBOL)

        # Log any discrepancy for debugging
        if abs(actual_qty - internal_qty) > Decimal("0.01"):
            logger.warning(
                f"Position quantity discrepancy: API shows {actual_qty}, internal state shows {internal_qty}. Using API quantity."
            )

        # If no position exists according to API, clean up internal state and return
        if actual_qty <= 0:
            logger.warning(
                f"No {position_type} position found in API for {symbol} to close."
            )

            # If internal state thinks we have a position, force clean up
            if internal_qty > 0:
                logger.warning(
                    f"Internal state shows {internal_qty} shares but API shows none. Cleaning up internal state."
                )
                await clean_up_position_state(position_type)
                await sync_positions(force=True)

            return True, None, None  # Return success since there's nothing to close

        # We'll use the actual quantity from API for safety
        qty_to_close = actual_qty

        # First, ensure we have entry records for PnL calculation
        await ensure_entry_records()

        # Create a unique order ID for tracking
        order_id = f"{BOT_ID}_close_{uuid.uuid4().hex[:8]}"

        # Enhanced logging for debugging
        logger.info(
            f"Closing {position_type} position for {symbol}, qty: {qty_to_close}, USE_PEGGED_ORDERS: {config.USE_PEGGED_ORDERS}"
        )

        # Check if entry records exist and log warning if missing
        if not state_manager.entry_records:
            logger.warning(
                f"No entry records found for position {position_type}. This may affect PnL calculation."
            )
            # Try to create synthetic entry record from position data if available
            if position_type == "long" and "long" in state_manager.positions:
                entry_price = safe_decimal_conversion(
                    state_manager.positions["long"].get("buy_price", 0)
                )
                entry_qty = safe_decimal_conversion(
                    state_manager.positions["long"].get("qty", 0)
                )
                if entry_price > 0 and entry_qty > 0:
                    record = {
                        "side": "long",
                        "price": float(entry_price),
                        "qty": float(entry_qty),
                        "timestamp": current_timestamp(),
                        "order_id": f"synthetic_{uuid.uuid4().hex[:8]}",
                    }
                    await state_manager.add_entry_record(record)
                    logger.info(
                        f"Created synthetic entry record from position data: {record}"
                    )
            elif position_type == "short" and "short" in state_manager.positions:
                entry_price = safe_decimal_conversion(
                    state_manager.positions["short"].get("sell_price", 0)
                )
                entry_qty = abs(
                    safe_decimal_conversion(
                        state_manager.positions["short"].get("qty", 0)
                    )
                )
                if entry_price > 0 and entry_qty > 0:
                    record = {
                        "side": "short",
                        "price": float(entry_price),
                        "qty": float(entry_qty),
                        "timestamp": current_timestamp(),
                        "order_id": f"synthetic_{uuid.uuid4().hex[:8]}",
                    }
                    await state_manager.add_entry_record(record)
                    logger.info(
                        f"Created synthetic entry record from position data: {record}"
                    )

        # Use pegged limit orders if configured
        if config.USE_PEGGED_ORDERS:
            logger.info(
                f"Using pegged limit order for position exit (offset: {config.PEGGED_ORDER_OFFSET})"
            )

            # Create a new state machine for the exit order
            exit_order_id = f"{BOT_ID}_exit_{uuid.uuid4().hex[:8]}"
            exit_state_machine = TradeStateMachine(
                order_id=exit_order_id,
                order_type="exit",
                symbol=symbol,
                qty=qty_to_close,
            )

            # Use the place_pegged_limit_order function with appropriate parameters
            pegged_result = await place_pegged_limit_order(
                symbol=symbol,
                qty=qty_to_close,
                side=close_side,
                offset=config.PEGGED_ORDER_OFFSET,
                is_close=True,
                peak_price=peak_price,
                state_machine=exit_state_machine,
            )

            if not pegged_result:
                logger.warning(
                    f"Pegged limit order failed for {position_type} position exit. Falling back to alternative approach."
                )
                # Fall back to API close_position or market order
                use_api_fallback = True
            else:
                # Exit was successful with pegged order
                logger.info(
                    f"Successfully closed {position_type} position with pegged limit order"
                )
                use_api_fallback = False
        else:
            # If pegged orders not enabled, use API fallback directly
            use_api_fallback = True

        # API fallback (either direct Alpaca API or market order)
        if use_api_fallback:
            logger.info(f"Using Alpaca API to close position for {symbol}")
            loop = asyncio.get_running_loop()

            # Check if we're in extended hours trading
            extended_state, _ = await get_extended_hours_state()
            market_state, _ = await get_market_state()
            is_extended_hours = extended_state in ["premarket", "afterhours"]
            is_market_closed = market_state == "closed" and extended_state == "closed"

            if is_market_closed:
                logger.warning(
                    f"Market is closed. Using aggressive pegged orders to exit position."
                )
                result = await force_exit_with_pegged_orders(symbol, position_type)
                if isinstance(result, bool):
                    # Handle case where force_exit_with_pegged_orders returns just a boolean
                    return result, None, None
                return result

            if is_extended_hours and config.EXTENDED_HOURS_TRADING:
                # Try the new aggressive extended hours exit approach first
                logger.info(
                    f"Detected extended hours ({extended_state}). Using aggressive limit exit strategy."
                )
                aggressive_result = await aggressive_extended_hours_exit(
                    symbol=symbol, position_type=position_type, qty=qty_to_close
                )

                if aggressive_result:
                    logger.info(
                        f"Successfully closed position with aggressive extended hours strategy"
                    )
                    # Clean up position state and continue
                    await clean_up_position_state(position_type)
                    await sync_positions(force=True)
                    return True, realized_pnl, capture_pct
                else:
                    logger.warning(
                        f"Aggressive extended hours exit failed, trying Alpaca API"
                    )

            # Try using Alpaca's close_position API
            try:
                # Double-check that position still exists before trying to close
                position_exists = False
                try:
                    # Quick verification that position still exists
                    position_check = await loop.run_in_executor(
                        None, lambda: trading_client.get_open_position(symbol)
                    )
                    if position_check is not None:
                        position_exists = True
                        # Update the quantity in case it changed
                        new_qty = abs(safe_decimal_conversion(position_check.qty))
                        if new_qty != actual_qty:
                            logger.warning(f"Position quantity changed during exit: {actual_qty} → {new_qty}")
                            qty_to_close = new_qty
                except Exception as verify_err:
                    # If we can't verify, proceed anyway
                    if "position does not exist" in str(verify_err).lower():
                        logger.warning(f"Position {symbol} already closed, skipping API close")
                        position_exists = False
                    else:
                        # Unknown error, assume position exists
                        position_exists = True
                        logger.warning(f"Error verifying position: {verify_err}. Continuing with close attempt.")

                # Only call close_position if we believe the position still exists
                if position_exists:
                    result = await loop.run_in_executor(
                        None, lambda: trading_client.close_position(symbol)
                    )
                    logger.info(f"Position close request successful for {symbol}")
                else:
                    logger.info(f"Position {symbol} no longer exists, skipping close_position API call")

            except Exception as api_error:
                # Special handling for "insufficient qty available" error
                error_str = str(api_error).lower()
                if "insufficient qty available" in error_str:
                    logger.warning(
                        f"Insufficient quantity available error: {api_error}"
                    )

                    # Extract information from the error if possible
                    try:
                        import json

                        error_data = json.loads(str(api_error).replace("'", '"'))
                        related_orders = error_data.get("related_orders", [])
                        if related_orders:
                            logger.info(
                                f"Found related orders holding shares: {related_orders}"
                            )
                            # Cancel the related orders
                            for order_id in related_orders:
                                logger.info(f"Canceling related order: {order_id}")
                                await cancel_order(order_id)
                            # Wait briefly for cancellation to process
                            await asyncio.sleep(2)
                            # Try again with extended hours approach
                            return await close_position(
                                symbol, position_type, peak_price
                            )
                    except Exception as parse_error:
                        logger.error(f"Error parsing API error data: {parse_error}")

                # Log the API error
                if "position not found" in error_str:
                    logger.warning(
                        f"Error using Alpaca close_position API: {api_error}"
                    )
                else:
                    logger.error(f"Error using Alpaca close_position API: {api_error}")

                logger.info("Falling back to market order for position closure")

                # Fallback to market order for regular hours or aggressive limit in extended hours
                if is_extended_hours and config.EXTENDED_HOURS_TRADING:
                    # Try one more time with aggressive extended hours exit
                    logger.info(f"Retrying with aggressive extended hours exit")
                    aggressive_result = await aggressive_extended_hours_exit(
                        symbol=symbol, position_type=position_type, qty=qty_to_close
                    )

                    if aggressive_result:
                        logger.info(
                            f"Successfully closed position with aggressive extended hours strategy on retry"
                        )
                    else:
                        logger.error(
                            f"All exit attempts failed - please check position manually"
                        )
                        # Force sync to ensure state consistency
                        await sync_positions(force=True)
                        return False, None, None
                else:
                    # In regular market hours, delegate close to OrderExecutor to centralize behavior
                    logger.info(
                        "Delegating regular-hours close to OrderExecutor"
                    )
                    ok, realized_pnl, capture_pct = await order_executor.close_position(symbol, position_type)

                    if not ok:
                        logger.error("OrderExecutor close_position failed during regular-hours fallback")
                        # Force sync to ensure state consistency
                        await sync_positions(force=True)
                        return False, None, None

        # Clean up internal state
        await clean_up_position_state(position_type)

        # Force sync with Alpaca to ensure state consistency
        await sync_positions(force=True)

        logger.info(f"Successfully closed {position_type} position for {symbol}")
        return True, realized_pnl, capture_pct

    except Exception as e:
        logger.error(f"Unexpected error in close_position: {e}")
        # Use safer error logging
        logger.error(f"Error type: {type(e).__name__}")

        # Force sync to ensure state consistency
        await sync_positions(force=True)
        return False, None, None


async def clean_up_position_state(position_type):
    """Helper function to clean up internal state after position closure"""
    global trailing_stop, trailing_extreme, waiting_for_crossover, last_closed_side

    # Log state before cleanup for debugging
    logger.debug(
        f"Cleaning up position state for {position_type}. Current state: "
        + f"Position: {state_manager.current_position}, "
        + f"Entry Records: {state_manager.entry_records}, "
        + f"Positions Data: {state_manager.positions}"
    )

    # Make sure to log the realized PnL total before clearing state
    logger.info(
        f"Total cumulative realized PnL before position closure: ${float(state_manager.cumulative_realized_pnl):.2f}"
    )

    # Update internal state
    if position_type == "long":
        state_manager.positions.pop("long", None)
    elif position_type == "short":
        state_manager.positions.pop("short", None)

    state_manager.current_position = "none"

    # Clear entry records last to ensure they're available for PnL calculations
    await state_manager.clear_entry_records()
    logger.debug("Entry records cleared after position closure")

    # Reset trailing stop
    trailing_stop = None
    trailing_extreme = None

    # Update crossover state
    waiting_for_crossover = True
    last_closed_side = position_type

    # Log final state after cleanup
    logger.info(
        f"Position state cleaned up. Total cumulative realized PnL: ${float(state_manager.cumulative_realized_pnl):.2f}"
    )


if __name__ == "__main__":
    asyncio.run(main())


# The place_order function is already defined at line 4464 - removed duplicate


def get_current_price_sync(symbol):
    """Synchronous version of get_current_price.
    Uses the alpaca-py library to get the current price for a symbol.

    Args:
        symbol (str): The symbol to get the price for

    Returns:
        float: The current market price or None if unavailable
    """
    # Track API failures
    global api_failure_count

    # Use alpaca-py client library to get the latest quote
    try:
        # First try to get quote data (more accurate/real-time pricing)
        quote_request = StockLatestQuoteRequest(symbol_or_symbols=symbol)
        quote_response = historical_data_client.get_stock_latest_quote(quote_request)

        if symbol in quote_response and quote_response[symbol] is not None:
            quote = quote_response[symbol]
            # Try ask price first (most current for buys)
            if quote.ask_price > 0:
                price = float(quote.ask_price)
                logger.debug(f"Retrieved current ask price for {symbol}: ${price}")
                return price
            # Fall back to bid price
            elif quote.bid_price > 0:
                price = float(quote.bid_price)
                logger.debug(f"Retrieved current bid price for {symbol}: ${price}")
                return price

        # If quote data doesn't have valid prices, try getting the last trade
        logger.debug(f"No valid quote prices found for {symbol}, trying last trade")

        # If we can't get the ask/bid price, try the last trade price
        try:
            trade_request = StockLatestTradeRequest(symbol_or_symbols=symbol)
            trade_response = historical_data_client.get_stock_latest_trade(trade_request)

            if symbol in trade_response and trade_response[symbol] is not None:
                trade = trade_response[symbol]
                price = float(trade.price)
                logger.debug(f"Retrieved last trade price for {symbol}: ${price}")
                return price
        except Exception as e:
            logger.warning(f"Error getting trade data for {symbol}: {e}")

    except Exception as e:
        # Track API failures for circuit breaker pattern
        api_failure_count += 1
        logger.error(f"Error in get_current_price_sync for {symbol}: {e}")

    # If all methods fail, log a warning and return None instead of 0.0
    # This is more consistent with the async version's behavior
    logger.warning(f"Failed to get current price for {symbol} - all methods failed")
    return None


def calculate_exit_limit_price(side, offset):
    """Calculate the exit limit price based on the order side and offset.

    Args:
        side (str): The order side ('buy' for short exits, 'sell' for long exits)
        offset (Decimal): The offset amount to apply in dollars/cents

    Returns:
        float: The calculated limit price for the exit order
    """
    current_price = get_current_price_sync(config.SYMBOL)
    if current_price is None:
        logger.warning("Unable to get current price for limit price calculation, using fallback")
        # Fallback to position prices from state if possible
        if state_manager and state_manager.positions:
            # Try to get price based on the side
            if side.lower() == "buy" and "short" in state_manager.positions:  # Buying to close short
                # Use the original short sell price as fallback
                current_price = state_manager.positions["short"].get("sell_price", None)
                logger.debug(f"Using short position sell price as fallback: ${current_price}")
            elif side.lower() == "sell" and "long" in state_manager.positions:  # Selling to close long
                # Use the original long buy price as fallback
                current_price = state_manager.positions["long"].get("buy_price", None)
                logger.debug(f"Using long position buy price as fallback: ${current_price}")

        if current_price is None:
            logger.error("No price available for limit calculation - cannot create order")
            return None

    current_price = Decimal(str(current_price))

    # For buy orders (closing shorts), we need to add the offset (willing to pay more)
    if side.lower() == "buy":
        # Add the fixed dollar amount offset to the current price
        return float(current_price + offset)
    # For sell orders (closing longs), we need to subtract the offset (willing to accept less)
    else:
        # Subtract the fixed dollar amount offset from the current price
        return float(current_price - offset)


async def check_order_filled(order):
    loop = asyncio.get_running_loop()
    try:
        updated_order = await loop.run_in_executor(
            None, lambda: trading_client.get_order_by_id(order.id)
        )
        order_info = extract_order_info(updated_order)
        filled_qty = safe_decimal_conversion(order_info.get("filled_qty") or "0")
        total_qty = safe_decimal_conversion(order_info.get("qty") or "0")
        return total_qty == 0 or filled_qty >= total_qty
    except Exception as e:
        logger.error("Error checking fill status for order %s: %s", order.id, e)
        return False


async def check_if_order_filled(order_id):
    """Check if an order with the given ID is filled by fetching it from Alpaca.

    Args:
        order_id (str): The Alpaca order ID to check

    Returns:
        bool: True if order is filled, False otherwise
    """
    try:
        # Run the API call in a thread executor to avoid blocking
        loop = asyncio.get_running_loop()
        order = await loop.run_in_executor(
            None, lambda: trading_client.get_order_by_id(order_id)
        )

        # Check if the order is filled
        if order and order.status == "filled":
            logger.info(f"Order {order_id} is filled")
            return True
        else:
            status = order.status if order else "None"
            logger.info(f"Order {order_id} status: {status}")
            return False
    except Exception as e:
        logger.error(f"Error checking order {order_id} status: {e}")
        return False


async def graceful_exit(position_side, max_wait=2, max_graceful_attempts=1):
    """
    Attempts a rapid exit from an open position.

    For high-frequency strategies, this function allows at most one (or a few)
    graceful exit attempts (with a wait time around 1 second). If the exit order
    is not filled immediately, it triggers a forced exit by canceling any pending
    orders and resubmitting with a more aggressive offset.

    Parameters:
        position_side (str): The current position type; should be "long" or "short".
        max_wait (int): Maximum total time (in seconds) for graceful exit attempts.
        max_graceful_attempts (int): Maximum number of graceful exit attempts allowed.

    Returns:
        True when the exit (either graceful or forced) is achieved.
    """
    start_time = time.time()
    attempt = 0

    # Determine the exit order side. If we're closing a short position, we need to BUY; for long, SELL.
    side = "buy" if position_side.lower() == "short" else "sell"

    while (time.time() - start_time) < max_wait and attempt < max_graceful_attempts:
        attempt += 1
        logger.info("Graceful exit attempt %s for %s position", attempt, position_side)

        # Log available quantity before submission.
        available_qty = await calculate_actual_exit_qty(side)
        logger.debug("Available quantity for exit: %s", available_qty)

        # Submit a limit exit order with normal offset.
        order = await place_order(
            config.SYMBOL,
            available_qty,
            side=side,
            order_type="limit",
            limit_price=calculate_exit_limit_price(side, config.PEGGED_ORDER_OFFSET),
            is_close=True,
        )

        # Wait for 1 second for the order to fill (you might adjust the poll interval as needed).
        if await wait_for_order_fill(order.id, max_attempts=1, poll_interval=1.0):
            logger.info("Graceful exit order filled on attempt %s", attempt)
            return True
        else:
            logger.warning(
                "Graceful exit attempt %s did not fill within 1 second; cancelling order...",
                attempt,
            )
            await cancel_order(order.id)

    # If no graceful attempt filled the order, trigger a forced exit.
    logger.info(
        "Graceful exit attempts exceeded or time limit reached; triggering forced exit for %s position.",
        position_side,
    )

    aggressive_offset = config.PEGGED_ORDER_OFFSET * Decimal("2")
    available_qty = await calculate_actual_exit_qty(side)
    logger.info(
        "Forced exit: Available quantity is %s; using aggressive offset %s",
        available_qty,
        aggressive_offset,
    )

    forced_order = await place_order(
        config.SYMBOL,
        available_qty,
        side=side,
        order_type="limit",
        limit_price=calculate_exit_limit_price(side, aggressive_offset),
        is_close=True,
    )

    if await wait_for_order_fill(forced_order.id, max_attempts=1, poll_interval=0.5):
        logger.info("Forced exit order filled immediately.")
    else:
        logger.error("Forced exit order failed to fill; further intervention required.")

    return True


async def force_exit_position(symbol, position_type):
    """
    Emergency function to forcibly close a position using Alpaca's API directly.
    Used as a last resort during shutdown or error recovery.

    Args:
        symbol (str): The symbol to close position for
        position_type (str): The type of position ('long' or 'short')

    Returns:
        bool: True if successful, False otherwise
    """
    logger.info(
        "EMERGENCY: Force exiting %s position for %s",
        position_type.upper(),
        symbol,
    )

    try:
        # Use Alpaca's API with direct execution
        loop = asyncio.get_running_loop()

        try:
            # First try Alpaca's close_position method
            result = await loop.run_in_executor(
                None, lambda: trading_client.close_position(symbol)
            )
            logger.info(f"Emergency position closure via API successful for {symbol}")

        except Exception as api_error:
            logger.error(f"API emergency exit failed: {api_error}")
            logger.info("Attempting emergency market order instead")

            # Determine the side based on position type
            side = "sell" if position_type == "long" else "buy"

            # Get quantity from both API and local state to be safe
            try:
                api_qty = await calculate_actual_exit_qty(side)
                local_qty = await calculate_remaining_close_qty(side, config.SYMBOL)
                qty = max(api_qty, local_qty)

                if qty <= 0:
                    logger.warning(
                        f"No position quantity found for emergency exit of {symbol}"
                    )
                    return False

                # Place aggressive market order
                # Use alpaca-py MarketOrderRequest with proper enums
                from alpaca.trading.requests import MarketOrderRequest
                from alpaca.trading.enums import OrderSide, TimeInForce

                # Convert side string to OrderSide enum
                order_side = OrderSide.BUY if side.lower() == "buy" else OrderSide.SELL

                order_request = MarketOrderRequest(
                    symbol=symbol,
                    qty=float(qty),
                    side=order_side,
                    time_in_force=TimeInForce.DAY
                )

                order = await loop.run_in_executor(
                    None,
                    lambda: trading_client.submit_order(order_request)
                )
                logger.info(f"Emergency market order placed: {order.id}")

            except Exception as market_error:
                logger.error(f"Emergency market order failed: {market_error}")
                return False

        # Clear internal state regardless of API success
        # This ensures we don't try to manage a position that might be partially closed
        if position_type == "long":
            state_manager.positions.pop("long", None)
        elif position_type == "short":
            state_manager.positions.pop("short", None)

        state_manager.current_position = "none"
        await state_manager.clear_entry_records()

        # Force sync to ensure state consistency
        await sync_positions(force=True)

        return True

    except Exception as e:
        logger.error(f"Critical failure during emergency position exit: {e}")
        return False


async def validate_positions():
    """
    Validates the internal position state against Alpaca's API.
    Returns True if the internal state is consistent with the API (or there is no open position),
    False if a discrepancy is detected.
    """
    loop = asyncio.get_running_loop()
    try:
        position = await loop.run_in_executor(
            None, lambda: trading_client.get_open_position(config.SYMBOL)
        )
        # If internal state says no position and API returns a position,
        # that is a discrepancy. However, if both agree (none), then no warning.
        if state_manager.current_position == "none":
            logger.info(
                Fore.GREEN
                + "No open position detected as expected. Starting trading."
                + Style.RESET_ALL
            )
            return True
        if state_manager.current_position == "long" and position.side.lower() != "long":
            logger.warning(
                "Discrepancy: Internal state is LONG but API position side is %s.",
                position.side,
            )
            return False
        if (
                state_manager.current_position == "short"
                and position.side.lower() != "short"
        ):
            logger.warning(
                "Discrepancy: Internal state is SHORT but API position side is %s.",
                position.side,
            )
            return False
        return True
    except Exception as e:
        if "position does not exist" in str(e).lower():
            logger.info(
                Fore.GREEN
                + "No open position returned from API; updating internal state to 'none'."
                + Style.RESET_ALL
            )
            state_manager.positions = {}
            state_manager.current_position = "none"
            await state_manager.clear_entry_records()
            return True
        else:
            logger.error("Error during position validation: %s", e)
            return False


async def reconcile_state():
    """
    Reconciles the internal state with Alpaca's API by fetching all positions and updating state_manager accordingly.
    """
    global discrepancy_counter, orders_pending, trade_state_machines
    loop = asyncio.get_running_loop()
    try:
        if orders_pending:
            logger.info("Skipping state sync; pending orders: %s", list(orders_pending))
            return
        alpaca_positions = await loop.run_in_executor(
            None, lambda: trading_client.get_all_positions()
        )
        async with timeout_lock(position_lock, timeout=3):
            if not alpaca_positions:
                logger.info("API returned no open positions; clearing internal state.")
                state_manager.positions = {}
                state_manager.current_position = "none"
                await state_manager.clear_entry_records()
                orders_pending.clear()
                trade_state_machines.clear()
                discrepancy_counter = 0
                logger.info("State reconciliation complete; internal state cleared.")
                return
            new_positions = {}
            new_current_position = "none"
            for pos in alpaca_positions:
                if pos.side.lower() == "long":
                    new_positions["long"] = {
                        "qty": float(pos.qty),
                        "buy_price": float(pos.avg_entry_price),
                        "cost_basis": (
                            float(pos.cost_basis)
                            if hasattr(pos, "cost_basis")
                            else None
                        ),
                        "unrealized_pl": (
                            float(pos.unrealized_pl)
                            if hasattr(pos, "unrealized_pl")
                            else None
                        ),
                    }
                    new_current_position = "long"
                elif pos.side.lower() == "short":
                    new_positions["short"] = {
                        "qty": float(pos.qty),
                        "sell_price": float(pos.avg_entry_price),
                        "cost_basis": (
                            float(pos.cost_basis)
                            if hasattr(pos, "cost_basis")
                            else None
                        ),
                        "unrealized_pl": (
                            float(pos.unrealized_pl)
                            if hasattr(pos, "unrealized_pl")
                            else None
                        ),
                    }
                    new_current_position = "short"
            if (
                    new_current_position != state_manager.current_position
                    or positions_dicts_differ(
                state_manager.positions, new_positions, config.DISCREPANCY_TOLERANCE
            )
            ):
                discrepancy_counter += 1
                aggregated_log(
                    logger,
                    logging.WARNING,
                    "sync_state_discrepancy",
                    f"State discrepancy detected. Internal: {state_manager.positions}, API: {new_positions}. Discrepancy count: {discrepancy_counter}",
                    min_interval=STATE_SYNC_THRESHOLD,
                )
                await asyncio.sleep(
                    config.EXIT_ATTEMPT_DELAY * (2 ** (discrepancy_counter - 1))
                )
                alpaca_positions_retry = await loop.run_in_executor(
                    None, lambda: trading_client.get_all_positions()
                )
                new_positions_retry = {}
                new_current_position_retry = "none"
                for pos in alpaca_positions_retry:
                    if pos.side.lower() == "long":
                        new_positions_retry["long"] = {
                            "qty": float(pos.qty),
                            "buy_price": float(pos.avg_entry_price),
                            "cost_basis": (
                                float(pos.cost_basis)
                                if hasattr(pos, "cost_basis")
                                else None
                            ),
                            "unrealized_pl": (
                                float(pos.unrealized_pl)
                                if hasattr(pos, "unrealized_pl")
                                else None
                            ),
                        }
                        new_current_position_retry = "long"
                    elif pos.side.lower() == "short":
                        new_positions_retry["short"] = {
                            "qty": float(pos.qty),
                            "sell_price": float(pos.avg_entry_price),
                            "cost_basis": (
                                float(pos.cost_basis)
                                if hasattr(pos, "cost_basis")
                                else None
                            ),
                            "unrealized_pl": (
                                float(pos.unrealized_pl)
                                if hasattr(pos, "unrealized_pl")
                                else None
                            ),
                        }
                        new_current_position_retry = "short"
                if (
                        new_current_position_retry != state_manager.current_position
                        or positions_dicts_differ(
                    state_manager.positions,
                    new_positions_retry,
                    config.DISCREPANCY_TOLERANCE,
                )
                ):
                    aggregated_log(
                        logger,
                        logging.WARNING,
                        "sync_state_discrepancy",
                        f"State discrepancy persists after retry. Internal: {state_manager.positions}, API: {new_positions_retry}",
                        min_interval=STATE_SYNC_THRESHOLD,
                    )
                state_manager.positions = new_positions_retry
                state_manager.current_position = new_current_position_retry
                discrepancy_counter = 0
            else:
                state_manager.positions = new_positions
                state_manager.current_position = new_current_position
                discrepancy_counter = 0
            if new_current_position == "none":
                await state_manager.clear_entry_records()
            logger.info("Reconciled state with Alpaca: %s", state_manager.positions)
    except Exception as e:
        logger.error("Error during state sync: %s", e)


async def force_exit_with_pegged_orders(symbol, position_type):
    """
    Force exits a position using pegged orders with aggressive pricing.

    Args:
        symbol (str): The symbol to exit position for
        position_type (str): The position type ('long' or 'short')
    """
    logger.info(
        "Force exiting %s position for %s using pegged orders.",
        position_type.upper(),
        symbol,
    )

    # First validate the position actually exists and get accurate quantity
    close_side = "sell" if position_type == "long" else "buy"
    actual_qty = await calculate_actual_exit_qty(close_side)

    if actual_qty <= 0:
        logger.warning(f"No {position_type} position found for {symbol} to force exit.")

        # Force sync to ensure the state is consistent
        await sync_positions(force=True)

        # Clear internal state to be safe
        async with timeout_lock(position_lock, timeout=3):
            async with timeout_lock(state_lock, timeout=3):
                if state_manager.current_position == position_type:
                    logger.warning(
                        f"Clearing inconsistent position state for {position_type}"
                    )
                    state_manager.current_position = "none"
                    state_manager.positions.pop(position_type, None)
                    await state_manager.clear_entry_records()

        return True  # Return success since there's nothing to exit

    logger.info(
        f"Validated force exit quantity: {actual_qty} shares for {position_type} position"
    )

    # Use a temporary variable for the aggressive offset instead of modifying config directly
    temp_offset = config.PEGGED_ORDER_OFFSET * Decimal("2")

    # Check if we're in extended hours or if market is closed
    extended_state, _ = await get_extended_hours_state()
    market_state, _ = await get_market_state()
    is_extended_hours = extended_state in ["premarket", "afterhours"]
    is_market_closed = market_state == "closed" and extended_state == "closed"

    if position_type == "long":
        # We're using the validated actual_qty now
        qty = actual_qty

        if qty > 0:
            # Use pegged limit orders if market is closed
            if is_market_closed:
                logger.warning(
                    "Market is closed - cannot use market orders. Using pegged limit orders instead."
                )
                pegged_order_id = f"{BOT_ID}_force_exit_{uuid.uuid4().hex[:8]}"
                exit_state_machine = TradeStateMachine(
                    order_id=pegged_order_id, order_type="exit", symbol=symbol, qty=qty
                )
                success = await place_pegged_limit_order(
                    symbol=symbol,
                    qty=qty,
                    side="sell",
                    offset=temp_offset,
                    is_close=True,
                    peak_price=None,
                    state_machine=exit_state_machine,
                )
                if not success:
                    logger.error(
                        f"Failed to force exit LONG position for {symbol} with pegged orders"
                    )
            else:
                # Use place_order with market order type for immediate execution
                success = await place_order(symbol, qty, "sell", order_type="market")
                if not success:
                    logger.error(f"Failed to force exit LONG position for {symbol}")
    elif position_type == "short":
        # We're using the validated actual_qty now
        qty = actual_qty

        if qty > 0:
            # Use pegged limit orders if market is closed
            if is_market_closed:
                logger.warning(
                    "Market is closed - cannot use market orders. Using pegged limit orders instead."
                )
                pegged_order_id = f"{BOT_ID}_force_exit_{uuid.uuid4().hex[:8]}"
                exit_state_machine = TradeStateMachine(
                    order_id=pegged_order_id, order_type="exit", symbol=symbol, qty=qty
                )
                success = await place_pegged_limit_order(
                    symbol=symbol,
                    qty=qty,
                    side="buy",
                    offset=temp_offset,
                    is_close=True,
                    peak_price=None,
                    state_machine=exit_state_machine,
                )
                if not success:
                    logger.error(
                        f"Failed to force exit SHORT position for {symbol} with pegged orders"
                    )
            else:
                # Use place_order with market order type for immediate execution
                success = await place_order(symbol, qty, "buy", order_type="market")
                if not success:
                    logger.error(f"Failed to force exit SHORT position for {symbol}")

    # Regardless of the order outcome, clear internal state to prevent stuck positions
    async with timeout_lock(position_lock, timeout=3):
        async with timeout_lock(state_lock, timeout=3):
            state_manager.current_position = "none"
            state_manager.positions = {}
            await state_manager.clear_entry_records()

    # Force sync to ensure consistent state
    await sync_positions(force=True)

    logger.info(f"Force exit complete for {position_type.upper()} position")
    return True


async def record_entry(symbol, qty, price, order_id=None):
    """
    Records an entry to a position in the state manager

    Args:
        symbol (str): Trading symbol
        qty (float): Quantity of shares (positive for buy, negative for sell)
        price (float): Entry price
        order_id (str, optional): The broker order ID if available
    """
    side = "long" if qty > 0 else "short"
    record = {
        "side": side,
        "price": price,
        "qty": abs(float(qty)),
        "timestamp": current_timestamp(),
        "order_id": order_id,
    }
    await state_manager.add_entry_record(record)
    logger.debug(f"Recorded entry: {record}")
    return record
