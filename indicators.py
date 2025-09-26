import logging
from decimal import Decimal

import numpy as np
import pandas as pd

logger = logging.getLogger("Bot Algo")


# ---- Moving average helpers ----
def _ma(series: pd.Series, length: int, ma_type: str) -> pd.Series:
    mt = ma_type.lower()
    if mt in ("ema", "exponential"):
        return series.ewm(span=length, adjust=False).mean()
    if mt in ("wilder", "wilders"):
        return series.ewm(alpha=1 / length, adjust=False).mean()
    if mt in ("wma", "weighted"):
        weights = np.arange(1, length + 1, dtype=float)
        denom = weights.sum()
        return series.rolling(length).apply(lambda x: np.dot(x, weights) / denom, raw=True)
    if mt in ("simple", "sma"):
        return series.rolling(length).mean()
    logger.warning("Unknown moving average type '%s'. Falling back to SMA.", ma_type)
    return series.rolling(length).mean()


def rsi(series: pd.Series, length: int, ma_type: str) -> pd.Series:
    delta = series.diff()
    gain = delta.clip(lower=0)
    loss = -delta.clip(upper=0)
    avg_gain = _ma(gain, length, ma_type)
    avg_loss = _ma(loss, length, ma_type)
    rs = avg_gain / avg_loss.replace(0, np.nan)
    return 100 - (100 / (1 + rs))


# ---- TSI ----
def calculate_tsi(data: pd.DataFrame, tsi_short: int, tsi_long: int, tsi_signal: int, ma_type: str = "ema"):
    try:
        if "close" not in data.columns:
            logger.error("No close prices available for TSI calculation")
            return None
        price = data["close"]
        mom = price.diff()
        abs_m = mom.abs()
        num = _ma(_ma(mom, tsi_long, ma_type), tsi_short, ma_type)
        den = _ma(_ma(abs_m, tsi_long, ma_type), tsi_short, ma_type)
        tsi_val = 100 * num / den.replace(0, np.nan)
        tsi_signal_series = _ma(tsi_val, tsi_signal, ma_type)
        data["TSI"] = tsi_val
        data["TSI_Signal"] = tsi_signal_series
        data["TSI_Histogram"] = tsi_val - tsi_signal_series
        last_valid_tsi = tsi_val.dropna().iloc[-1] if not tsi_val.empty else np.nan
        last_valid_signal = (
            tsi_signal_series.dropna().iloc[-1] if not tsi_signal_series.empty else np.nan
        )
        if not pd.isna(last_valid_tsi) and not pd.isna(last_valid_signal):
            logger.debug(
                f"TSI calculation complete using {ma_type.upper()} MA - Latest values: TSI={last_valid_tsi:.4f}, Signal={last_valid_signal:.4f}"
            )
        return data
    except Exception as e:
        logger.error(f"Error in TSI calculation: {e}")
        return None


# ---- StochRSI ----
def calculate_stochrsi(
    data: pd.DataFrame,
    rsi_period: int,
    k_period: int,
    slowing_period: int,
    d_period: int,
    rsi_ma_method: str = "wma",
    slowing_ma_method: str = "wma",
    rsi_price: str = "close",
):
    try:
        if rsi_price not in data.columns:
            logger.error(f"No {rsi_price} prices available for StochRSI calculation, falling back to close")
            rsi_price = "close"
            if "close" not in data.columns:
                logger.error("No close prices available as fallback for StochRSI calculation")
                return None
        rsi_vals = rsi(data[rsi_price], rsi_period, rsi_ma_method)
        lowest = rsi_vals.rolling(k_period, min_periods=k_period).min()
        highest = rsi_vals.rolling(k_period, min_periods=k_period).max()
        raw = 100 * (rsi_vals - lowest) / (highest - lowest)
        k = _ma(raw, slowing_period, slowing_ma_method)
        d = _ma(k, d_period, slowing_ma_method)
        data["RSI"] = rsi_vals
        data["StochRSI_K"] = k
        data["StochRSI_D"] = d
        logger.debug(
            f"StochRSI calculated using {rsi_ma_method.upper()}/{slowing_ma_method.upper()} (RSI {rsi_period}, K {k_period}, Slowing {slowing_period}, D {d_period})"
        )
        return data
    except Exception as e:
        logger.error(f"Error in StochRSI calculation: {e}")
        return None


# ---- MACD ----
def ema(series: pd.Series, span: int) -> pd.Series:
    return series.ewm(span=span, adjust=False).mean()


def wma(series: pd.Series, span: int) -> pd.Series:
    weights = np.arange(1, span + 1, dtype=float)
    def _wma(x):
        return np.dot(x, weights) / weights.sum()
    return series.rolling(span).apply(_wma, raw=True)


def wilders_moving_average(series: pd.Series, span: int) -> pd.Series:
    return series.ewm(alpha=1 / span, adjust=False).mean()


def calculate_macd(
    data: pd.DataFrame,
    fast_length: int,
    slow_length: int,
    macd_length: int,
    average_type: str,
):
    try:
        average_type = average_type.lower()
        if average_type in ["exponential", "ema"]:
            ma_func = ema
        elif average_type in ["weighted", "wma"]:
            ma_func = wma
        elif average_type == "wilders":
            ma_func = wilders_moving_average
        elif average_type in ["simple", "sma"]:
            ma_func = lambda series, span: series.rolling(span).mean()
        else:
            logger.warning("Unknown AVERAGE_TYPE '%s'. Defaulting to EMA.", average_type)
            ma_func = ema
        fast_ma = ma_func(data["close"], fast_length)
        slow_ma = ma_func(data["close"], slow_length)
        macd_line = fast_ma - slow_ma
        signal_line = ma_func(macd_line, macd_length)
        data["MACD"] = macd_line.astype(float)
        data["Signal"] = signal_line.astype(float)
        data["Histogram"] = (macd_line - signal_line).astype(float)
        logger.info(
            "MACD calculated using %s moving average (Fast: %d, Slow: %d, Signal: %d)",
            average_type.upper(), fast_length, slow_length, macd_length
        )
        return data
    except Exception as e:
        logger.error("Error in MACD calculation: %s", e)
        return None

