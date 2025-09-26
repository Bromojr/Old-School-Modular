import os
from decimal import Decimal
import yaml


class BotConfig:
    """
    Loads bot configuration from a YAML file and provides access to parameters.
    """

    def __init__(self, config_path="Config.yaml"):
        self.config_path = config_path
        self.load_config()

    def load_config(self):
        defaults = {
            "trading": {
                "SYMBOL": "NVDA",
                "QUANTITY": 100,
                "TIMEFRAME": 2,
                "CHECK_INTERVAL": 1,
                "USE_PEGGED_ORDERS": True,
                "PEGGED_ORDER_OFFSET": 0.03,
                "PEGGED_ORDER_MONITOR_INTERVAL_SEC": 1,
                "PEGGED_ORDER_TIMEOUT_SEC": 600,
                "PEGGED_ORDER_CANCEL_THRESHOLD": 0.02,
                "PEGGED_ORDER_MAX_ATTEMPTS": 10,
                "FAST_LENGTH": 3,
                "SLOW_LENGTH": 200,
                "MACD_LENGTH": 3,
                "MACD_AVERAGE_TYPE": "exponential",  # Options: "exponential", "weighted", "wilders", "simple"
                "TRAILING_STOP_ENABLED": True,
                "TRAILING_STOP_VALUE": 0.2,
                "TRAILING_STOP_CENTS": 3,
                "EXTENDED_HOURS_TRADING": True,
                "TRAILING_STOP_UPDATE_THRESHOLD": 0.01,
                "TRAILING_STOP_UPDATE_CYCLES": 3,
                "EXIT_ATTEMPT_DELAY": 3,
                "DEBUG_MODE": True,
                "INDICATOR_TYPE": "tsi",
                "TSI_SHORT": 25,
                "TSI_LONG": 13,
                "TSI_SIGNAL": 7,
                "TSI_MA_METHOD": "exponential",
                "RSI_LENGTH": 14,
                "K_PERIOD": 14,
                "D_PERIOD": 3,
                "SLOWING_PERIOD": 3,
                "RSI_AVERAGE_TYPE": "exponential",
                "AVERAGE_TYPE": "exponential",
                "OVER_SOLD": 20,
                "OVER_BOUGHT": 80,
                "STOCHRSI_TRADE_STYLE": "conventional",
                "REST_SYNC_INTERVAL": 30,
                "PARTIAL_FILL_GRACE_PERIOD": 3,
                "DISCREPANCY_TOLERANCE": 1.00,
                "SCALING_ENABLED": False,
                "SCALING_TRIGGER_TYPE": "sequential",
                "SCALING_SIZE_METHOD": "Fixed",
                "SCALING_INTERVAL_SECONDS": 15,
                "SCALING_BAR_COUNT": 1,
                "SCALING_TRIGGER_CENTS": 0.10,
                "SCALING_AMOUNT": 25,
                "SCALING_PERCENTAGE": 10.00,
            }
        }
        if not os.path.exists(self.config_path):
            with open(self.config_path, "w", encoding="utf-8") as conf_file:
                yaml.dump(defaults, conf_file)
            self.config = defaults
        else:
            with open(self.config_path, "r", encoding="utf-8") as conf_file:
                self.config = yaml.safe_load(conf_file)
        trading_cfg = self.config.get("trading", {})
        self.SYMBOL = trading_cfg.get("SYMBOL", "NVDA")
        self.QUANTITY = trading_cfg.get("QUANTITY", 100)
        self.TIMEFRAME = trading_cfg.get("TIMEFRAME", 2)
        # Store timeframe as both numeric and formatted string for alpaca-py
        self.TIMEFRAME_STR = f"{self.TIMEFRAME}min"
        self.CHECK_INTERVAL = trading_cfg.get("CHECK_INTERVAL", 1)
        self.USE_PEGGED_ORDERS = trading_cfg.get("USE_PEGGED_ORDERS", True)
        self.PEGGED_ORDER_OFFSET = Decimal(
            str(trading_cfg.get("PEGGED_ORDER_OFFSET", 0.03))
        )
        self.PEGGED_ORDER_MONITOR_INTERVAL_SEC = trading_cfg.get(
            "PEGGED_ORDER_MONITOR_INTERVAL_SEC", 1
        )
        self.PEGGED_ORDER_TIMEOUT_SEC = trading_cfg.get("PEGGED_ORDER_TIMEOUT_SEC", 600)
        self.PEGGED_ORDER_CANCEL_THRESHOLD = Decimal(
            str(trading_cfg.get("PEGGED_ORDER_CANCEL_THRESHOLD", 0.02))
        )
        self.PEGGED_ORDER_MAX_ATTEMPTS = trading_cfg.get(
            "PEGGED_ORDER_MAX_ATTEMPTS", 10
        )
        self.FAST_LENGTH = trading_cfg.get("FAST_LENGTH", 3)
        self.SLOW_LENGTH = trading_cfg.get("SLOW_LENGTH", 200)
        self.MACD_LENGTH = trading_cfg.get("MACD_LENGTH", 3)
        self.MACD_AVERAGE_TYPE = trading_cfg.get("MACD_AVERAGE_TYPE", "exponential")
        self.STOCHRSI_AVERAGE_TYPE = trading_cfg.get("STOCHRSI_AVERAGE_TYPE", "exponential")
        self.TRAILING_STOP_ENABLED = trading_cfg.get("TRAILING_STOP_ENABLED", True)
        self.TRAILING_STOP_VALUE = trading_cfg.get("TRAILING_STOP_VALUE", 0.2)
        self.TRAILING_STOP_CENTS = trading_cfg.get("TRAILING_STOP_CENTS", 3)
        self.EXTENDED_HOURS_TRADING = trading_cfg.get("EXTENDED_HOURS_TRADING", True)
        self.TRAILING_STOP_UPDATE_THRESHOLD = Decimal(
            str(trading_cfg.get("TRAILING_STOP_UPDATE_THRESHOLD", 0.01))
        )
        self.TRAILING_STOP_UPDATE_CYCLES = trading_cfg.get(
            "TRAILING_STOP_UPDATE_CYCLES", 3
        )
        self.EXIT_ATTEMPT_DELAY = trading_cfg.get("EXIT_ATTEMPT_DELAY", 3)
        self.INDICATOR_TYPE = trading_cfg.get("INDICATOR_TYPE", "tsi")
        self.TSI_SHORT = trading_cfg.get("TSI_SHORT", 25)
        self.TSI_LONG = trading_cfg.get("TSI_LONG", 13)
        self.TSI_SIGNAL = trading_cfg.get("TSI_SIGNAL", 7)
        self.TSI_MA_METHOD = trading_cfg.get("TSI_MA_METHOD", "exponential")
        self.RSI_LENGTH = trading_cfg.get("RSI_LENGTH", 14)
        self.K_PERIOD = trading_cfg.get("K_PERIOD", 14)
        self.SLOWING_PERIOD = trading_cfg.get("SLOWING_PERIOD", 3)
        self.D_PERIOD = trading_cfg.get("D_PERIOD", 3)
        self.RSI_AVERAGE_TYPE = trading_cfg.get("RSI_AVERAGE_TYPE", "exponential")
        self.STOCHRSI_AVERAGE_TYPE = trading_cfg.get("STOCHRSI_AVERAGE_TYPE", "exponential")
        self.OVER_SOLD = trading_cfg.get("OVER_SOLD", 20)
        self.OVER_BOUGHT = trading_cfg.get("OVER_BOUGHT", 80)
        self.RSI_PRICE = trading_cfg.get("RSI_PRICE", "close")
        self.STOCHRSI_DIAGNOSTIC_LOGGING = trading_cfg.get("STOCHRSI_DIAGNOSTIC_LOGGING", "on")
        self.STOCHRSI_TRADE_STYLE = trading_cfg.get(
            "STOCHRSI_TRADE_STYLE", "conventional"
        )
        self.REST_SYNC_INTERVAL = trading_cfg.get("REST_SYNC_INTERVAL", 30)
        self.PARTIAL_FILL_GRACE_PERIOD = trading_cfg.get("PARTIAL_FILL_GRACE_PERIOD", 3)
        self.DISCREPANCY_TOLERANCE = Decimal(
            str(trading_cfg.get("DISCREPANCY_TOLERANCE", 1.00))
        )
        self.SCALING_ENABLED = trading_cfg.get("SCALING_ENABLED", False)
        self.SCALING_TRIGGER_TYPE = trading_cfg.get(
            "SCALING_TRIGGER_TYPE", "sequential"
        )
        self.SCALING_SIZE_METHOD = trading_cfg.get("SCALING_SIZE_METHOD", "Fixed")
        self.SCALING_INTERVAL_SECONDS = trading_cfg.get("SCALING_INTERVAL_SECONDS", 15)
        self.SCALING_BAR_COUNT = trading_cfg.get("SCALING_BAR_COUNT", 1)
        self.SCALING_TRIGGER_CENTS = Decimal(
            str(trading_cfg.get("SCALING_TRIGGER_CENTS", 0.10))
        )
        self.SCALING_AMOUNT = Decimal(str(trading_cfg.get("SCALING_AMOUNT", 25)))
        self.SCALING_PERCENTAGE = Decimal(
            str(trading_cfg.get("SCALING_PERCENTAGE", 10.00))
        )

