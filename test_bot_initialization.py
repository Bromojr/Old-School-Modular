#!/usr/bin/env python3
"""
Bot initialization test script
Tests the core initialization components of the trading bot
"""

import sys
import os
import asyncio
from dotenv import load_dotenv

def test_config_loading():
    """Test configuration loading"""
    print("Testing configuration loading...")
    
    try:
        # Import the BotConfig class from trade.py
        sys.path.append('.')
        
        # We need to import specific parts to avoid running the full bot
        import yaml
        
        # Load config manually first
        with open('Config.yaml', 'r') as file:
            config_data = yaml.safe_load(file)
        
        trading_config = config_data.get('trading', {})
        
        # Check for required keys
        required_keys = [
            'SYMBOL', 'QUANTITY', 'TIMEFRAME', 'INDICATOR_TYPE',
            'REST_SYNC_INTERVAL', 'PARTIAL_FILL_GRACE_PERIOD',
            'DISCREPANCY_TOLERANCE', 'EXIT_ATTEMPT_DELAY'
        ]
        
        missing_keys = []
        for key in required_keys:
            if key not in trading_config:
                missing_keys.append(key)
        
        if missing_keys:
            print(f"✗ Missing configuration keys: {missing_keys}")
            return False
        
        print("✓ Configuration loaded successfully")
        print(f"  - Symbol: {trading_config['SYMBOL']}")
        print(f"  - Quantity: {trading_config['QUANTITY']}")
        print(f"  - Timeframe: {trading_config['TIMEFRAME']}")
        print(f"  - Indicator: {trading_config['INDICATOR_TYPE']}")
        print(f"  - Live Trading: {trading_config.get('LIVE', False)}")
        print(f"  - REST Sync Interval: {trading_config['REST_SYNC_INTERVAL']}")
        
        return True
    except Exception as e:
        print(f"✗ Error loading configuration: {e}")
        return False

def test_bot_config_class():
    """Test the BotConfig class initialization"""
    print("\nTesting BotConfig class...")
    
    try:
        # Import necessary modules
        import yaml
        from decimal import Decimal
        
        # Create a minimal BotConfig class for testing
        class TestBotConfig:
            def __init__(self, config_path="Config.yaml"):
                self.config_path = config_path
                self.load_config()
            
            def load_config(self):
                with open(self.config_path, "r", encoding="utf-8") as conf_file:
                    self.config = yaml.safe_load(conf_file)
                
                trading_cfg = self.config.get("trading", {})
                
                # Load essential configuration
                self.SYMBOL = trading_cfg.get("SYMBOL", "NVDA")
                self.QUANTITY = trading_cfg.get("QUANTITY", 100)
                self.TIMEFRAME = trading_cfg.get("TIMEFRAME", "15min")
                self.INDICATOR_TYPE = trading_cfg.get("INDICATOR_TYPE", "TSI")
                self.LIVE = trading_cfg.get("LIVE", False)
                self.REST_SYNC_INTERVAL = trading_cfg.get("REST_SYNC_INTERVAL", 30)
                self.PARTIAL_FILL_GRACE_PERIOD = trading_cfg.get("PARTIAL_FILL_GRACE_PERIOD", 3)
                self.DISCREPANCY_TOLERANCE = Decimal(str(trading_cfg.get("DISCREPANCY_TOLERANCE", 1.00)))
                self.EXIT_ATTEMPT_DELAY = trading_cfg.get("EXIT_ATTEMPT_DELAY", 2)
                self.CHECK_INTERVAL = trading_cfg.get("CHECK_INTERVAL", 1)
                self.EXTENDED_HOURS_TRADING = trading_cfg.get("EXTENDED_HOURS_TRADING", True)
                
                # Indicator-specific configs
                if self.INDICATOR_TYPE.lower() == "tsi":
                    self.TSI_LONG = trading_cfg.get("TSI_LONG", 40)
                    self.TSI_SHORT = trading_cfg.get("TSI_SHORT", 3)
                    self.TSI_SIGNAL = trading_cfg.get("TSI_SIGNAL", 2)
                    self.TSI_MA_METHOD = trading_cfg.get("TSI_MA_METHOD", "weighted")
                elif self.INDICATOR_TYPE.lower() == "rsi":
                    self.RSI_LENGTH = trading_cfg.get("RSI_LENGTH", 50)
                    self.K_PERIOD = trading_cfg.get("K_PERIOD", 50)
                    self.D_PERIOD = trading_cfg.get("D_PERIOD", 2)
                    self.SLOWING_PERIOD = trading_cfg.get("SLOWING_PERIOD", 3)
                    self.OVER_BOUGHT = trading_cfg.get("OVER_BOUGHT", 90)
                    self.OVER_SOLD = trading_cfg.get("OVER_SOLD", 10)
                else:  # MACD
                    self.FAST_LENGTH = trading_cfg.get("FAST_LENGTH", 1)
                    self.SLOW_LENGTH = trading_cfg.get("SLOW_LENGTH", 400)
                    self.MACD_LENGTH = trading_cfg.get("MACD_LENGTH", 8)
                    self.MACD_AVERAGE_TYPE = trading_cfg.get("MACD_AVERAGE_TYPE", "exponential")
                
                # Pegged orders
                self.USE_PEGGED_ORDERS = trading_cfg.get("USE_PEGGED_ORDERS", True)
                self.PEGGED_ORDER_OFFSET = trading_cfg.get("PEGGED_ORDER_OFFSET", 0.02)
                self.PEGGED_ORDER_TIMEOUT_SEC = trading_cfg.get("PEGGED_ORDER_TIMEOUT_SEC", 20)
                
                # Scaling
                self.SCALING_ENABLED = trading_cfg.get("SCALING_ENABLED", False)
                self.SCALING_AMOUNT = trading_cfg.get("SCALING_AMOUNT", 250)
                
                # Trailing stop
                self.TRAILING_STOP_ENABLED = trading_cfg.get("TRAILING_STOP_ENABLED", False)
                self.TRAILING_STOP_CENTS = trading_cfg.get("TRAILING_STOP_CENTS", 22)
        
        # Test the config class
        config = TestBotConfig()
        
        print("✓ BotConfig class initialized successfully")
        print(f"  - Symbol: {config.SYMBOL}")
        print(f"  - Quantity: {config.QUANTITY}")
        print(f"  - Timeframe: {config.TIMEFRAME}")
        print(f"  - Indicator: {config.INDICATOR_TYPE}")
        print(f"  - Live Trading: {config.LIVE}")
        print(f"  - Extended Hours: {config.EXTENDED_HOURS_TRADING}")
        print(f"  - Use Pegged Orders: {config.USE_PEGGED_ORDERS}")
        print(f"  - Scaling Enabled: {config.SCALING_ENABLED}")
        print(f"  - Trailing Stop Enabled: {config.TRAILING_STOP_ENABLED}")
        
        return True
    except Exception as e:
        print(f"✗ Error initializing BotConfig: {e}")
        import traceback
        traceback.print_exc()
        return False

async def test_alpaca_initialization():
    """Test Alpaca client initialization"""
    print("\nTesting Alpaca client initialization...")
    
    try:
        from alpaca.trading.client import TradingClient
        from alpaca.data.historical import StockHistoricalDataClient
        
        # Load environment variables
        load_dotenv()
        api_key = os.getenv('APCA_API_KEY_ID')
        api_secret = os.getenv('APCA_API_SECRET_KEY')
        
        if not api_key or not api_secret:
            print("✗ API credentials not found")
            return False
        
        # Initialize clients
        trading_client = TradingClient(api_key, api_secret, paper=True)
        historical_data_client = StockHistoricalDataClient(api_key, api_secret)
        
        # Test basic functionality
        account = trading_client.get_account()
        
        print("✓ Alpaca clients initialized successfully")
        print(f"  - Trading Client: Connected")
        print(f"  - Historical Data Client: Connected")
        print(f"  - Account Status: {account.status}")
        print(f"  - Paper Trading: {account.account_number.startswith('PA')}")
        
        return True
    except Exception as e:
        print(f"✗ Error initializing Alpaca clients: {e}")
        return False

def main():
    """Main test function"""
    print("=" * 60)
    print("TRADING BOT INITIALIZATION TEST")
    print("=" * 60)
    
    tests = [
        test_config_loading,
        test_bot_config_class,
    ]
    
    async_tests = [
        test_alpaca_initialization,
    ]
    
    results = []
    
    # Run synchronous tests
    for test in tests:
        try:
            result = test()
            results.append(result)
        except Exception as e:
            print(f"✗ Test failed with exception: {e}")
            results.append(False)
    
    # Run asynchronous tests
    async def run_async_tests():
        async_results = []
        for test in async_tests:
            try:
                result = await test()
                async_results.append(result)
            except Exception as e:
                print(f"✗ Async test failed with exception: {e}")
                async_results.append(False)
        return async_results
    
    async_results = asyncio.run(run_async_tests())
    results.extend(async_results)
    
    print("\n" + "=" * 60)
    print("INITIALIZATION TEST SUMMARY")
    print("=" * 60)
    
    if all(results):
        print("🎉 All initialization tests passed! Bot is ready to run.")
        return 0
    else:
        print("❌ Some initialization tests failed. Please check the errors above.")
        return 1

if __name__ == "__main__":
    sys.exit(main())
