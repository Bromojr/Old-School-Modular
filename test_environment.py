#!/usr/bin/env python3
"""
Environment test script for the Alpaca Trading Bot
Tests all imports and basic API connectivity
"""

import sys
import os
from dotenv import load_dotenv

def test_imports():
    """Test all required imports"""
    print("Testing imports...")
    
    try:
        # Standard library imports
        import asyncio, json, time, signal, uuid, sys, traceback, copy
        import decimal
        from datetime import datetime, timedelta, timezone
        from decimal import Decimal, ROUND_HALF_UP, getcontext, ROUND_DOWN
        from collections import deque
        from functools import wraps
        print("✓ Standard library imports successful")
        
        # Third-party imports
        import numpy as np
        import pandas as pd
        import pytz
        import logging
        from logging.handlers import TimedRotatingFileHandler
        from contextlib import asynccontextmanager
        import yaml
        from colorama import Fore, Style
        from transitions import Machine
        import requests
        import shutil
        import glob
        import random
        import math
        print("✓ Third-party library imports successful")
        
        # Alpaca imports
        from alpaca.trading.client import TradingClient
        from alpaca.trading.enums import OrderSide, OrderType, TimeInForce
        from alpaca.data.timeframe import TimeFrame, TimeFrameUnit
        from alpaca.data.historical import StockHistoricalDataClient
        from alpaca.data.requests import StockBarsRequest, StockLatestTradeRequest, StockLatestQuoteRequest
        from alpaca.trading.requests import GetCalendarRequest, MarketOrderRequest
        print("✓ Alpaca API imports successful")
        
        return True
    except ImportError as e:
        print(f"✗ Import error: {e}")
        return False

def test_environment():
    """Test environment configuration"""
    print("\nTesting environment configuration...")
    
    # Load environment variables
    load_dotenv()
    
    # Check for required environment variables
    api_key = os.getenv('APCA_API_KEY_ID')
    api_secret = os.getenv('APCA_API_SECRET_KEY')
    
    if not api_key:
        print("✗ APCA_API_KEY_ID not found in environment")
        return False
    
    if not api_secret:
        print("✗ APCA_API_SECRET_KEY not found in environment")
        return False
    
    print(f"✓ API Key ID found: {api_key[:8]}...")
    print(f"✓ API Secret found: {api_secret[:8]}...")
    
    return True

def test_config_file():
    """Test configuration file loading"""
    print("\nTesting configuration file...")
    
    try:
        import yaml
        
        if not os.path.exists('Config.yaml'):
            print("✗ Config.yaml not found")
            return False
        
        with open('Config.yaml', 'r') as file:
            config = yaml.safe_load(file)
        
        # Check for required configuration sections
        if 'trading' not in config:
            print("✗ 'trading' section not found in Config.yaml")
            return False
        
        trading_config = config['trading']
        required_keys = ['SYMBOL', 'QUANTITY', 'TIMEFRAME', 'INDICATOR_TYPE']
        
        for key in required_keys:
            if key not in trading_config:
                print(f"✗ Required key '{key}' not found in trading configuration")
                return False
        
        print(f"✓ Configuration loaded successfully")
        print(f"  - Symbol: {trading_config['SYMBOL']}")
        print(f"  - Quantity: {trading_config['QUANTITY']}")
        print(f"  - Timeframe: {trading_config['TIMEFRAME']}")
        print(f"  - Indicator: {trading_config['INDICATOR_TYPE']}")
        print(f"  - Live Trading: {trading_config.get('LIVE', False)}")
        
        return True
    except Exception as e:
        print(f"✗ Error loading configuration: {e}")
        return False

def test_alpaca_connection():
    """Test basic Alpaca API connection"""
    print("\nTesting Alpaca API connection...")
    
    try:
        from alpaca.trading.client import TradingClient
        
        # Load environment variables
        load_dotenv()
        api_key = os.getenv('APCA_API_KEY_ID')
        api_secret = os.getenv('APCA_API_SECRET_KEY')
        
        # Create trading client (paper trading)
        trading_client = TradingClient(api_key, api_secret, paper=True)
        
        # Test connection by getting account info
        account = trading_client.get_account()
        
        print(f"✓ Successfully connected to Alpaca API")
        print(f"  - Account ID: {account.id}")
        print(f"  - Account Status: {account.status}")
        print(f"  - Buying Power: ${float(account.buying_power):,.2f}")
        print(f"  - Cash: ${float(account.cash):,.2f}")
        print(f"  - Paper Trading: {account.account_number.startswith('PA')}")
        
        return True
    except Exception as e:
        print(f"✗ Error connecting to Alpaca API: {e}")
        return False

def main():
    """Main test function"""
    print("=" * 60)
    print("ALPACA TRADING BOT - ENVIRONMENT TEST")
    print("=" * 60)
    
    tests = [
        test_imports,
        test_environment,
        test_config_file,
        test_alpaca_connection
    ]
    
    results = []
    for test in tests:
        try:
            result = test()
            results.append(result)
        except Exception as e:
            print(f"✗ Test failed with exception: {e}")
            results.append(False)
    
    print("\n" + "=" * 60)
    print("TEST SUMMARY")
    print("=" * 60)
    
    if all(results):
        print("🎉 All tests passed! Environment is ready for trading.")
        return 0
    else:
        print("❌ Some tests failed. Please check the errors above.")
        return 1

if __name__ == "__main__":
    sys.exit(main())
