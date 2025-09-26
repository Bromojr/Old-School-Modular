#!/usr/bin/env python3
"""
Trading Bot Startup Script
Provides a safe way to start the trading bot with proper error handling and logging
"""

import sys
import os
import signal
import asyncio
import time
from datetime import datetime
from dotenv import load_dotenv

def setup_environment():
    """Setup environment and validate prerequisites"""
    print("Setting up environment...")
    
    # Load environment variables
    load_dotenv()
    
    # Check for required files
    required_files = ['.env', 'Config.yaml', 'trade.py']
    for file in required_files:
        if not os.path.exists(file):
            print(f"❌ Required file missing: {file}")
            return False
    
    # Check for API credentials
    api_key = os.getenv('APCA_API_KEY_ID')
    api_secret = os.getenv('APCA_API_SECRET_KEY')
    
    if not api_key or not api_secret:
        print("❌ Alpaca API credentials not found in .env file")
        return False
    
    print("✅ Environment setup complete")
    return True

def check_market_status():
    """Check if markets are open or if extended hours trading is enabled"""
    try:
        from alpaca.trading.client import TradingClient
        
        # Load credentials
        api_key = os.getenv('APCA_API_KEY_ID')
        api_secret = os.getenv('APCA_API_SECRET_KEY')
        
        # Create client
        trading_client = TradingClient(api_key, api_secret, paper=True)
        
        # Get market clock
        clock = trading_client.get_clock()
        
        print(f"📊 Market Status:")
        print(f"   Current Time: {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}")
        print(f"   Market Open: {clock.is_open}")
        print(f"   Next Open: {clock.next_open}")
        print(f"   Next Close: {clock.next_close}")
        
        return True
    except Exception as e:
        print(f"⚠️  Could not check market status: {e}")
        return True  # Continue anyway

def display_configuration():
    """Display current bot configuration"""
    try:
        import yaml
        
        with open('Config.yaml', 'r') as file:
            config = yaml.safe_load(file)
        
        trading_config = config.get('trading', {})
        
        print(f"🤖 Bot Configuration:")
        print(f"   Symbol: {trading_config.get('SYMBOL', 'N/A')}")
        print(f"   Quantity: {trading_config.get('QUANTITY', 'N/A')}")
        print(f"   Timeframe: {trading_config.get('TIMEFRAME', 'N/A')}")
        print(f"   Indicator: {trading_config.get('INDICATOR_TYPE', 'N/A')}")
        print(f"   Live Trading: {trading_config.get('LIVE', False)}")
        print(f"   Extended Hours: {trading_config.get('EXTENDED_HOURS_TRADING', False)}")
        print(f"   Scaling Enabled: {trading_config.get('SCALING_ENABLED', False)}")
        print(f"   Trailing Stop: {trading_config.get('TRAILING_STOP_ENABLED', False)}")
        
        return True
    except Exception as e:
        print(f"⚠️  Could not load configuration: {e}")
        return False

def get_user_confirmation():
    """Get user confirmation before starting the bot"""
    print("\n" + "="*60)
    print("⚠️  IMPORTANT SAFETY NOTICE")
    print("="*60)
    print("This trading bot will:")
    print("• Connect to your Alpaca paper trading account")
    print("• Execute trades based on technical indicators")
    print("• Run continuously until manually stopped")
    print("• Create log files in the 'logs' directory")
    print("\nThis is PAPER TRADING ONLY - no real money will be used.")
    print("="*60)
    
    while True:
        response = input("\nDo you want to start the trading bot? (yes/no): ").lower().strip()
        if response in ['yes', 'y']:
            return True
        elif response in ['no', 'n']:
            return False
        else:
            print("Please enter 'yes' or 'no'")

def setup_signal_handlers():
    """Setup signal handlers for graceful shutdown"""
    def signal_handler(signum, frame):
        print(f"\n🛑 Received signal {signum}. Initiating graceful shutdown...")
        # The main bot should handle its own shutdown
        sys.exit(0)
    
    signal.signal(signal.SIGINT, signal_handler)
    signal.signal(signal.SIGTERM, signal_handler)

async def run_bot():
    """Run the main trading bot"""
    try:
        print("🚀 Starting trading bot...")
        print("📝 Logs will be saved to the 'logs' directory")
        print("🛑 Press Ctrl+C to stop the bot")
        print("-" * 60)
        
        # Import and run the main bot
        import trade
        
        # The trade.py module should have its own main function or entry point
        # We'll try to call it directly
        if hasattr(trade, 'main'):
            await trade.main()
        else:
            print("❌ No main function found in trade.py")
            return False
        
    except KeyboardInterrupt:
        print("\n🛑 Bot stopped by user")
        return True
    except Exception as e:
        print(f"❌ Bot crashed with error: {e}")
        import traceback
        traceback.print_exc()
        return False

def main():
    """Main startup function"""
    print("=" * 60)
    print("🤖 ALPACA TRADING BOT STARTUP")
    print("=" * 60)
    print(f"Started at: {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}")
    print()
    
    # Setup environment
    if not setup_environment():
        print("❌ Environment setup failed. Exiting.")
        return 1
    
    # Check market status
    check_market_status()
    print()
    
    # Display configuration
    if not display_configuration():
        print("❌ Configuration check failed. Exiting.")
        return 1
    
    # Get user confirmation
    if not get_user_confirmation():
        print("👋 Startup cancelled by user.")
        return 0
    
    # Setup signal handlers
    setup_signal_handlers()
    
    # Create logs directory if it doesn't exist
    if not os.path.exists('logs'):
        os.makedirs('logs')
        print("📁 Created logs directory")
    
    # Run the bot
    try:
        success = asyncio.run(run_bot())
        if success:
            print("✅ Bot shutdown completed successfully")
            return 0
        else:
            print("❌ Bot encountered errors")
            return 1
    except Exception as e:
        print(f"❌ Failed to start bot: {e}")
        return 1

if __name__ == "__main__":
    sys.exit(main())
