# Alpaca Trading Bot

A sophisticated algorithmic trading bot that uses technical indicators (MACD, TSI, or StochRSI) to execute trades on the Alpaca platform. The bot supports paper trading, extended hours trading, position scaling, and trailing stop losses.

## ⚠️ Important Notice

**This bot is configured for PAPER TRADING ONLY.** It uses Alpaca's paper trading environment to simulate trades without using real money. Always test thoroughly before considering any live trading.

## 🚀 Quick Start

### Prerequisites

- Python 3.8 or higher
- Alpaca paper trading account
- API keys from Alpaca

### Installation

1. **Clone or download this repository**
   ```bash
   cd /path/to/your/project
   ```

2. **Set up Python virtual environment**
   ```bash
   python3 -m venv trading_bot_env
   source trading_bot_env/bin/activate  # On Windows: trading_bot_env\Scripts\activate
   ```

3. **Install dependencies**
   ```bash
   pip install -r requirements.txt
   ```

4. **Configure environment variables**
   - The `.env` file contains your Alpaca API credentials
   - Make sure your API keys are correctly set:
     ```
     APCA_API_KEY_ID=your_api_key_here
     APCA_API_SECRET_KEY=your_secret_key_here
     ```

5. **Test the environment**
   ```bash
   python test_environment.py
   ```

6. **Test bot initialization**
   ```bash
   python test_bot_initialization.py
   ```

7. **Start the bot**
   ```bash
   python start_bot.py
   ```

## 📊 Current Configuration

The bot is currently configured with the following settings:

- **Symbol**: MARA (Marathon Digital Holdings)
- **Quantity**: 6,000 shares per trade
- **Timeframe**: 15-minute bars
- **Indicator**: TSI (True Strength Index)
- **Live Trading**: Disabled (Paper trading only)
- **Extended Hours**: Enabled
- **Scaling**: Disabled
- **Trailing Stop**: Disabled

## 🔧 Configuration Options

### Trading Parameters

Edit `Config.yaml` to customize the bot's behavior:

#### Basic Settings
- `SYMBOL`: Stock symbol to trade
- `QUANTITY`: Number of shares per trade
- `TIMEFRAME`: Data timeframe ("1min", "5min", "15min", "1hour", etc.)
- `LIVE`: Set to `false` for paper trading
- `EXTENDED_HOURS_TRADING`: Enable/disable extended hours trading

#### Indicator Selection
- `INDICATOR_TYPE`: Choose from "MACD", "TSI", or "RSI"

#### MACD Settings (if using MACD)
- `FAST_LENGTH`: Fast moving average period
- `SLOW_LENGTH`: Slow moving average period
- `MACD_LENGTH`: Signal line smoothing period

#### TSI Settings (if using TSI)
- `TSI_LONG`: Second-level smoothing period
- `TSI_SHORT`: First-level smoothing period
- `TSI_SIGNAL`: Signal line smoothing period

#### StochRSI Settings (if using RSI)
- `RSI_LENGTH`: RSI calculation period
- `K_PERIOD`: Stochastic K period
- `D_PERIOD`: Stochastic D period
- `OVER_BOUGHT`/`OVER_SOLD`: Overbought/oversold thresholds

### Risk Management

#### Trailing Stop Loss
- `TRAILING_STOP_ENABLED`: Enable/disable trailing stops
- `TRAILING_STOP_CENTS`: Stop loss offset in cents

#### Position Scaling
- `SCALING_ENABLED`: Enable/disable position scaling
- `SCALING_AMOUNT`: Fixed shares to add per scaling event
- `SCALING_TRIGGER_TYPE`: When to trigger scaling

#### Order Management
- `USE_PEGGED_ORDERS`: Use pegged limit orders
- `PEGGED_ORDER_OFFSET`: Price offset for pegged orders
- `PEGGED_ORDER_TIMEOUT_SEC`: Maximum wait time for order fills

## 📁 File Structure

```
├── trade.py                    # Main trading bot code
├── Config.yaml                 # Bot configuration
├── .env                        # API credentials
├── requirements.txt            # Python dependencies
├── start_bot.py               # Bot startup script
├── test_environment.py        # Environment test script
├── test_bot_initialization.py # Initialization test script
├── README.md                  # This file
├── trading_bot_env/           # Python virtual environment
└── logs/                      # Log files (created when bot runs)
```

## 📝 Logging

The bot creates detailed logs in the `logs/` directory:

- **Trade execution logs**: All buy/sell orders
- **Position changes**: Entry/exit tracking
- **PnL tracking**: Profit and loss calculations
- **Technical indicator signals**: MACD/TSI/RSI values
- **Error logs**: Any issues or exceptions

## 🛡️ Safety Features

1. **Paper Trading Only**: Configured for Alpaca's paper trading environment
2. **Position Limits**: Configurable maximum position sizes
3. **Order Timeouts**: Automatic order cancellation after timeout
4. **State Synchronization**: Regular sync with Alpaca API
5. **Graceful Shutdown**: Proper cleanup on exit
6. **Error Handling**: Comprehensive exception handling

## 🔍 Monitoring

### Real-time Monitoring
- The bot logs all activity to console and log files
- Position changes are logged with timestamps
- PnL updates are provided regularly
- Technical indicator values are displayed

### Key Metrics Tracked
- Unrealized P&L
- Realized P&L
- Position sizes
- Order fill rates
- Technical indicator signals

## ⚙️ Advanced Usage

### Running Tests
```bash
# Test environment setup
python test_environment.py

# Test bot initialization
python test_bot_initialization.py
```

### Manual Configuration
Edit `Config.yaml` to modify:
- Trading symbols
- Position sizes
- Technical indicator parameters
- Risk management settings
- Order execution preferences

### Stopping the Bot
- Press `Ctrl+C` to initiate graceful shutdown
- The bot will attempt to close any open positions
- All logs are saved before exit

## 📞 Support

For issues or questions:
1. Check the log files in the `logs/` directory
2. Verify your API credentials in `.env`
3. Ensure all tests pass before running the bot
4. Review the configuration in `Config.yaml`

## ⚖️ Disclaimer

This software is for educational and testing purposes only. Trading involves risk, and you should never trade with money you cannot afford to lose. The authors are not responsible for any financial losses incurred through the use of this software.

Always test thoroughly in paper trading mode before considering any live trading scenarios.
