# Future Bot

Automated cryptocurrency market data collector and trading signal generator for **Bybit** (`BTCUSDT`), combining OHLCV candlestick pattern detection, order book snapshots, and news sentiment analysis with MongoDB persistence.

![Python](https://img.shields.io/badge/Python-3.12-3776AB?style=flat-square&logo=python&logoColor=white)
![MongoDB](https://img.shields.io/badge/MongoDB-47A248?style=flat-square&logo=mongodb&logoColor=white)
![License](https://img.shields.io/badge/License-MIT-blue?style=flat-square)

## Features

- **Market Data Fetching**: Pulls 1-minute OHLCV candles, top-50 order book levels, and real-time WebSocket streams from Bybit.
- **Pattern & Sentiment Analysis**: Detects candlestick patterns (`pattern_analysis.py`) and evaluates market news sentiment (`news_analysis.py`).
- **Signal Generation**: Combines bullish/bearish pattern scores with news sentiment thresholds to emit `BUY`, `SELL`, or `NEUTRAL` signals.
- **MongoDB Storage**: Persists fetched OHLCV and order book data for historical analysis.

## Project Structure

```text
future-bot/
├── main.py
└── trading_bot/
    ├── analysis/       # Candlestick pattern & news sentiment modules
    ├── config/         # Environment & Bybit/MongoDB configuration
    ├── data_fetcher/   # OHLCV, order book, and WebSocket fetchers
    ├── database/       # MongoDB setup & persistence helpers
    └── utils/          # Logging utilities
```

## Getting Started

1. Clone the repository:
   ```bash
   git clone https://github.com/FerryCalvin/future-bot.git
   cd future-bot
   ```
2. Create a `.env` file with your Bybit and MongoDB credentials (`BYBIT_API_KEY`, `BYBIT_SECRET_KEY`, `MONGO_URI`, `DB_NAME`, `BYBIT_BASE_URL`).
3. Install dependencies (`pandas`, `python-dotenv`, `pymongo`, `requests`, etc.) and run:
   ```bash
   python main.py
   ```

## License

This project is licensed under the [MIT License](LICENSE).
