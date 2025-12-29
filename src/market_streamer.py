"""
Market Data Streamer - Simulates real-time market data feed
Publishes to Redis for Pathway + Dashboard
"""

import os
import time
import json
import redis
import logging
from datetime import datetime
from typing import Dict, List
import random
import requests

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)


class MarketDataStreamer:
    """Streams live market data to Redis"""

    def __init__(
        self,
        redis_host: str = "redis",
        redis_port: int = 6379,
        stream_interval: int = 10,
        watchlist: List[str] = None,
    ):
        self.redis_client = None
        self.connect_redis_with_retries(redis_host, redis_port)
        self.stream_interval = stream_interval
        self.watchlist = watchlist or [
            "AAPL", "MSFT", "GOOGL", "AMZN", "TSLA",
            "NVDA", "META", "JPM", "BAC", "WFC"
        ]

        self.alpha_vantage_key = os.getenv("ALPHA_VANTAGE_API_KEY")
        self.finnhub_key = os.getenv("FINNHUB_API_KEY")

        self.price_cache = {}
        logger.info(f"Market Streamer initialized with {len(self.watchlist)} symbols")

    # ---------------------------------------------------
    # Market Data
    # ---------------------------------------------------
    def fetch_real_data(self, symbol: str) -> Dict:
        if not self.finnhub_key:
            return None

        try:
            url = f"https://finnhub.io/api/v1/quote?symbol={symbol}&token={self.finnhub_key}"
            r = requests.get(url, timeout=5)
            if r.status_code == 200:
                d = r.json()
                return {
                    "symbol": symbol,
                    "price": d.get("c", 0),
                    "change_pct": d.get("dp", 0),
                    "volume": d.get("v", 0),
                    "timestamp": datetime.utcnow().isoformat(),
                }
        except Exception as e:
            logger.warning(f"API fetch failed for {symbol}: {e}")

        return None

    def simulate_market_data(self, symbol: str) -> Dict:
        if symbol not in self.price_cache:
            self.price_cache[symbol] = {
                "AAPL": 180, "MSFT": 380, "GOOGL": 140,
                "AMZN": 145, "TSLA": 250, "NVDA": 480,
                "META": 350, "JPM": 160, "BAC": 35, "WFC": 45
            }.get(symbol, 100)

        current = self.price_cache[symbol]
        change_pct = random.gauss(0.1, 1.5)
        new_price = current * (1 + change_pct / 100)

        if random.random() < 0.15:
            spike = random.uniform(5, 20) * random.choice([-1, 1])
            change_pct += spike
            new_price = current * (1 + change_pct / 100)

        self.price_cache[symbol] = new_price

        return {
            "symbol": symbol,
            "price": round(new_price, 2),
            "change_pct": round(change_pct, 2),
            "volume": random.randint(500_000, 2_000_000),
            "sector": "Technology",
            "timestamp": datetime.utcnow().isoformat(),
        }

    # ---------------------------------------------------
    # 🔥 FIXED REDIS PUBLISHER
    # ---------------------------------------------------
    def publish_market_data(self, data: Dict):
        try:
            if not self.redis_client:
                return

            payload = json.dumps(data)

            # Pub/Sub → Pathway
            self.redis_client.publish("market_data", payload)

            # Key-Value → Streamlit Dashboard
            self.redis_client.set(
                f"market:{data['symbol']}:latest",
                payload,
                ex=60
            )

            logger.info(
                f"{data['symbol']} @ ${data['price']} ({data['change_pct']}%)"
            )
        except Exception as e:
            logger.error(f"Redis publish failed: {e}")

    # ---------------------------------------------------
    # Redis Connection
    # ---------------------------------------------------
    def connect_redis_with_retries(self, host, port, retries=12, delay=5):
        import socket

        for attempt in range(1, retries + 1):
            try:
                socket.gethostbyname(host)
                r = redis.Redis(host=host, port=port, decode_responses=True)
                r.ping()
                self.redis_client = r
                logger.info(f"Connected to Redis at {host}:{port}")
                return
            except Exception as e:
                logger.warning(f"Redis retry {attempt}/{retries}: {e}")
                time.sleep(delay)

        raise RuntimeError("Redis connection failed")

    # ---------------------------------------------------
    # Stream Loop
    # ---------------------------------------------------
    def stream_market_data(self):
        logger.info("Starting market stream...")
        while True:
            for sym in self.watchlist:
                data = self.fetch_real_data(sym) or self.simulate_market_data(sym)
                self.publish_market_data(data)
                time.sleep(0.5)

            time.sleep(self.stream_interval)


def main():
    MarketDataStreamer(
        redis_host=os.getenv("REDIS_HOST", "redis"),
        redis_port=int(os.getenv("REDIS_PORT", 6379)),
        stream_interval=int(os.getenv("STREAM_INTERVAL", 10)),
    ).stream_market_data()


if __name__ == "__main__":
    main()


