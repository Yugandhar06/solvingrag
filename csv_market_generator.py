"""
CSV Market Data Generator
Writes market updates to CSV file for Pathway monitoring
"""

import os
import csv
import time
import random
from datetime import datetime

OUTPUT_FILE = "/app/data/market_stream.csv"
SYMBOLS = ["AAPL", "MSFT", "GOOGL", "TSLA", "NVDA", "META", "JPM", "BAC", "WFC"]

def generate_market_update():
    """Generate simulated market update"""
    symbol = random.choice(SYMBOLS)
    change_pct = round(random.gauss(0, 5), 2)  # Mean 0%, std 5%
    
    # Add occasional spikes
    if random.random() < 0.2:
        change_pct = round(random.uniform(-25, 25), 2)
    
    return {
        "symbol": symbol,
        "change_pct": change_pct,
    }

def main():
    """Main loop - append market updates to CSV"""
    print(f"📊 CSV Market Generator started")
    print(f"Writing to: {OUTPUT_FILE}")
    
    # Ensure directory exists
    os.makedirs(os.path.dirname(OUTPUT_FILE), exist_ok=True)
    
    # Initialize CSV with header
    with open(OUTPUT_FILE, 'w', newline='') as f:
        writer = csv.DictWriter(f, fieldnames=['symbol', 'change_pct'])
        writer.writeheader()
    
    while True:
        update = generate_market_update()
        
        # Append to CSV
        with open(OUTPUT_FILE, 'a', newline='') as f:
            writer = csv.DictWriter(f, fieldnames=['symbol', 'change_pct'])
            writer.writerow(update)
        
        print(f"✓ {update['symbol']}: {update['change_pct']:+.2f}%")
        
        time.sleep(5)  # Update every 5 seconds

if __name__ == "__main__":
    main()