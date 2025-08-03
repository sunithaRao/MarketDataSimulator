import json
import random
import time
from datetime import datetime
from kafka import KafkaProducer

producer = KafkaProducer(
    bootstrap_servers='kafka:9092',
    value_serializer=lambda v: json.dumps(v).encode('utf-8')
)

tickers = ["AAPL", "GOOG", "MSFT", "TSLA", "AMZN"]

def generate_stock_data():
    ticker = random.choice(tickers)
    bid = round(random.uniform(100, 500), 2)
    ask = round(bid + random.uniform(0.5, 2.0), 2)
    price = round((bid + ask) / 2, 2)
    volume = random.randint(100, 10000)
    timestamp = datetime.utcnow().isoformat()

    return {
        "ticker": ticker,
        "bid_price": bid,
        "ask_price": ask,
        "last_trade_price": price,
        "volume": volume,
        "timestamp": timestamp
    }

if __name__ == "__main__":
    while True:
        data = generate_stock_data()
        print(f"Sending: {data}")
        producer.send('equity_market_data', value=data)
        time.sleep(1)
