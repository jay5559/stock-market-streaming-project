import json
import time
import requests
from google.cloud import pubsub_v1
from datetime import datetime

PROJECT_ID = "Your-Project-Id"
TOPIC_ID = "Your-Topic-Name"

publisher = pubsub_v1.PublisherClient()
topic_path = publisher.topic_path(PROJECT_ID, TOPIC_ID)

API_KEY = "PGEOYI93REDN8NBG"

stocks = ["AAPL", "MSFT", "TSLA", "NVDA", "AMZN", "IBM"]

def get_stock_price(symbol):

    url = f"https://www.alphavantage.co/query"

    params = {
        "function": "GLOBAL_QUOTE",
        "symbol": symbol,
        "apikey": API_KEY
    }

    response = requests.get(url, params=params)
    data = response.json()

    quote = data.get("Global Quote", {})

    return {
        "symbol": symbol,
        "price": float(quote.get("05. price", 0)),
        "volume": int(quote.get("06. volume", 0)),
        "event_time": datetime.utcnow().isoformat(),
        "source": "alpha_vantage"
    }

while True:

    for stock in stocks:

        try:
            stock_data = get_stock_price(stock)

            message_json = json.dumps(stock_data)
            message_bytes = message_json.encode("utf-8")

            future = publisher.publish(
                topic_path,
                data=message_bytes
            )

            print(f"Published: {stock_data}")

        except Exception as e:
            print("Error:", e)

    time.sleep(10)