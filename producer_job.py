import pika
import yfinance as yf
from datetime import datetime
import json

STOCKS = ["TCS.NS", "INFY.NS", "RELIANCE.NS", "HDFC.NS", "ICICIBANK.NS", 
          "WIPRO.NS", "HDFCBANK.NS", "MARUTI.NS", "LT.NS", "AXISBANK.NS"]

RABBITMQ_HOST = "<YOUR_RABBITMQ_HOST>"
RABBITMQ_USER = "<YOUR_RABBITMQ_USER>"
RABBITMQ_PASSWORD = "<YOUR_RABBITMQ_PASSWORD>"

def main():
    print("Fetching live stock prices...")
    prices = {}
    
    for stock in STOCKS:
        try:
            ticker = yf.Ticker(stock)
            price = ticker.info.get('currentPrice') or ticker.info.get('regularMarketPrice')
            volume = ticker.info.get('volume', 0)
            if price:
                prices[stock] = {'price': float(price), 'volume': int(volume)}
                print(f"  {stock}: {prices[stock]['price']} (vol: {prices[stock]['volume']})")
        except Exception as e:
            print(f"  Error fetching {stock}: {e}")
    
    if not prices:
        print("ERROR: No prices fetched")
        return
    
    print(f"\nPublishing {len(prices)} prices to RabbitMQ...")
    try:
        credentials = pika.PlainCredentials(RABBITMQ_USER, RABBITMQ_PASSWORD)
        connection = pika.BlockingConnection(
            pika.ConnectionParameters(
                host=RABBITMQ_HOST,
                credentials=credentials,
                connection_attempts=3,
                retry_delay=2
            )
        )
        
        channel = connection.channel()
        channel.queue_declare(queue='stock_ticks', durable=True)
        
        timestamp = datetime.utcnow().isoformat() + 'Z'
        
        for stock, data in prices.items():
            message = json.dumps({
                'symbol': stock,
                'price': data['price'],
                'volume': data['volume'],
                'timestamp': timestamp
            })
            channel.basic_publish(
                exchange='',
                routing_key='stock_ticks',
                body=message,
                properties=pika.BasicProperties(delivery_mode=2)
            )
        
        connection.close()
        print(f"✓ Successfully published {len(prices)} prices")
    
    except Exception as e:
        print(f"ERROR: Failed to publish to RabbitMQ: {e}")
        raise

if __name__ == "__main__":
    main()
