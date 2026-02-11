import pika
import snowflake.connector
import json
from datetime import datetime
import time

RABBITMQ_HOST = "<YOUR_RABBITMQ_HOST>"
RABBITMQ_USER = "<YOUR_RABBITMQ_USER>"
RABBITMQ_PASSWORD = "<YOUR_RABBITMQ_PASSWORD>"

SNOWFLAKE_ACCOUNT = "<YOUR_SNOWFLAKE_ACCOUNT>"
SNOWFLAKE_USER = "<YOUR_SNOWFLAKE_USER>"
SNOWFLAKE_PASSWORD = "<YOUR_SNOWFLAKE_PASSWORD>"
SNOWFLAKE_WAREHOUSE = "COMPUTE_WH"
SNOWFLAKE_DATABASE = "DEV_DB"
SNOWFLAKE_SCHEMA = "PUBLIC"

def main():
    print("Connecting to RabbitMQ...")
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
        
        # Collect messages with timeout
        messages = []
        start_time = time.time()
        timeout_seconds = 30
        
        def callback(ch, method, properties, body):
            messages.append(json.loads(body))
            ch.basic_ack(delivery_tag=method.delivery_tag)
        
        channel.basic_qos(prefetch_count=100)
        channel.basic_consume(queue='stock_ticks', on_message_callback=callback)
        
        print(f"Consuming messages for {timeout_seconds} seconds...")
        while (time.time() - start_time) < timeout_seconds:
            connection.process_data_events(time_limit=1)
        
        connection.close()
        
        if not messages:
            print("No messages consumed")
            return
        
        print(f"Consumed {len(messages)} messages from RabbitMQ")
        
        # Connect to Snowflake
        print("Connecting to Snowflake...")
        try:
            conn = snowflake.connector.connect(
                account=SNOWFLAKE_ACCOUNT,
                user=SNOWFLAKE_USER,
                password=SNOWFLAKE_PASSWORD,
                warehouse=SNOWFLAKE_WAREHOUSE,
                database=SNOWFLAKE_DATABASE,
                schema=SNOWFLAKE_SCHEMA,
                login_timeout=30,
                network_timeout=60
            )
            print("✓ Connected to Snowflake")
        except Exception as e:
            print(f"ERROR: Snowflake connection failed: {e}")
            raise
        
        cursor = conn.cursor()
        
        # Set warehouse
        cursor.execute("USE WAREHOUSE COMPUTE_WH")
        
        # Verify table exists
        try:
            cursor.execute("SELECT COUNT(*) FROM RAW_STOCK_TICKS LIMIT 1")
            print(f"✓ RAW_STOCK_TICKS table accessible")
        except Exception as e:
            print(f"ERROR: RAW_STOCK_TICKS table not found or not accessible: {e}")
            raise
        
        # Insert to Snowflake
        insert_query = """
            INSERT INTO RAW_STOCK_TICKS (symbol, price, volume, event_timestamp, ingest_timestamp)
            VALUES (%s, %s, %s, %s, %s)
        """
        
        rows_inserted = 0
        for msg in messages:
            try:
                cursor.execute(insert_query, (
                    msg['symbol'],
                    float(msg['price']),
                    int(msg.get('volume', 0)),
                    msg['timestamp'],
                    datetime.utcnow().isoformat()
                ))
                rows_inserted += 1
            except Exception as e:
                print(f"Error inserting {msg.get('symbol')}: {e}")
        
        conn.commit()
        cursor.close()
        conn.close()
        
        print(f"✓ Successfully inserted {rows_inserted} records into Snowflake")
    
    except Exception as e:
        print(f"ERROR: {e}")
        raise

if __name__ == "__main__":
    main()
