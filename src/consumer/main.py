import os        # <-- Add this
import sys
import time
import orjson
import clickhouse_connect
from confluent_kafka import Consumer, KafkaError, KafkaException

# Configuration via Environment Variables (with local fallbacks)
KAFKA_BROKER = os.getenv('KAFKA_BROKER', 'localhost:9092')
KAFKA_TOPIC = os.getenv('KAFKA_TOPIC', 'taxi-trips')
CLICKHOUSE_HOST = os.getenv('CLICKHOUSE_HOST', 'localhost')
CLICKHOUSE_PORT = int(os.getenv('CLICKHOUSE_PORT', 8123))
CLICKHOUSE_USER = os.getenv('CLICKHOUSE_USER', 'default')
CLICKHOUSE_PASSWORD = os.getenv('CLICKHOUSE_PASSWORD', 'password123')
BATCH_SIZE = int(os.getenv('BATCH_SIZE', 10000))

def get_clickhouse_client():
    return clickhouse_connect.get_client(
        host=CLICKHOUSE_HOST, 
        port=CLICKHOUSE_PORT, 
        username=CLICKHOUSE_USER, 
        password=CLICKHOUSE_PASSWORD,
        database='velostream'
    )

def main():
    print("Connecting to ClickHouse...")
    ch_client = get_clickhouse_client()
    
    # Configure the Confluent Kafka Consumer
    conf = {
        'bootstrap.servers': KAFKA_BROKER,
        'group.id': 'velostream-etl-group',
        'auto.offset.reset': 'earliest',
        'enable.auto.commit': False, # We will manually commit after DB insert
        'fetch.min.bytes': 100000,   # Wait to fetch larger chunks of data
    }
    
    consumer = Consumer(conf)
    consumer.subscribe([KAFKA_TOPIC])
    
    print(f"Listening to Kafka topic: {KAFKA_TOPIC}...")
    
    batch_data = []
    total_processed = 0
    start_time = time.time()

    try:
        while True:
            # Poll for messages
            msg = consumer.poll(timeout=1.0)
            
            if msg is None:
                # If we have data sitting in the batch but haven't hit the limit, flush it anyway
                if len(batch_data) > 0:
                    flush_to_clickhouse(ch_client, consumer, batch_data)
                    total_processed += len(batch_data)
                    batch_data.clear()
                continue
                
            if msg.error():
                if msg.error().code() == KafkaError._PARTITION_EOF:
                    continue
                else:
                    raise KafkaException(msg.error())

            # Decode JSON using the ultra-fast orjson library
            record = orjson.loads(msg.value())
            
            # Append as a tuple matching the ClickHouse column order
            batch_data.append([
                record.get('vendor_id', 0),
                record.get('tpep_pickup_datetime', 0),
                record.get('tpep_dropoff_datetime', 0),
                record.get('trip_distance', 0.0),
                record.get('fare_amount', 0.0)
            ])

            # Trigger bulk insert when batch threshold is reached
            if len(batch_data) >= BATCH_SIZE:
                flush_to_clickhouse(ch_client, consumer, batch_data)
                total_processed += len(batch_data)
                batch_data.clear()
                
                # Calculate running throughput
                elapsed = time.time() - start_time
                tps = total_processed / elapsed
                print(f"Processed {total_processed} records. Throughput: {tps:.2f} msg/sec")

    except KeyboardInterrupt:
        print("\nShutting down consumer...")
    finally:
        # Final flush
        if len(batch_data) > 0:
            flush_to_clickhouse(ch_client, consumer, batch_data)
        consumer.close()

def flush_to_clickhouse(client, consumer, batch):
    try:
        # Perform bulk insert
        client.insert('taxi_trips', batch, column_names=[
            'vendor_id', 'tpep_pickup_datetime', 'tpep_dropoff_datetime', 
            'trip_distance', 'fare_amount'
        ])
        
        # Manually commit the Kafka offset only after successful DB write
        # This guarantees at-least-once processing semantics
        consumer.commit(asynchronous=False)
    except Exception as e:
        print(f"Failed to insert batch to ClickHouse: {e}")
        sys.exit(1)

if __name__ == '__main__':
    main()