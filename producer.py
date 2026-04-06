# producer.py
import time
import random
import json
from kafka import KafkaProducer

# Connect to the local Kafka broker
producer = KafkaProducer(
    bootstrap_servers='localhost:9092',
    value_serializer=lambda v: json.dumps(v).encode('utf-8')
)

print("🚀 Producer started. Sending temperature readings...")

sensor_ids = ['sensor-A', 'sensor-B', 'sensor-C']

while True:
    # Generate a fake temperature reading between 30°C and 50°C
    reading = {
        'sensor_id': random.choice(sensor_ids),
        'temperature': round(random.uniform(30.0, 50.0), 2),
        'timestamp': time.strftime('%Y-%m-%d %H:%M:%S')
    }

    # Send to the 'temperature-readings' topic
    producer.send('temperature-readings', value=reading)
    print(f"Sent: {reading}")

    time.sleep(1)  # Wait 1 second before next reading
