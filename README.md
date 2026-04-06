# 🌡️ Real‑Time Temperature Monitor with Kafka + PySpark

A simple real‑time streaming project that simulates temperature sensor readings and flags high temperatures (`> 40°C`) using **Apache Kafka + PySpark Structured Streaming**.

## What this project does

- A Python producer sends fake `temperature` readings every 1 second to a Kafka topic.
- PySpark Structured Streaming reads from that topic and:
  - Parses JSON.
  - Flags `temperature > 40` as `is_alert = true`.
  - Prints the results in the console.

## Architecture
[Python producer]
↓
Kafka topic: temperature-readings
↓
[PySpark consumer]


## Prerequisites

- Python 3.10 or 3.11
- Apache Kafka (running locally)
- Apache Spark 3.5.0
- Java 17

## How to run

1. Start Kafka + ZooKeeper locally (in separate terminals):

   ```bash
   bin/zookeeper-server-start.sh config/zookeeper.properties
   bin/kafka-server-start.sh config/server.properties
   ```

2. Create the Kafka topic:

   ```bash
   bin/kafka-topics.sh \
     --create \
     --topic temperature-readings \
     --bootstrap-server localhost:9092 \
     --partitions 1 \
     --replication-factor 1
   ```

3. In a Python virtual environment:

   ```bash
   python3 -m venv venv
   source venv/bin/activate
   pip install kafka-python pyspark==3.5.0
   ```

4. Run the Spark consumer (in the same venv, with `JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64`):

   ```bash
   python spark_consumer.py
   ```

5. In another terminal (same venv):

   ```bash
   python producer.py
   ```

## Files

- `producer.py` – Kafka producer that sends fake temperature readings.
- `spark_consumer.py` – PySpark Structured Streaming job that reads, parses JSON, and prints alerts.
