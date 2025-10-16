# Realtime Challenges - Demo Project

This archive contains a minimal, runnable demo for the Data Preprocessing, Real-Time Streaming,
Incremental CDC and In-Memory processing challenges described.

## Quick contents
- docker/docker-compose-kafka.yml  : Kafka, Zookeeper, Kafka Connect (Debezium) for local dev (docker)
- kafka_producer/producer.py       : Simple Python Kafka producer that emits JSON sensor data
- stream_processing/.../stream_processor.py : Spark Structured Streaming job demo
- stream_processing/.../preprocess_batch.py : PySpark batch preprocessing example
- cdc/debezium_connector.json     : Example Debezium connector payload (POST to Connect)
- data/sample.csv                 : Small sample data for preprocessing demo
- requirements.txt                : Python dependencies
- .gitignore

## Quick start (dev)
1. Start Docker-based Kafka stack:
   cd docker && docker compose up -d
2. Create Python venv and install deps:
   python -m venv .venv
   source .venv/bin/activate   # or .venv\Scripts\activate on Windows
   pip install -r requirements.txt
3. Run the producer:
   python kafka_producer/producer.py
4. Run Spark Structured Streaming job (requires local Spark):
   spark-submit stream_processing/spark_structured_streaming/stream_processor.py
5. Run batch preprocessing example:
   spark-submit stream_processing/spark_structured_streaming/preprocess_batch.py

## Notes
- This is a demo scaffold. For production-grade setups, harden configs, use secure images and storage,
  and configure network ports properly.
