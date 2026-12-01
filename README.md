# TP06 — Real-Time Stream Processing
**Student:** Motaz Ounissi  
**Course:** Big Data Analytics — Master 2 AI & Data Science  
**University:** Université d'El Oued  
**Academic year:** 2026–2027

## Overview
This TP demonstrates real-time campus check-in processing with a Python Kafka producer, Apache Kafka, Apache Spark Structured Streaming, and a Flink SQL example.

## Pipeline
Python producer → Kafka topic `campus-events` (3 partitions) → Spark Structured Streaming → one-minute event-time counts by department.

## Project files
- `producer.py`: sends JSON check-in events to Kafka.
- `spark_stream.py`: reads Kafka, parses events, applies event-time windows and a 30-second watermark.
- `flink_window.sql`: equivalent one-minute TUMBLE window example for Flink SQL.
- `docker-compose.yml`: local Kafka in KRaft mode and topic initialization.
- `requirements.txt`: Python dependencies.
- `report.md`: concise report notes and oral-defense concepts.

## Requirements
- Java JDK 17
- Python 3.10+
- Docker Desktop with Docker Compose
- Apache Spark 3.5.3 (or use the matching PySpark installation)

## Run on Windows PowerShell
1. Start Docker Desktop.
2. In this project folder run `docker compose up -d`.
3. Create and activate a virtual environment:
   ```powershell
   python -m venv .venv
   .\.venv\Scripts\Activate.ps1
   pip install -r requirements.txt
   ```
4. Start Spark in one terminal:
   ```powershell
   spark-submit --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3 spark_stream.py
   ```
5. In another terminal, activate the same environment and run:
   ```powershell
   python producer.py
   ```

## Important
The repository contains the implementation and run instructions. Capture your own screenshots after running Kafka/Spark locally; screenshots are not fabricated and successful execution is not claimed until verified on your machine.
