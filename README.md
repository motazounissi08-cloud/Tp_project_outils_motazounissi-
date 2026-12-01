# TP06 — Real-Time Stream Processing

**Student:** Motaz Ounissi  
**Module:** Big Data Analytics — Master 2 AI & Data Science  
**University:** Université d'El Oued  
**Academic year:** 2026–2027

## Objective
Process campus check-in events in real time using Apache Kafka, Apache Spark Structured Streaming, and a Flink SQL window query.

## Architecture
Python Producer → Kafka topic `campus-events` (3 partitions) → Spark Structured Streaming → one-minute event-time counts by department.

## Files
- `producer.py` — generates and sends JSON check-in events.
- `spark_stream.py` — reads Kafka, parses JSON, applies event-time windows and a 30-second watermark.
- `flink_window.sql` — Flink SQL equivalent using a TUMBLE window.
- `docker-compose.yml` — local single-node Kafka in KRaft mode.
- `requirements.txt` — Python dependencies.
- `report.md` — report notes, concepts, and experiment checklist.
- `screenshots/` — put your own run evidence here.

## Requirements
Java JDK 17, Python 3.10+, Docker Desktop with Docker Compose, and Apache Spark 3.5.3.

## 1. Start Kafka
Open Docker Desktop, then run from this repository folder:
```bash
docker compose up -d
docker compose ps
```
Create the topic with 3 partitions:
```bash
docker exec tp06-kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --if-not-exists --topic campus-events --partitions 3 --replication-factor 1
docker exec tp06-kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --describe --topic campus-events
```

## 2. Install Python dependencies (PowerShell)
```powershell
python -m venv .venv
.\.venv\Scripts\Activate.ps1
python -m pip install -r requirements.txt
```
If activation is blocked, run `Set-ExecutionPolicy -Scope Process Bypass` and activate again.

## 3. Start Spark
In a terminal opened in the project folder:
```bash
spark-submit --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3 spark_stream.py
```
The Spark query uses a 1-minute tumbling event-time window, 30-second watermark, 5-second trigger, and checkpoint directory `checkpoints/campus-events`.

## 4. Send events
Open a second terminal, activate the virtual environment, and run:
```bash
python producer.py
```
Send 100 events:
```bash
python producer.py --count 100 --delay 0.1
```

## Experiments
- Change `WINDOW_DURATION` to `2 minutes`.
- Sliding window: replace the window expression with `window(col("eventTime"), "2 minutes", "1 minute")`.
- Change `WATERMARK_DELAY` to `10 seconds` or `60 seconds` and compare late-event behavior.
- Stop Spark with Ctrl+C and restart using the same checkpoint location to investigate recovery.
- Use a separate checkpoint directory for each independent streaming query.

## Flink SQL
Run `flink_window.sql` in a Flink SQL environment with the Kafka SQL connector installed and Kafka reachable at `localhost:9092`.

## Evidence and report
Capture **real screenshots** of the topic description, producer output, Spark output, and checkpoint/recovery or experiment. Add them to `screenshots/` and complete `report.md` with the results you actually observed. This repository provides the code and instructions; it does not claim that Kafka/Spark have already been executed on your computer.
