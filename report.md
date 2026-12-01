# TP06 Report — Motaz Ounissi

## Objective
The objective is to demonstrate real-time processing of campus check-in events using Kafka, Spark Structured Streaming, and a Flink SQL event-time query.

## Architecture
A Python producer generates JSON events. Kafka receives them in the `campus-events` topic (3 partitions). Spark reads the topic continuously, parses JSON, and aggregates check-ins by department in one-minute event-time windows.

## Main concepts
- **Producer:** creates and publishes events.
- **Topic / partition:** Kafka message stream and its parallel subdivisions.
- **Structured Streaming:** Spark's streaming DataFrame API.
- **Event time:** timestamp when the event happened, not when Spark processed it.
- **Window:** time interval used to group events.
- **Watermark:** policy for handling late-arriving events; configured here to 30 seconds.
- **Checkpoint:** stores streaming progress/state to support recovery.
- **Tumbling window:** fixed, non-overlapping time intervals.
- **Sliding window:** overlapping intervals with a configured slide.
- **Session window:** groups activity separated by less than a defined inactivity gap.

## Late-arriving student example
If a student's event timestamp is 08:10:00 but the event reaches Spark at 08:10:20, Spark uses the event time and can include it in the 08:10 window while the watermark allows it. A record arriving beyond the watermark may be dropped from a finalized window aggregation.

## Experiments to perform
1. Run the default 1-minute window and 30-second watermark.
2. Change the window to 2 minutes.
3. Try a sliding window of 2 minutes with a 1-minute slide.
4. Compare 10-second and 60-second watermarks.
5. Stop and restart Spark with the same checkpoint location to observe recovery.
6. Send 100 events using `python producer.py --count 100 --delay 0.1`.

## Results and evidence
Insert real screenshots of the Kafka topic description, producer output, Spark console output, and checkpoint/recovery experiment. Fill in observed output and timing after running the project. No successful execution is claimed by this template.

## Conclusion
The TP illustrates a basic streaming pipeline and the role of event time, windows, watermarks, and checkpoints in processing continuous data.
