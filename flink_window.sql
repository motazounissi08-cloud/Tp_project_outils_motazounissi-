-- TP06: Flink SQL event-time aggregation (run in a Flink SQL environment
-- with the Kafka SQL connector installed and Kafka available at localhost:9092).

CREATE TABLE campus_events (
    studentId STRING,
    department STRING,
    eventType STRING,
    event_timestamp STRING,
    eventTime AS TO_TIMESTAMP(event_timestamp),
    WATERMARK FOR eventTime AS eventTime - INTERVAL '30' SECOND
) WITH (
    'connector' = 'kafka',
    'topic' = 'campus-events',
    'properties.bootstrap.servers' = 'localhost:9092',
    'properties.group.id' = 'tp06-flink-motaz',
    'scan.startup.mode' = 'earliest-offset',
    'format' = 'json',
    'json.ignore-parse-errors' = 'true'
);

SELECT
    window_start,
    window_end,
    department,
    COUNT(*) AS check_ins
FROM TABLE(
    TUMBLE(TABLE campus_events, DESCRIPTOR(eventTime), INTERVAL '1' MINUTE)
)
WHERE eventType = 'check-in'
GROUP BY window_start, window_end, department;
