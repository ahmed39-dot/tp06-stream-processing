
-- Kafka Event-Time Window Aggregation

CREATE TABLE campus_events (
    eventId INT,
    studentId STRING,
    eventType STRING,
    department STRING,
    eventTime TIMESTAMP_LTZ(3),

    WATERMARK FOR eventTime
        AS eventTime - INTERVAL '30' SECOND
) WITH (
    'connector' = 'kafka',
    'topic' = 'campus-events',
    'properties.bootstrap.servers' = 'localhost:9092',
    'properties.group.id' = 'flink-campus-monitor',
    'scan.startup.mode' = 'earliest-offset',
    'format' = 'json',
    'json.timestamp-format.standard' = 'ISO-8601',
    'json.ignore-parse-errors' = 'true'
);

-- Count check-in events per department
-- using a one-minute tumbling window.

SELECT
    TUMBLE_START(
        eventTime,
        INTERVAL '1' MINUTE
    ) AS window_start,

    TUMBLE_END(
        eventTime,
        INTERVAL '1' MINUTE
    ) AS window_end,

    department,

    COUNT(*) AS checkin_count

FROM campus_events

WHERE eventType = 'check-in'

GROUP BY
    department,
    TUMBLE(eventTime, INTERVAL '1' MINUTE);
