-- Athena external table over the S3 data lake, using partition projection so no
-- MSCK / ALTER TABLE ADD PARTITION is ever needed — Athena derives partitions from the
-- key layout written by the pipeline (event_date=.../event_hour=...).

CREATE EXTERNAL TABLE IF NOT EXISTS clickstream (
    event_id        STRING,
    event_type      STRING,
    user_id         STRING,
    event_timestamp STRING,
    url             STRING,
    properties      MAP<STRING, STRING>
)
PARTITIONED BY (event_date STRING, event_hour STRING)
ROW FORMAT SERDE 'org.openx.data.jsonserde.JsonSerDe'
LOCATION 's3://your-lake-bucket/clickstream/'
TBLPROPERTIES (
    'projection.enabled'            = 'true',
    'projection.event_date.type'    = 'date',
    'projection.event_date.range'   = '2026-01-01,NOW',
    'projection.event_date.format'  = 'yyyy-MM-dd',
    'projection.event_hour.type'    = 'integer',
    'projection.event_hour.range'   = '0,23',
    'projection.event_hour.digits'  = '2',
    'storage.location.template'     = 's3://your-lake-bucket/clickstream/event_date=${event_date}/event_hour=${event_hour}/'
);

-- Partition pruning in action: this scans ONE hour of data, not the whole lake.
SELECT event_type, COUNT(*) AS n
FROM clickstream
WHERE event_date = '2026-05-01' AND event_hour = '13'
GROUP BY event_type
ORDER BY n DESC;
