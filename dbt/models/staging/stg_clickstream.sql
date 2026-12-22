-- Raw clickstream landing (loaded from the S3 lake) -> typed staging.
-- One row per arrival (dedup happens downstream).
with source as (
    select * from {{ source('stream', 'raw_clickstream') }}
)
select
    event_id,
    event_type,
    user_id,
    cast(event_time as timestamp) as event_time,
    url,
    properties,
    cast(ingest_seq as bigint)    as ingest_seq,
    arrived_at
from source
