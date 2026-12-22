-- Incremental, idempotent fact table: one row per clickstream event_id.
--
-- SQS is at-least-once, so the same event can reach the lake twice. Same rule as
-- fct_latest_price: MERGE on the business key, keep the max ingest_seq. arrived_at is
-- carried from the source so the watermark compares arrival time with arrival time.

{{
  config(
    materialized='incremental',
    incremental_strategy='merge',
    unique_key='event_id',
    on_schema_change='append_new_columns'
  )
}}

with ranked as (
    select
        *,
        row_number() over (
            partition by event_id
            order by ingest_seq desc
        ) as rn
    from {{ ref('stg_clickstream') }}

    {% if is_incremental() %}
      -- >= so rows sharing the watermark timestamp are not skipped; MERGE makes it safe.
      where arrived_at >= (select coalesce(max(arrived_at), '1900-01-01') from {{ this }})
    {% endif %}
)

select event_id, event_type, user_id, event_time, url, properties, ingest_seq, arrived_at
from ranked
where rn = 1
