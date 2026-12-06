-- Fails if any staged visit event has negative dwell duration or inverted entry/exit timestamps.
SELECT
    event_id,
    store_id,
    device_id,
    entry_timestamp_utc,
    exit_timestamp_utc,
    dwell_duration_minutes
FROM {{ ref('stg_store_visits') }}
WHERE dwell_duration_minutes < 0
   OR dwell_duration_seconds < 0
   OR exit_timestamp_utc < entry_timestamp_utc
