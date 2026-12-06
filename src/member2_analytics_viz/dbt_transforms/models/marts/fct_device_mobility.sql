WITH enriched AS (
    SELECT * FROM {{ ref('int_store_visit_enriched') }}
)
SELECT
    device_id,
    COUNT(*) AS total_detected_visits,
    SUM(confirmed_visit_flag) AS confirmed_visits,
    SUM(catchment_presence_flag) AS catchment_presence_events,
    COUNT(store_id) AS total_stores_visited,
    COUNT(DISTINCT store_id) AS unique_stores_visited,
    ROUND(SUM(dwell_duration_minutes), 2) AS total_dwell_minutes,
    ROUND(AVG(dwell_duration_minutes), 2) AS avg_dwell_minutes,
    ROUND(MIN(dwell_duration_minutes), 2) AS min_dwell_minutes,
    ROUND(MAX(dwell_duration_minutes), 2) AS max_dwell_minutes,
    MIN(entry_timestamp_utc) AS first_visit_utc,
    MAX(exit_timestamp_utc) AS last_visit_utc
FROM enriched
GROUP BY device_id
ORDER BY total_detected_visits DESC, total_dwell_minutes DESC, device_id ASC
