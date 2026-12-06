WITH visits AS (
    SELECT * FROM {{ ref('stg_store_visits') }}
),
stores AS (
    SELECT * FROM {{ ref('stg_retail_stores') }}
)
SELECT
    v.event_id,
    v.device_id,
    v.trajectory_id,
    v.store_id,
    COALESCE(s.store_name, v.store_name) AS store_name,
    COALESCE(s.store_category, v.store_category) AS store_category,
    s.latitude AS store_latitude,
    s.longitude AS store_longitude,
    s.area_sq_meters AS catchment_area_sq_meters,
    v.entry_timestamp_utc,
    v.exit_timestamp_utc,
    v.visit_hour_utc,
    v.dwell_duration_seconds,
    v.dwell_duration_minutes,
    v.ping_count,
    v.avg_speed_mps,
    v.max_speed_mps,
    v.event_type,
    v.is_confirmed_visit,
    CASE WHEN v.is_confirmed_visit THEN 1 ELSE 0 END AS confirmed_visit_flag,
    CASE WHEN NOT v.is_confirmed_visit THEN 1 ELSE 0 END AS catchment_presence_flag,
    CASE
        WHEN v.visit_hour_utc IN (12, 13, 18, 19, 20, 21) THEN TRUE
        ELSE FALSE
    END AS is_configured_peak_hour
FROM visits v
LEFT JOIN stores s
    ON v.store_id = s.store_id
