WITH enriched AS (
    SELECT * FROM {{ ref('int_store_visit_enriched') }}
),
hourly_pings AS (
    SELECT
        ping_hour_utc,
        COUNT(*) AS total_gps_pings,
        COUNT(DISTINCT device_id) AS active_gps_devices
    FROM {{ ref('stg_gps_telemetry') }}
    GROUP BY ping_hour_utc
),
store_hourly AS (
    SELECT
        visit_hour_utc AS hour_of_day_utc,
        store_id,
        MAX(store_name) AS store_name,
        MAX(store_category) AS store_category,
        COUNT(*) AS visit_count,
        SUM(confirmed_visit_flag) AS confirmed_visit_count,
        COUNT(DISTINCT device_id) AS unique_devices,
        ROUND(AVG(dwell_duration_minutes), 2) AS avg_dwell_minutes
    FROM enriched
    GROUP BY visit_hour_utc, store_id
),
max_hourly AS (
    SELECT
        MAX(hour_visits) AS peak_hour_visit_volume
    FROM (
        SELECT hour_of_day_utc, SUM(visit_count) AS hour_visits
        FROM store_hourly
        GROUP BY hour_of_day_utc
    ) t
),
hourly_totals AS (
    SELECT hour_of_day_utc, SUM(visit_count) AS hour_total_visits
    FROM store_hourly
    GROUP BY hour_of_day_utc
)
SELECT
    sh.hour_of_day_utc,
    sh.store_id,
    sh.store_name,
    sh.store_category,
    sh.visit_count,
    sh.confirmed_visit_count,
    sh.unique_devices,
    sh.avg_dwell_minutes,
    COALESCE(hp.total_gps_pings, 0) AS total_gps_pings_in_hour,
    COALESCE(hp.active_gps_devices, 0) AS active_gps_devices_in_hour,
    CASE WHEN ht.hour_total_visits = mh.peak_hour_visit_volume THEN TRUE ELSE FALSE END AS is_peak_hour
FROM store_hourly sh
LEFT JOIN hourly_pings hp
    ON sh.hour_of_day_utc = hp.ping_hour_utc
LEFT JOIN hourly_totals ht
    ON sh.hour_of_day_utc = ht.hour_of_day_utc
CROSS JOIN max_hourly mh
ORDER BY sh.hour_of_day_utc ASC, sh.visit_count DESC, sh.store_id ASC
