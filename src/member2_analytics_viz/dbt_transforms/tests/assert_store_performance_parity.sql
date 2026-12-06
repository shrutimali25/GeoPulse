-- Fails if store performance mart visit total diverges from staged store visit events.
WITH mart_sum AS (
    SELECT COALESCE(SUM(total_detected_visits), 0) AS total_mart_visits
    FROM {{ ref('fct_store_performance') }}
),
stg_sum AS (
    SELECT COUNT(*) AS total_stg_visits
    FROM {{ ref('stg_store_visits') }}
)
SELECT
    mart_sum.total_mart_visits,
    stg_sum.total_stg_visits
FROM mart_sum
CROSS JOIN stg_sum
WHERE mart_sum.total_mart_visits != stg_sum.total_stg_visits
