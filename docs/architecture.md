# GeoPulse System Architecture

## 1. Overview
GeoPulse is a synthetic retail mobility analytics project that processes GPS data to identify store visits, mobility patterns, and cannibalization metrics, and surfaces them via FastAPI, a React + Kepler.gl dashboard, Snowflake loader DDL/COPY tooling, dbt SQL models, and Apache Airflow orchestration.

The current pipeline uses synthetic demonstration data. It is not a production deployment and does not establish real-world accuracy.

## 2. Implemented Pipeline

GPS Generation → Validation → Preprocessing → PySpark Processing → Catchment Generation → Spatial Matching → Visit Detection → Mobility Analytics → Cannibalization Analysis → Quality Audit → FastAPI Serving & React/Kepler.gl Visualization (+ Snowflake Loader / dbt Models / Airflow DAG).

## 3. Verification Results

- 9/9 pipeline stages successful (`8/8` when running downstream from existing raw data)
- 115 automated pytest tests passed (96 core pipeline + 9 FastAPI + 6 Snowflake loader + 4 dbt model tests)
- 9/9 data quality checks passed (`100.0%` quality score)
- 300 synthetic GPS pings across 5 simulated devices
- 258/300 spatially matched pings (86%)
- React + Vite production bundle built (`vite build`, 7,157 modules) and verified in browser with Kepler.gl 3D/2D map layers (`5` stores, `5` 500m catchments, `300` GPS pings)
- `dbt parse` passed across 9 SQL models, 5 sources, and 43 schema/singular data tests
- Apache Airflow `2.10.5` (`geopulse_daily_mobility_etl`) verified in WSL Linux runtime (`airflow dags test` succeeded)

These are synthetic demonstration results, not production or real-world accuracy claims.

## 4. Supporting Components

| Component | Current Status |
|---|---|
| PySpark | Implemented & verified |
| GeoPandas / Shapely | Implemented & verified |
| Apache Sedona | Spatial processing with fallback |
| Apache Airflow | DAG executed and verified in WSL Airflow 2.10.5 runtime (`airflow dags test`) |
| FastAPI | Implemented & tested (`/overview`, `/stores`, `/footfall/hourly`, `/visits`, `/dwell-duration`, `/devices`, `/cannibalization`, `/spatial/*`, `/pipeline/status`) |
| React / Vite | Implemented & verified against live FastAPI endpoints (KPI cards, charts, filters, loading/error states) |
| Kepler.gl | Integrated & verified with actual stores, 500m catchments, and GPS pings on Carto Dark Matter MapLibre basemap |
| Snowflake | Loader implemented with env-var auth, DDL/COPY SQL, dry-run verified on real pipeline outputs (live upload awaits Snowflake account credentials) |
| dbt | 9 staging/intermediate/mart SQL models + 2 singular tests + schema tests implemented; `dbt parse` verified (`dbt run` awaits live Snowflake credentials) |

## 5. Security and Privacy

The project uses synthetic device identifiers and generated location data. Snowflake credentials and Mapbox tokens are read strictly from environment variables (never hardcoded). Real-world deployment would require additional privacy, security, and access-control safeguards.
