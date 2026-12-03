# GeoPulse System Architecture

## 1. Overview
GeoPulse is a synthetic retail mobility analytics project that processes GPS data to identify store visits, mobility patterns, and cannibalization metrics.

The current pipeline uses synthetic demonstration data. It is not a production deployment and does not establish real-world accuracy.

## 2. Implemented Pipeline

GPS Generation → Validation → Preprocessing → PySpark Processing → Catchment Generation → Spatial Matching → Visit Detection → Mobility Analytics → Cannibalization Analysis → Quality Audit.

## 3. Verification Results

- 9/9 pipeline stages successful
- 96 automated tests passed
- 9/9 data quality checks passed
- 300 synthetic GPS pings
- 5 simulated devices
- 258/300 spatially matched pings (86%)

These are synthetic demonstration results, not production or real-world accuracy claims.

## 4. Supporting Components

| Component | Current Status |
|---|---|
| PySpark | Implemented |
| GeoPandas / Shapely | Implemented |
| Apache Sedona | Spatial processing with fallback |
| Airflow | DAG code available; runtime unverified |
| FastAPI | Basic endpoints |
| React / Vite | Starter interface |
| Snowflake | Loader incomplete |
| dbt | Configuration only; models pending |
| Kepler.gl | Integration pending |

## 5. Security and Privacy

The project uses synthetic device identifiers and generated location data. Real-world deployment would require additional privacy, security, and access-control safeguards.
