# GeoPulse â€“ Hyper-Local Retail Mobility Analytics

[![Python Version](https://img.shields.io/badge/python-3.10%20%7C%203.11%20%7C%203.12-blue)](https://www.python.org/)
[![Apache Spark](https://img.shields.io/badge/Apache%20Spark-3.5.1-orange)](https://spark.apache.org/)
[![Apache Sedona](https://img.shields.io/badge/Apache%20Sedona-1.6.0-red)](https://sedona.apache.org/)
[![Snowflake](https://img.shields.io/badge/Snowflake-Data%20Cloud-blue)](https://www.snowflake.com/)
[![dbt](https://img.shields.io/badge/dbt-1.7%2B-FF694B)](https://www.getdbt.com/)
[![Kepler.gl](https://img.shields.io/badge/Kepler.gl-React-brightgreen)](https://kepler.gl/)
[![Airflow](https://img.shields.io/badge/Apache%20Airflow-2.8%2B-teal)](https://airflow.apache.org/)
> **Note:** Technology badges indicate tools used or planned in the project; they do not mean every integration is complete.

---

## 1. Project Overview

GeoPulse is an academic engineering project that analyzes simulated GPS mobility data to study retail foot traffic, store visits, dwell duration, mobility patterns, and store catchment overlap.

The implemented data pipeline generates synthetic GPS telemetry, validates and preprocesses records, performs spatial processing, detects visits, calculates mobility metrics, analyzes store overlap, and runs data quality checks.

**Important:** Current verification uses synthetic data, not real customer location records.

## 2. Key Objectives

- Generate synthetic GPS mobility data for multiple devices.
- Validate and preprocess GPS records.
- Process cleaned data using PySpark.
- Generate 500-metre store catchment areas.
- Match GPS pings with store catchments.
- Detect visits and transit events.
- Calculate store-level, device-level, and hourly mobility metrics.
- Analyze catchment overlap and shared visitors.
- Run automated tests and data quality checks.

## 3. Technology Stack

| Layer | Technologies | Current status |
|---|---|---|
| Programming | Python 3.12, NumPy | Implemented |
| Validation | Pydantic | Implemented |
| Data processing | PySpark, Pandas | Implemented |
| Geospatial processing | GeoPandas, Shapely, PyProj | Implemented |
| Spatial processing | Apache Sedona integration and fallback processing | Implemented |
| Storage | CSV, JSONL, GeoJSON, Parquet | Implemented |
| Testing | Pytest | Implemented (115 tests passing) |
| Orchestration | Apache Airflow | Implemented & verified in WSL Airflow 2.10.5 runtime |
| API | FastAPI | Implemented & tested (serves actual pipeline CSV/GeoJSON/JSON outputs) |
| Frontend | React, Vite | Implemented & verified (live FastAPI data, KPIs, charts, filters) |
| Visualization | Kepler.gl | Integrated & verified (stores, 500m catchments, GPS pings) |
| Data warehouse | Snowflake | Loader implemented & dry-run verified (live ingestion requires Snowflake credentials) |
| Transformations | dbt | 9 models + tests implemented & `dbt parse` verified (live `dbt run` requires Snowflake credentials) |

## 4. Architecture Overview

The currently implemented data engineering workflow:

```mermaid
flowchart TD
    A[GPS Generation] --> B[Validation]
    B --> C[Preprocessing]
    C --> D[PySpark Processing]
    D --> E[Catchment Generation]
    E --> F[Spatial Matching]
    F --> G[Visit Detection]
    G --> H[Mobility Analytics]
    H --> I[Cannibalization Analysis]
    I --> J[Data Quality Audit]
    J --> K[Execution Summary]
    K --> L[FastAPI REST Layer]
    L --> M[React + Kepler.gl Dashboard]
    K --> N[Snowflake Loader]
    N --> O[dbt Staging & Marts]
```

FastAPI, React, Kepler.gl, dbt SQL models, Airflow runtime test, and Snowflake loader dry-run/unit tests are implemented and verified; live Snowflake warehouse execution (`COPY INTO` / `dbt run`) awaits Snowflake account credentials via environment variables.

For details, see [docs/architecture.md](docs/architecture.md).

---

## 5. Engineering Roles & Module Organization

The project is structured with clear separation of engineering domains:

```
src/
â”œâ”€â”€ member1_data_eng/          <-- Data Engineering & Spatial Pipeline
â”‚   â”œâ”€â”€ generator/             <-- Synthetic GPS trajectory simulation
â”‚   â”œâ”€â”€ validation/            <-- Pydantic schema validation & quality gates
â”‚   â”œâ”€â”€ spatial_processing/    <-- PySpark & Apache Sedona spatial jobs
â”‚   â”œâ”€â”€ warehouse/             <-- Snowflake loader scaffold (incomplete)
â”‚   â””â”€â”€ orchestration/         <-- Apache Airflow DAGs
â”œâ”€â”€ member2_analytics_viz/     <-- Analytics Engineering & Visualization
â”‚   â”œâ”€â”€ dbt_transforms/        <-- dbt configuration scaffold (models pending)
â”‚   â”œâ”€â”€ api/                   <-- FastAPI basic endpoints
â”‚   â””â”€â”€ dashboard/             <-- React + Vite dashboard starter
â””â”€â”€ common/                    <-- Shared configurations, logger, and utilities
```

### Data Engineering & Spatial Analysis
- Spatial modeling, GPS trajectory simulator with noise & dwell mechanics.
- Schema validation, data contracts, and quality assertions.
- Geospatial processing, spatial matching, visit detection, and dwell-duration analysis.
- Snowflake ingestion loader implemented (`SnowflakeLoader`) with environment-variable configuration, schema DDL, internal staging/COPY SQL, and dry-run verification.
- Apache Airflow DAG (`geopulse_daily_mobility_etl`) verified in Apache Airflow 2.10.5 runtime via WSL.

### Analytics Engineering, BI & Frontend
- dbt project (`geopulse_analytics`) implemented with 4 staging views, 1 intermediate model, 4 mart tables (`fct_store_performance`, `fct_hourly_footfall`, `fct_device_mobility`, `fct_store_cannibalization`), schema tests, and singular data quality SQL tests (`dbt parse` verified).
- FastAPI REST backend (`src/member2_analytics_viz/api/main.py`) serving live pipeline metrics, hourly footfall, visits, dwell duration, cannibalization, and GeoJSON layers.
- React + Vite + Kepler.gl dashboard rendering real FastAPI metrics, interactive charts, store/visit filters, 5 store locations, 5 500m catchments, and 300 GPS pings.

---

## 6. Verification Results

Latest synthetic end-to-end verification:

| Metric | Result |
|---|---:|
| Pipeline stages | 9/9 successful |
| Automated tests | 115 passed |
| Data quality checks | 9/9 passed |
| GPS pings generated | 300 |
| Devices simulated | 5 |
| Spatially matched pings | 258/300 (86%) |

These results are from a synthetic demonstration dataset. They do not establish real-world accuracy or production readiness.

---

## 7. Directory Structure

```
GeoPulse/
â”œâ”€â”€ .github/
â”‚   â””â”€â”€ workflows/
â”‚       â””â”€â”€ ci.yml                     # Continuous integration workflow
â”œâ”€â”€ config/
â”‚   â”œâ”€â”€ base.yaml                      # Core project & study zone configuration
â”‚   â””â”€â”€ snowflake.template.env         # Snowflake credentials template
â”œâ”€â”€ data/
â”‚   â”œâ”€â”€ raw/                           # Raw simulated GPS pings (gitignored)
â”‚   â”œâ”€â”€ processed/                     # Cleaned spatial parquet files (gitignored)
â”‚   â”œâ”€â”€ spatial/                       # Store polygons & study zone GeoJSONs
â”‚   â”‚   â””â”€â”€ mall_boundaries.geojson   # Sample Koramangala retail POI polygons
â”‚   â””â”€â”€ sample/                        # Schema fixtures for unit tests
â”‚       â””â”€â”€ sample_gps_schema.json
â”œâ”€â”€ docs/
â”‚   â”œâ”€â”€ architecture.md                # System architecture specification
â”‚   â”œâ”€â”€ daily_progress.md              # Daily progress tracker & work logs
â”‚   â”œâ”€â”€ project_plan.md                # Sprint-by-sprint implementation plan
â”‚   â””â”€â”€ setup_guide.md                 # Detailed local setup & troubleshooting
â”œâ”€â”€ src/
â”‚   â”œâ”€â”€ common/                        # Shared logger & configuration loaders
â”‚   â”œâ”€â”€ member1_data_eng/              # Data engineering & spatial pipeline
â”‚   â””â”€â”€ member2_analytics_viz/         # Analytics, API and dashboard starter components
â”œâ”€â”€ tests/                             # Unit and integration test suites
â”œâ”€â”€ .env.example                       # Environment variables template
â”œâ”€â”€ .gitignore                         # Git exclusion rules
â”œâ”€â”€ pyproject.toml                     # Package & linter configuration
â”œâ”€â”€ requirements.txt                   # Lightweight core dependencies (Day 1)
â”œâ”€â”€ requirements-dev.txt               # Testing & linting tools
â”œâ”€â”€ requirements-spatial.txt           # PySpark, Sedona, GeoPandas (Phase 2)
â””â”€â”€ requirements-snowflake.txt         # Snowflake connector & dbt (Phase 3)
```

---

## 8. License
Academic Engineering Project â€“ Designed and developed for demonstration and educational purposes.
