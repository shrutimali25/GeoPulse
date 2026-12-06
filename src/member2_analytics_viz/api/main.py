"""FastAPI backend application for GeoPulse.

Serves actual pipeline analytics, retail store metrics, hourly footfall,
visit events, dwell duration statistics, cannibalization overlap metrics,
and GeoJSON spatial layers to the React + Kepler.gl dashboard.
"""

from pathlib import Path
from typing import Any, Callable, Dict, Optional
import os

from src.member2_analytics_viz.api.data_service import (
    DataArtifactFormatError,
    DataArtifactNotFoundError,
    PipelineDataService,
)
from src.member2_analytics_viz.api.schemas import (
    CannibalizationResponse,
    DevicesResponse,
    DwellDurationResponse,
    HealthResponse,
    HourlyFootfallResponse,
    OverviewKPIs,
    StoreDetailResponse,
    StoresResponse,
    VisitsResponse,
)

VALID_RISK_CATEGORIES = {"HIGH", "MEDIUM", "LOW", "NEGLIGIBLE"}
VALID_EVENT_TYPES = {"confirmed_store_visit", "catchment_presence"}


def get_data_service() -> PipelineDataService:
    """Resolve the active PipelineDataService, allowing GEOPULSE_BASE_DIR override."""
    base_dir_env = os.getenv("GEOPULSE_BASE_DIR")
    return PipelineDataService(base_dir=Path(base_dir_env) if base_dir_env else None)


try:
    from fastapi import Depends, FastAPI, HTTPException, Query
    from fastapi.middleware.cors import CORSMiddleware

    app = FastAPI(
        title="GeoPulse Mobility Analytics API",
        version="0.2.0",
        description=(
            "REST API serving hyper-local retail mobility analytics, dwell metrics, "
            "cannibalization analysis, and spatial GeoJSON layers from verified pipeline outputs."
        ),
    )

    app.add_middleware(
        CORSMiddleware,
        allow_origins=["*"],
        allow_credentials=True,
        allow_methods=["*"],
        allow_headers=["*"],
    )

    def _execute_service_call(fn: Callable[[], Any]) -> Any:
        try:
            return fn()
        except DataArtifactNotFoundError as exc:
            raise HTTPException(status_code=404, detail=str(exc)) from exc
        except DataArtifactFormatError as exc:
            raise HTTPException(status_code=500, detail=str(exc)) from exc

    @app.get("/health", response_model=HealthResponse)
    def health_check(
        service: PipelineDataService = Depends(get_data_service),
    ) -> Dict[str, Any]:
        """Health check endpoint verifying service and core artifact readiness."""
        return {
            "status": "healthy",
            "service": "GeoPulse API",
            "data_available": service.check_core_data_available(),
        }

    @app.get("/api/v1/study-zone")
    def get_study_zone(
        service: PipelineDataService = Depends(get_data_service),
    ) -> Dict[str, Any]:
        """Return study zone configuration."""
        return _execute_service_call(service.get_study_zone)

    @app.get("/api/v1/overview", response_model=OverviewKPIs)
    def get_overview(
        service: PipelineDataService = Depends(get_data_service),
    ) -> Dict[str, Any]:
        """Return top-level KPI metrics aggregated from actual pipeline outputs."""
        return _execute_service_call(service.get_overview)

    @app.get("/api/v1/stores", response_model=StoresResponse)
    def get_store_metrics(
        category: Optional[str] = Query(default=None, description="Filter by store category"),
        service: PipelineDataService = Depends(get_data_service),
    ) -> Dict[str, Any]:
        """Return store-level visit and dwell metrics."""
        stores = _execute_service_call(lambda: service.get_store_metrics(category=category))
        return {"count": len(stores), "stores": stores}

    @app.get("/api/v1/stores/{store_id}", response_model=StoreDetailResponse)
    def get_store_detail(
        store_id: str,
        service: PipelineDataService = Depends(get_data_service),
    ) -> Dict[str, Any]:
        """Return detailed analytics, visits, hourly footfall, and overlaps for one store."""
        stores = _execute_service_call(service.get_store_metrics)
        matched_store = next((s for s in stores if s["store_id"] == store_id), None)
        if matched_store is None:
            raise HTTPException(status_code=404, detail=f"Store '{store_id}' not found.")

        visits = _execute_service_call(
            lambda: service.get_visits(store_id=store_id, limit=500, offset=0)
        )
        hourly = _execute_service_call(lambda: service.get_hourly_footfall(store_id=store_id))
        cannibalization = _execute_service_call(
            lambda: service.get_cannibalization(store_id=store_id)
        )
        return {
            "store": matched_store,
            "visits": visits["visits"],
            "hourly_footfall": hourly["records"],
            "cannibalization_pairs": cannibalization["pairs"],
        }

    @app.get("/api/v1/footfall/hourly", response_model=HourlyFootfallResponse)
    def get_hourly_footfall(
        store_id: Optional[str] = Query(default=None, description="Filter by store_id"),
        hour: Optional[int] = Query(default=None, ge=0, le=23, description="UTC hour (0-23)"),
        is_peak_hour: Optional[bool] = Query(default=None, description="Filter peak hours only"),
        service: PipelineDataService = Depends(get_data_service),
    ) -> Dict[str, Any]:
        """Return hourly store footfall and GPS activity breakdown."""
        return _execute_service_call(
            lambda: service.get_hourly_footfall(
                store_id=store_id,
                hour=hour,
                is_peak_hour=is_peak_hour,
            )
        )

    @app.get("/api/v1/visits", response_model=VisitsResponse)
    def get_visits(
        store_id: Optional[str] = Query(default=None, description="Filter by store_id"),
        device_id: Optional[str] = Query(default=None, description="Filter by device_id"),
        event_type: Optional[str] = Query(
            default=None,
            description="Filter by event_type ('confirmed_store_visit' or 'catchment_presence')",
        ),
        confirmed_only: Optional[bool] = Query(
            default=None, description="True for confirmed visits only, False for transit presence"
        ),
        min_dwell_minutes: Optional[float] = Query(
            default=None, ge=0.0, description="Minimum dwell duration in minutes"
        ),
        limit: int = Query(default=100, ge=1, le=1000),
        offset: int = Query(default=0, ge=0),
        service: PipelineDataService = Depends(get_data_service),
    ) -> Dict[str, Any]:
        """Return detected store visit and catchment presence events."""
        if event_type is not None and event_type not in VALID_EVENT_TYPES:
            raise HTTPException(
                status_code=422,
                detail=f"Invalid event_type '{event_type}'. Must be one of {sorted(VALID_EVENT_TYPES)}.",
            )
        return _execute_service_call(
            lambda: service.get_visits(
                store_id=store_id,
                device_id=device_id,
                event_type=event_type,
                confirmed_only=confirmed_only,
                min_dwell_minutes=min_dwell_minutes,
                limit=limit,
                offset=offset,
            )
        )

    @app.get("/api/v1/dwell-duration", response_model=DwellDurationResponse)
    def get_dwell_duration(
        service: PipelineDataService = Depends(get_data_service),
    ) -> Dict[str, Any]:
        """Return dwell duration summary statistics and store-level breakdown."""
        return _execute_service_call(service.get_dwell_duration_analytics)

    @app.get("/api/v1/devices", response_model=DevicesResponse)
    def get_device_mobility(
        device_id: Optional[str] = Query(default=None, description="Filter by device_id"),
        service: PipelineDataService = Depends(get_data_service),
    ) -> Dict[str, Any]:
        """Return device-level mobility and dwell metrics."""
        return _execute_service_call(lambda: service.get_devices(device_id=device_id))

    @app.get("/api/v1/cannibalization", response_model=CannibalizationResponse)
    def get_cannibalization(
        risk_category: Optional[str] = Query(
            default=None,
            description="Filter by risk category (HIGH, MEDIUM, LOW, NEGLIGIBLE)",
        ),
        store_id: Optional[str] = Query(default=None, description="Filter pairs containing store_id"),
        service: PipelineDataService = Depends(get_data_service),
    ) -> Dict[str, Any]:
        """Return pairwise store cannibalization and visitor overlap metrics."""
        if risk_category is not None and risk_category.strip().upper() not in VALID_RISK_CATEGORIES:
            raise HTTPException(
                status_code=422,
                detail=(
                    f"Invalid risk_category '{risk_category}'. "
                    f"Must be one of {sorted(VALID_RISK_CATEGORIES)}."
                ),
            )
        return _execute_service_call(
            lambda: service.get_cannibalization(
                risk_category=risk_category,
                store_id=store_id,
            )
        )

    @app.get("/api/v1/spatial/stores")
    def get_spatial_stores(
        service: PipelineDataService = Depends(get_data_service),
    ) -> Dict[str, Any]:
        """Return store locations GeoJSON FeatureCollection."""
        return _execute_service_call(service.get_store_locations_geojson)

    @app.get("/api/v1/spatial/catchments")
    def get_spatial_catchments(
        service: PipelineDataService = Depends(get_data_service),
    ) -> Dict[str, Any]:
        """Return 500m store catchment polygon GeoJSON FeatureCollection."""
        return _execute_service_call(service.get_store_catchments_geojson)

    @app.get("/api/v1/spatial/gps-pings")
    def get_spatial_gps_pings(
        device_id: Optional[str] = Query(default=None, description="Filter by device_id"),
        limit: int = Query(default=500, ge=1, le=5000),
        service: PipelineDataService = Depends(get_data_service),
    ) -> Dict[str, Any]:
        """Return cleaned GPS pings as a GeoJSON FeatureCollection for map visualization."""
        return _execute_service_call(
            lambda: service.get_gps_pings_geojson(device_id=device_id, limit=limit)
        )

    @app.get("/api/v1/pipeline/status")
    def get_pipeline_status(
        service: PipelineDataService = Depends(get_data_service),
    ) -> Dict[str, Any]:
        """Return the latest end-to-end pipeline execution summary and quality audit."""
        return _execute_service_call(service.get_pipeline_status)

except ImportError:
    # Minimal stub when fastapi is not yet installed
    app = None  # type: ignore
