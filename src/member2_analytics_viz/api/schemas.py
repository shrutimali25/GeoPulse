"""Pydantic response schemas for the GeoPulse FastAPI backend."""

from typing import Any, Dict, List, Optional
from pydantic import BaseModel, Field


class HealthResponse(BaseModel):
    status: str
    service: str
    data_available: bool = True


class OverviewKPIs(BaseModel):
    study_zone_id: str
    study_zone_name: str
    city: str
    total_gps_pings: int
    valid_gps_pings: int
    spatially_matched_pings: int
    spatial_match_percentage: float
    unique_devices: int
    unique_stores: int
    total_detected_visits: int
    confirmed_visits: int
    catchment_presence_events: int
    mean_dwell_minutes: float
    min_dwell_minutes: float
    max_dwell_minutes: float
    peak_visiting_hours_utc: List[int]
    high_risk_cannibalization_pairs: int
    data_quality_score_percentage: Optional[float] = None
    pipeline_execution_id: Optional[str] = None
    pipeline_status: Optional[str] = None
    is_synthetic: bool = True


class StoreMetric(BaseModel):
    store_id: str
    store_name: str
    store_category: str
    latitude: Optional[float] = None
    longitude: Optional[float] = None
    polygon_buffer_meters: Optional[float] = None
    catchment_area_sq_meters: Optional[float] = None
    total_detected_visits: int
    confirmed_visits: int
    catchment_presence_events: int
    unique_devices: int
    total_dwell_minutes: float
    avg_dwell_minutes: float
    min_dwell_minutes: float
    max_dwell_minutes: float


class StoresResponse(BaseModel):
    count: int
    stores: List[StoreMetric]


class HourlyFootfallRecord(BaseModel):
    hour_of_day_utc: int = Field(ge=0, le=23)
    store_id: str
    store_name: str
    store_category: str
    visit_count: int
    confirmed_visit_count: int
    unique_devices: int
    avg_dwell_minutes: float
    is_peak_hour: bool


class HourlyFootfallResponse(BaseModel):
    count: int
    peak_visiting_hours_utc: List[int]
    hourly_visit_totals_utc: Dict[str, int]
    hourly_gps_ping_activity_utc: Dict[str, int]
    records: List[HourlyFootfallRecord]


class VisitEventRecord(BaseModel):
    event_id: str
    device_id: str
    trajectory_id: str
    store_id: str
    store_name: str
    store_category: str
    entry_timestamp_utc: str
    exit_timestamp_utc: str
    dwell_duration_seconds: float
    dwell_duration_minutes: float
    ping_count: int
    avg_speed_mps: float
    max_speed_mps: float
    event_type: str
    is_confirmed_visit: bool
    buffer_radius_meters: float


class VisitsResponse(BaseModel):
    total_matching: int
    returned_count: int
    limit: int
    offset: int
    confirmed_visits_count: int
    catchment_presence_count: int
    visits: List[VisitEventRecord]


class DeviceMobilityRecord(BaseModel):
    device_id: str
    total_detected_visits: int
    confirmed_visits: int
    catchment_presence_events: int
    total_stores_visited: int
    unique_stores_visited: int
    total_dwell_minutes: float
    avg_dwell_minutes: float
    min_dwell_minutes: float
    max_dwell_minutes: float
    first_visit_utc: str
    last_visit_utc: str


class DevicesResponse(BaseModel):
    count: int
    summary: Dict[str, Any]
    devices: List[DeviceMobilityRecord]


class StoreDwellSummary(BaseModel):
    store_id: str
    store_name: str
    store_category: str
    total_detected_visits: int
    confirmed_visits: int
    total_dwell_minutes: float
    avg_dwell_minutes: float
    min_dwell_minutes: float
    max_dwell_minutes: float


class DwellDurationResponse(BaseModel):
    overall_summary_minutes: Dict[str, float]
    by_event_type: Dict[str, Dict[str, float]]
    store_breakdown: List[StoreDwellSummary]
    device_avg_dwell_minutes: float


class CannibalizationPair(BaseModel):
    store_a: str
    store_b: str
    unique_visitors_a: int
    unique_visitors_b: int
    shared_visitors: int
    visitor_overlap_percentage: float
    jaccard_similarity: float
    catchment_intersection_area: float
    catchment_overlap_percentage: float
    cannibalization_risk_category: str


class CannibalizationResponse(BaseModel):
    count: int
    overall_summary: Dict[str, Any]
    risk_category_distribution: Dict[str, int]
    disclaimer: str
    pairs: List[CannibalizationPair]


class StoreDetailResponse(BaseModel):
    store: StoreMetric
    visits: List[VisitEventRecord]
    hourly_footfall: List[HourlyFootfallRecord]
    cannibalization_pairs: List[CannibalizationPair]
