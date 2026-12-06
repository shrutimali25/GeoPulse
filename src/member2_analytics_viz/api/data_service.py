"""Data access and parsing service for the GeoPulse FastAPI layer.

Reads actual pipeline artifacts from disk with explicit validation and
structured error reporting (no fabricated or hardcoded analytics data).
"""

import csv
import json
from pathlib import Path
from typing import Any, Dict, List, Optional

from src.common.config_loader import get_project_root, load_yaml_config
from src.common.logger import get_logger

logger = get_logger(__name__)


class DataArtifactNotFoundError(FileNotFoundError):
    """Raised when a required pipeline output artifact is missing."""


class DataArtifactFormatError(ValueError):
    """Raised when a pipeline output artifact is malformed or invalid."""


def _parse_bool(value: Any) -> bool:
    if isinstance(value, bool):
        return value
    if isinstance(value, str):
        normalized = value.strip().lower()
        if normalized in {"true", "1", "yes"}:
            return True
        if normalized in {"false", "0", "no", ""}:
            return False
    return bool(value)


def _parse_int(value: Any, field_name: str) -> int:
    try:
        return int(float(value))
    except (TypeError, ValueError) as exc:
        raise DataArtifactFormatError(
            f"Invalid integer value '{value}' for field '{field_name}'."
        ) from exc


def _parse_float(value: Any, field_name: str) -> float:
    try:
        return float(value)
    except (TypeError, ValueError) as exc:
        raise DataArtifactFormatError(
            f"Invalid float value '{value}' for field '{field_name}'."
        ) from exc


class PipelineDataService:
    """Loads and validates actual GeoPulse pipeline artifacts for API serving."""

    def __init__(self, base_dir: Optional[Path] = None):
        self.root = Path(base_dir) if base_dir else get_project_root()
        self.processed_dir = self.root / "data" / "processed"
        self.analytics_dir = self.processed_dir / "analytics"
        self.spatial_dir = self.root / "data" / "spatial"
        self.spark_dir = self.processed_dir / "spark_metrics"

    def _read_json(self, path: Path, required: bool = True) -> Optional[Dict[str, Any]]:
        if not path.exists():
            if required:
                raise DataArtifactNotFoundError(f"Required artifact not found: {path}")
            return None
        try:
            with open(path, "r", encoding="utf-8") as f:
                data = json.load(f)
            if not isinstance(data, dict):
                raise DataArtifactFormatError(f"Expected JSON object in {path}")
            return data
        except json.JSONDecodeError as exc:
            raise DataArtifactFormatError(f"Malformed JSON in {path}: {exc}") from exc

    def _read_csv(self, path: Path, required_columns: Optional[List[str]] = None) -> List[Dict[str, str]]:
        if not path.exists():
            raise DataArtifactNotFoundError(f"Required CSV artifact not found: {path}")
        try:
            with open(path, "r", encoding="utf-8", newline="") as f:
                reader = csv.DictReader(f)
                if reader.fieldnames is None:
                    raise DataArtifactFormatError(f"CSV file has no header row: {path}")
                if required_columns:
                    missing = [col for col in required_columns if col not in reader.fieldnames]
                    if missing:
                        raise DataArtifactFormatError(
                            f"CSV {path} missing required columns: {missing}"
                        )
                return [dict(row) for row in reader]
        except csv.Error as exc:
            raise DataArtifactFormatError(f"Malformed CSV in {path}: {exc}") from exc

    def check_core_data_available(self) -> bool:
        required = [
            self.analytics_dir / "store_visit_analytics.csv",
            self.analytics_dir / "hourly_visit_analytics.csv",
            self.analytics_dir / "cannibalization_analysis.csv",
            self.processed_dir / "store_catchment_events.csv",
            self.spatial_dir / "store_locations.geojson",
            self.spatial_dir / "store_catchments_500m.geojson",
        ]
        return all(p.exists() for p in required)

    def get_study_zone(self) -> Dict[str, Any]:
        cfg = load_yaml_config()
        return cfg.get("study_zone", {})

    def get_store_locations_geojson(self) -> Dict[str, Any]:
        data = self._read_json(self.spatial_dir / "store_locations.geojson", required=True)
        assert data is not None
        if data.get("type") != "FeatureCollection":
            raise DataArtifactFormatError("store_locations.geojson is not a GeoJSON FeatureCollection.")
        return data

    def get_store_catchments_geojson(self) -> Dict[str, Any]:
        data = self._read_json(self.spatial_dir / "store_catchments_500m.geojson", required=True)
        assert data is not None
        if data.get("type") != "FeatureCollection":
            raise DataArtifactFormatError("store_catchments_500m.geojson is not a GeoJSON FeatureCollection.")
        return data

    def get_store_metadata_map(self) -> Dict[str, Dict[str, Any]]:
        """Build store metadata lookup from store_locations.geojson and catchment summary."""
        meta: Dict[str, Dict[str, Any]] = {}
        try:
            locations = self.get_store_locations_geojson()
            for feature in locations.get("features", []):
                props = feature.get("properties", {})
                sid = props.get("store_id")
                if sid:
                    meta[sid] = {
                        "latitude": props.get("latitude"),
                        "longitude": props.get("longitude"),
                        "polygon_buffer_meters": props.get("polygon_buffer_meters"),
                    }
        except DataArtifactNotFoundError:
            pass

        catchment_summary = self._read_json(
            self.spatial_dir / "catchment_generation_summary.json", required=False
        )
        if catchment_summary:
            for s in catchment_summary.get("stores", []):
                sid = s.get("store_id")
                if sid:
                    entry = meta.setdefault(sid, {})
                    entry.setdefault("latitude", s.get("center_latitude"))
                    entry.setdefault("longitude", s.get("center_longitude"))
                    entry["catchment_area_sq_meters"] = s.get("area_sq_meters")
        return meta

    def get_store_metrics(
        self, category: Optional[str] = None
    ) -> List[Dict[str, Any]]:
        rows = self._read_csv(
            self.analytics_dir / "store_visit_analytics.csv",
            required_columns=[
                "store_id",
                "store_name",
                "store_category",
                "total_detected_visits",
                "confirmed_visits",
                "catchment_presence_events",
                "unique_devices",
                "total_dwell_minutes",
                "avg_dwell_minutes",
                "min_dwell_minutes",
                "max_dwell_minutes",
            ],
        )
        meta_map = self.get_store_metadata_map()
        stores: List[Dict[str, Any]] = []
        for row in rows:
            if category and row["store_category"].lower() != category.strip().lower():
                continue
            sid = row["store_id"]
            store_meta = meta_map.get(sid, {})
            stores.append(
                {
                    "store_id": sid,
                    "store_name": row["store_name"],
                    "store_category": row["store_category"],
                    "latitude": store_meta.get("latitude"),
                    "longitude": store_meta.get("longitude"),
                    "polygon_buffer_meters": store_meta.get("polygon_buffer_meters"),
                    "catchment_area_sq_meters": store_meta.get("catchment_area_sq_meters"),
                    "total_detected_visits": _parse_int(row["total_detected_visits"], "total_detected_visits"),
                    "confirmed_visits": _parse_int(row["confirmed_visits"], "confirmed_visits"),
                    "catchment_presence_events": _parse_int(
                        row["catchment_presence_events"], "catchment_presence_events"
                    ),
                    "unique_devices": _parse_int(row["unique_devices"], "unique_devices"),
                    "total_dwell_minutes": _parse_float(row["total_dwell_minutes"], "total_dwell_minutes"),
                    "avg_dwell_minutes": _parse_float(row["avg_dwell_minutes"], "avg_dwell_minutes"),
                    "min_dwell_minutes": _parse_float(row["min_dwell_minutes"], "min_dwell_minutes"),
                    "max_dwell_minutes": _parse_float(row["max_dwell_minutes"], "max_dwell_minutes"),
                }
            )
        return stores

    def get_hourly_footfall(
        self,
        store_id: Optional[str] = None,
        hour: Optional[int] = None,
        is_peak_hour: Optional[bool] = None,
    ) -> Dict[str, Any]:
        rows = self._read_csv(
            self.analytics_dir / "hourly_visit_analytics.csv",
            required_columns=[
                "hour_of_day_utc",
                "store_id",
                "store_name",
                "store_category",
                "visit_count",
                "confirmed_visit_count",
                "unique_devices",
                "avg_dwell_minutes",
                "is_peak_hour",
            ],
        )
        mobility_summary = self._read_json(
            self.analytics_dir / "mobility_analytics_summary.json", required=False
        ) or {}
        spark_summary = self._read_json(
            self.spark_dir / "spark_processing_summary.json", required=False
        ) or {}

        records: List[Dict[str, Any]] = []
        for row in rows:
            row_hour = _parse_int(row["hour_of_day_utc"], "hour_of_day_utc")
            row_peak = _parse_bool(row["is_peak_hour"])
            if store_id and row["store_id"] != store_id:
                continue
            if hour is not None and row_hour != hour:
                continue
            if is_peak_hour is not None and row_peak != is_peak_hour:
                continue
            records.append(
                {
                    "hour_of_day_utc": row_hour,
                    "store_id": row["store_id"],
                    "store_name": row["store_name"],
                    "store_category": row["store_category"],
                    "visit_count": _parse_int(row["visit_count"], "visit_count"),
                    "confirmed_visit_count": _parse_int(
                        row["confirmed_visit_count"], "confirmed_visit_count"
                    ),
                    "unique_devices": _parse_int(row["unique_devices"], "unique_devices"),
                    "avg_dwell_minutes": _parse_float(row["avg_dwell_minutes"], "avg_dwell_minutes"),
                    "is_peak_hour": row_peak,
                }
            )

        hourly_insights = mobility_summary.get("hourly_insights", {})
        return {
            "count": len(records),
            "peak_visiting_hours_utc": hourly_insights.get("peak_visiting_hours_utc", []),
            "hourly_visit_totals_utc": {
                str(k): int(v) for k, v in hourly_insights.get("hourly_distribution_utc", {}).items()
            },
            "hourly_gps_ping_activity_utc": {
                str(k): int(v) for k, v in spark_summary.get("hourly_activity", {}).items()
            },
            "records": records,
        }

    def get_visits(
        self,
        store_id: Optional[str] = None,
        device_id: Optional[str] = None,
        event_type: Optional[str] = None,
        confirmed_only: Optional[bool] = None,
        min_dwell_minutes: Optional[float] = None,
        limit: int = 100,
        offset: int = 0,
    ) -> Dict[str, Any]:
        rows = self._read_csv(
            self.processed_dir / "store_catchment_events.csv",
            required_columns=[
                "event_id",
                "device_id",
                "trajectory_id",
                "store_id",
                "store_name",
                "store_category",
                "entry_timestamp_utc",
                "exit_timestamp_utc",
                "dwell_duration_seconds",
                "dwell_duration_minutes",
                "ping_count",
                "avg_speed_mps",
                "max_speed_mps",
                "event_type",
                "is_confirmed_visit",
                "buffer_radius_meters",
            ],
        )

        filtered: List[Dict[str, Any]] = []
        for row in rows:
            is_confirmed = _parse_bool(row["is_confirmed_visit"])
            dwell_min = _parse_float(row["dwell_duration_minutes"], "dwell_duration_minutes")
            if store_id and row["store_id"] != store_id:
                continue
            if device_id and row["device_id"] != device_id:
                continue
            if event_type and row["event_type"] != event_type:
                continue
            if confirmed_only is True and not is_confirmed:
                continue
            if confirmed_only is False and is_confirmed:
                continue
            if min_dwell_minutes is not None and dwell_min < min_dwell_minutes:
                continue

            filtered.append(
                {
                    "event_id": row["event_id"],
                    "device_id": row["device_id"],
                    "trajectory_id": row["trajectory_id"],
                    "store_id": row["store_id"],
                    "store_name": row["store_name"],
                    "store_category": row["store_category"],
                    "entry_timestamp_utc": row["entry_timestamp_utc"],
                    "exit_timestamp_utc": row["exit_timestamp_utc"],
                    "dwell_duration_seconds": _parse_float(
                        row["dwell_duration_seconds"], "dwell_duration_seconds"
                    ),
                    "dwell_duration_minutes": dwell_min,
                    "ping_count": _parse_int(row["ping_count"], "ping_count"),
                    "avg_speed_mps": _parse_float(row["avg_speed_mps"], "avg_speed_mps"),
                    "max_speed_mps": _parse_float(row["max_speed_mps"], "max_speed_mps"),
                    "event_type": row["event_type"],
                    "is_confirmed_visit": is_confirmed,
                    "buffer_radius_meters": _parse_float(
                        row["buffer_radius_meters"], "buffer_radius_meters"
                    ),
                }
            )

        sliced = filtered[offset : offset + limit]
        confirmed_count = sum(1 for item in filtered if item["is_confirmed_visit"])
        presence_count = len(filtered) - confirmed_count
        return {
            "total_matching": len(filtered),
            "returned_count": len(sliced),
            "limit": limit,
            "offset": offset,
            "confirmed_visits_count": confirmed_count,
            "catchment_presence_count": presence_count,
            "visits": sliced,
        }

    def get_devices(self, device_id: Optional[str] = None) -> Dict[str, Any]:
        rows = self._read_csv(
            self.analytics_dir / "device_mobility_analytics.csv",
            required_columns=[
                "device_id",
                "total_detected_visits",
                "confirmed_visits",
                "catchment_presence_events",
                "total_stores_visited",
                "unique_stores_visited",
                "total_dwell_minutes",
                "avg_dwell_minutes",
                "min_dwell_minutes",
                "max_dwell_minutes",
                "first_visit_utc",
                "last_visit_utc",
            ],
        )
        mobility_summary = self._read_json(
            self.analytics_dir / "mobility_analytics_summary.json", required=False
        ) or {}

        devices: List[Dict[str, Any]] = []
        for row in rows:
            if device_id and row["device_id"] != device_id:
                continue
            devices.append(
                {
                    "device_id": row["device_id"],
                    "total_detected_visits": _parse_int(row["total_detected_visits"], "total_detected_visits"),
                    "confirmed_visits": _parse_int(row["confirmed_visits"], "confirmed_visits"),
                    "catchment_presence_events": _parse_int(
                        row["catchment_presence_events"], "catchment_presence_events"
                    ),
                    "total_stores_visited": _parse_int(row["total_stores_visited"], "total_stores_visited"),
                    "unique_stores_visited": _parse_int(row["unique_stores_visited"], "unique_stores_visited"),
                    "total_dwell_minutes": _parse_float(row["total_dwell_minutes"], "total_dwell_minutes"),
                    "avg_dwell_minutes": _parse_float(row["avg_dwell_minutes"], "avg_dwell_minutes"),
                    "min_dwell_minutes": _parse_float(row["min_dwell_minutes"], "min_dwell_minutes"),
                    "max_dwell_minutes": _parse_float(row["max_dwell_minutes"], "max_dwell_minutes"),
                    "first_visit_utc": row["first_visit_utc"],
                    "last_visit_utc": row["last_visit_utc"],
                }
            )

        return {
            "count": len(devices),
            "summary": mobility_summary.get("device_mobility_summary", {}),
            "devices": devices,
        }

    def get_dwell_duration_analytics(self) -> Dict[str, Any]:
        mobility_summary = self._read_json(
            self.analytics_dir / "mobility_analytics_summary.json", required=True
        )
        assert mobility_summary is not None
        stores = self.get_store_metrics()
        visits_data = self.get_visits(limit=10000, offset=0)

        by_event_type: Dict[str, Dict[str, float]] = {}
        for event_type_key in ["confirmed_store_visit", "catchment_presence"]:
            subset = [v for v in visits_data["visits"] if v["event_type"] == event_type_key]
            if subset:
                durations = [v["dwell_duration_minutes"] for v in subset]
                by_event_type[event_type_key] = {
                    "count": float(len(subset)),
                    "total_minutes": round(sum(durations), 2),
                    "mean_minutes": round(sum(durations) / len(durations), 2),
                    "min_minutes": round(min(durations), 2),
                    "max_minutes": round(max(durations), 2),
                }

        overall_dwell = mobility_summary.get("overall_summary", {}).get(
            "dwell_time_summary_minutes", {}
        )
        device_avg = float(
            mobility_summary.get("device_mobility_summary", {}).get(
                "avg_dwell_per_device_minutes", 0.0
            )
        )

        store_breakdown = [
            {
                "store_id": s["store_id"],
                "store_name": s["store_name"],
                "store_category": s["store_category"],
                "total_detected_visits": s["total_detected_visits"],
                "confirmed_visits": s["confirmed_visits"],
                "total_dwell_minutes": s["total_dwell_minutes"],
                "avg_dwell_minutes": s["avg_dwell_minutes"],
                "min_dwell_minutes": s["min_dwell_minutes"],
                "max_dwell_minutes": s["max_dwell_minutes"],
            }
            for s in stores
        ]

        return {
            "overall_summary_minutes": overall_dwell,
            "by_event_type": by_event_type,
            "store_breakdown": store_breakdown,
            "device_avg_dwell_minutes": device_avg,
        }

    def get_cannibalization(
        self,
        risk_category: Optional[str] = None,
        store_id: Optional[str] = None,
    ) -> Dict[str, Any]:
        rows = self._read_csv(
            self.analytics_dir / "cannibalization_analysis.csv",
            required_columns=[
                "store_a",
                "store_b",
                "unique_visitors_a",
                "unique_visitors_b",
                "shared_visitors",
                "visitor_overlap_percentage",
                "jaccard_similarity",
                "catchment_intersection_area",
                "catchment_overlap_percentage",
                "cannibalization_risk_category",
            ],
        )
        summary = self._read_json(
            self.analytics_dir / "cannibalization_summary.json", required=True
        )
        assert summary is not None

        pairs: List[Dict[str, Any]] = []
        for row in rows:
            risk = row["cannibalization_risk_category"].upper()
            if risk_category and risk != risk_category.strip().upper():
                continue
            if store_id and row["store_a"] != store_id and row["store_b"] != store_id:
                continue
            pairs.append(
                {
                    "store_a": row["store_a"],
                    "store_b": row["store_b"],
                    "unique_visitors_a": _parse_int(row["unique_visitors_a"], "unique_visitors_a"),
                    "unique_visitors_b": _parse_int(row["unique_visitors_b"], "unique_visitors_b"),
                    "shared_visitors": _parse_int(row["shared_visitors"], "shared_visitors"),
                    "visitor_overlap_percentage": _parse_float(
                        row["visitor_overlap_percentage"], "visitor_overlap_percentage"
                    ),
                    "jaccard_similarity": _parse_float(
                        row["jaccard_similarity"], "jaccard_similarity"
                    ),
                    "catchment_intersection_area": _parse_float(
                        row["catchment_intersection_area"], "catchment_intersection_area"
                    ),
                    "catchment_overlap_percentage": _parse_float(
                        row["catchment_overlap_percentage"], "catchment_overlap_percentage"
                    ),
                    "cannibalization_risk_category": risk,
                }
            )

        return {
            "count": len(pairs),
            "overall_summary": summary.get("overall_summary", {}),
            "risk_category_distribution": summary.get("risk_category_distribution", {}),
            "disclaimer": summary.get("disclaimer", ""),
            "pairs": pairs,
        }

    def get_gps_pings_geojson(
        self, device_id: Optional[str] = None, limit: int = 500
    ) -> Dict[str, Any]:
        rows = self._read_csv(
            self.processed_dir / "cleaned_gps_data.csv",
            required_columns=[
                "ping_id",
                "device_id",
                "timestamp_utc",
                "latitude",
                "longitude",
                "speed_mps",
                "horizontal_accuracy_meters",
                "profile_type",
            ],
        )

        features: List[Dict[str, Any]] = []
        for row in rows:
            if device_id and row["device_id"] != device_id:
                continue
            lat = _parse_float(row["latitude"], "latitude")
            lon = _parse_float(row["longitude"], "longitude")
            features.append(
                {
                    "type": "Feature",
                    "properties": {
                        "ping_id": row["ping_id"],
                        "device_id": row["device_id"],
                        "timestamp_utc": row["timestamp_utc"],
                        "latitude": lat,
                        "longitude": lon,
                        "altitude_meters": _parse_float(
                            row.get("altitude_meters", 0.0), "altitude_meters"
                        ),
                        "horizontal_accuracy_meters": _parse_float(
                            row["horizontal_accuracy_meters"], "horizontal_accuracy_meters"
                        ),
                        "speed_mps": _parse_float(row["speed_mps"], "speed_mps"),
                        "heading_degrees": _parse_float(
                            row.get("heading_degrees", 0.0), "heading_degrees"
                        ),
                        "profile_type": row["profile_type"],
                    },
                    "geometry": {
                        "type": "Point",
                        "coordinates": [lon, lat],
                    },
                }
            )
            if len(features) >= limit:
                break

        return {
            "type": "FeatureCollection",
            "name": "cleaned_gps_telemetry",
            "features": features,
        }

    def get_pipeline_status(self) -> Dict[str, Any]:
        summary = self._read_json(
            self.processed_dir / "pipeline_execution_summary.json", required=True
        )
        assert summary is not None
        return summary

    def get_overview(self) -> Dict[str, Any]:
        study_zone = self.get_study_zone()
        cleaning = self._read_json(self.processed_dir / "cleaning_summary.json", required=False) or {}
        visit_det = (
            self._read_json(self.processed_dir / "store_visit_detection_summary.json", required=False)
            or {}
        )
        mobility = self._read_json(
            self.analytics_dir / "mobility_analytics_summary.json", required=True
        )
        assert mobility is not None
        cannibalization = (
            self._read_json(self.analytics_dir / "cannibalization_summary.json", required=False) or {}
        )
        pipeline_exec = (
            self._read_json(self.processed_dir / "pipeline_execution_summary.json", required=False)
            or {}
        )

        overall = mobility.get("overall_summary", {})
        dwell = overall.get("dwell_time_summary_minutes", {})
        hourly = mobility.get("hourly_insights", {})
        risk_dist = cannibalization.get("risk_category_distribution", {})
        dq_report = pipeline_exec.get("data_quality_report", {})

        total_pings = int(cleaning.get("total_input_records", 0))
        valid_pings = int(cleaning.get("valid_records", 0))
        matched_pings = int(visit_det.get("pings_in_catchments", 0))
        match_pct = round((matched_pings / valid_pings) * 100.0, 2) if valid_pings > 0 else 0.0

        return {
            "study_zone_id": study_zone.get("id", ""),
            "study_zone_name": study_zone.get("name", ""),
            "city": study_zone.get("city", ""),
            "total_gps_pings": total_pings,
            "valid_gps_pings": valid_pings,
            "spatially_matched_pings": matched_pings,
            "spatial_match_percentage": match_pct,
            "unique_devices": int(overall.get("unique_devices", 0)),
            "unique_stores": int(overall.get("unique_stores", 0)),
            "total_detected_visits": int(overall.get("total_detected_visits", 0)),
            "confirmed_visits": int(overall.get("total_confirmed_visits", 0)),
            "catchment_presence_events": int(overall.get("total_catchment_presence_events", 0)),
            "mean_dwell_minutes": float(dwell.get("mean_minutes", 0.0)),
            "min_dwell_minutes": float(dwell.get("min_minutes", 0.0)),
            "max_dwell_minutes": float(dwell.get("max_minutes", 0.0)),
            "peak_visiting_hours_utc": hourly.get("peak_visiting_hours_utc", []),
            "high_risk_cannibalization_pairs": int(risk_dist.get("HIGH", 0)),
            "data_quality_score_percentage": dq_report.get("quality_score_percentage"),
            "pipeline_execution_id": pipeline_exec.get("execution_id"),
            "pipeline_status": pipeline_exec.get("overall_status"),
            "is_synthetic": True,
        }
