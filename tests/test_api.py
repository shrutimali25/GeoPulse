"""Tests for the GeoPulse FastAPI backend serving actual pipeline outputs."""

from pathlib import Path
import pytest

fastapi = pytest.importorskip("fastapi")
from fastapi.testclient import TestClient

from src.member2_analytics_viz.api.data_service import PipelineDataService
from src.member2_analytics_viz.api.main import app, get_data_service


@pytest.fixture
def client():
    """Return TestClient backed by actual repository pipeline data."""
    app.dependency_overrides.clear()
    with TestClient(app) as test_client:
        yield test_client
    app.dependency_overrides.clear()


def test_health_and_study_zone(client):
    res_health = client.get("/health")
    assert res_health.status_code == 200
    body = res_health.json()
    assert body["status"] == "healthy"
    assert body["data_available"] is True

    res_zone = client.get("/api/v1/study-zone")
    assert res_zone.status_code == 200
    zone = res_zone.json()
    assert zone["id"] == "IND_BLR_KORAMANGALA"
    assert zone["city"] == "Bengaluru"


def test_overview_reads_actual_pipeline_outputs(client):
    res = client.get("/api/v1/overview")
    assert res.status_code == 200
    data = res.json()
    assert data["total_gps_pings"] == 300
    assert data["valid_gps_pings"] == 300
    assert data["spatially_matched_pings"] == 258
    assert data["spatial_match_percentage"] == 86.0
    assert data["unique_devices"] == 5
    assert data["unique_stores"] == 5
    assert data["total_detected_visits"] == 9
    assert data["confirmed_visits"] == 5
    assert data["catchment_presence_events"] == 4
    assert data["high_risk_cannibalization_pairs"] == 2
    assert data["data_quality_score_percentage"] == 100.0
    assert data["is_synthetic"] is True


def test_stores_and_store_detail(client):
    res = client.get("/api/v1/stores")
    assert res.status_code == 200
    payload = res.json()
    assert payload["count"] == 5
    store_ids = {s["store_id"] for s in payload["stores"]}
    assert "RET_ELEC_CROMA_003" in store_ids

    # Check enrichment with coordinates from spatial layer
    croma = next(s for s in payload["stores"] if s["store_id"] == "RET_ELEC_CROMA_003")
    assert croma["total_detected_visits"] == 3
    assert croma["latitude"] is not None
    assert croma["longitude"] is not None
    assert croma["catchment_area_sq_meters"] == pytest.approx(784137.12, rel=1e-3)

    # Category filter
    res_cat = client.get("/api/v1/stores", params={"category": "Electronics"})
    assert res_cat.status_code == 200
    assert res_cat.json()["count"] == 1

    # Single store detail
    res_detail = client.get("/api/v1/stores/RET_ELEC_CROMA_003")
    assert res_detail.status_code == 200
    detail = res_detail.json()
    assert detail["store"]["store_id"] == "RET_ELEC_CROMA_003"
    assert len(detail["visits"]) == 3
    assert len(detail["cannibalization_pairs"]) == 4

    # Non-existent store
    res_404 = client.get("/api/v1/stores/UNKNOWN_STORE_999")
    assert res_404.status_code == 404


def test_hourly_footfall_and_validation(client):
    res = client.get("/api/v1/footfall/hourly")
    assert res.status_code == 200
    data = res.json()
    assert data["count"] == 5
    assert data["peak_visiting_hours_utc"] == [0]
    assert data["hourly_visit_totals_utc"]["0"] == 9
    assert data["hourly_gps_ping_activity_utc"]["0"] == 300

    res_filtered = client.get("/api/v1/footfall/hourly", params={"hour": 0, "is_peak_hour": True})
    assert res_filtered.status_code == 200
    assert res_filtered.json()["count"] == 5

    res_invalid = client.get("/api/v1/footfall/hourly", params={"hour": 25})
    assert res_invalid.status_code == 422


def test_visits_filtering_and_validation(client):
    res = client.get("/api/v1/visits")
    assert res.status_code == 200
    data = res.json()
    assert data["total_matching"] == 9
    assert data["confirmed_visits_count"] == 5
    assert data["catchment_presence_count"] == 4

    res_conf = client.get("/api/v1/visits", params={"confirmed_only": True, "min_dwell_minutes": 10})
    assert res_conf.status_code == 200
    assert res_conf.json()["total_matching"] == 4

    res_bad = client.get("/api/v1/visits", params={"event_type": "invalid_type"})
    assert res_bad.status_code == 422


def test_dwell_duration_and_devices(client):
    res_dwell = client.get("/api/v1/dwell-duration")
    assert res_dwell.status_code == 200
    dwell = res_dwell.json()
    assert dwell["overall_summary_minutes"]["mean_minutes"] == pytest.approx(13.94, rel=1e-2)
    assert "confirmed_store_visit" in dwell["by_event_type"]
    assert len(dwell["store_breakdown"]) == 5

    res_dev = client.get("/api/v1/devices")
    assert res_dev.status_code == 200
    dev = res_dev.json()
    assert dev["count"] == 5
    assert dev["summary"]["most_active_device"] == "DEV_00000002"


def test_cannibalization_and_validation(client):
    res = client.get("/api/v1/cannibalization")
    assert res.status_code == 200
    data = res.json()
    assert data["count"] == 10
    assert "NOT definitive proof of sales cannibalization" in data["disclaimer"]

    res_high = client.get("/api/v1/cannibalization", params={"risk_category": "high"})
    assert res_high.status_code == 200
    assert res_high.json()["count"] == 2

    res_invalid = client.get("/api/v1/cannibalization", params={"risk_category": "EXTREME"})
    assert res_invalid.status_code == 422


def test_spatial_endpoints_and_pipeline_status(client):
    res_stores = client.get("/api/v1/spatial/stores")
    assert res_stores.status_code == 200
    assert res_stores.json()["type"] == "FeatureCollection"
    assert len(res_stores.json()["features"]) == 5

    res_catch = client.get("/api/v1/spatial/catchments")
    assert res_catch.status_code == 200
    assert res_catch.json()["type"] == "FeatureCollection"
    assert len(res_catch.json()["features"]) == 5

    res_pings = client.get("/api/v1/spatial/gps-pings", params={"limit": 300})
    assert res_pings.status_code == 200
    pings_fc = res_pings.json()
    assert pings_fc["type"] == "FeatureCollection"
    assert len(pings_fc["features"]) == 300

    res_pipe = client.get("/api/v1/pipeline/status")
    assert res_pipe.status_code == 200
    assert res_pipe.json()["overall_status"] == "SUCCESS"


def test_missing_and_malformed_artifacts_error_handling(tmp_path: Path):
    empty_service = PipelineDataService(base_dir=tmp_path)
    app.dependency_overrides[get_data_service] = lambda: empty_service
    try:
        with TestClient(app) as tc:
            assert tc.get("/health").json()["data_available"] is False
            assert tc.get("/api/v1/stores").status_code == 404
            assert tc.get("/api/v1/spatial/catchments").status_code == 404

            # Write malformed JSON to trigger 500 format error
            spatial_dir = tmp_path / "data" / "spatial"
            spatial_dir.mkdir(parents=True, exist_ok=True)
            (spatial_dir / "store_locations.geojson").write_text("{bad json", encoding="utf-8")
            assert tc.get("/api/v1/spatial/stores").status_code == 500
    finally:
        app.dependency_overrides.clear()
