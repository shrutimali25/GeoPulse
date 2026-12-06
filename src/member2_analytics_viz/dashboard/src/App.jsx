import React, { useCallback, useEffect, useState } from 'react';
import { BarChart3, Layers, Map as MapIcon, RefreshCw } from 'lucide-react';
import {
  fetchDashboardSnapshot,
  fetchFilteredVisits,
  fetchSpatialDatasets,
} from './api/client.js';
import KpiCards from './components/KpiCards.jsx';
import StoreMetricsPanel from './components/StoreMetricsPanel.jsx';
import HourlyFootfallChart from './components/HourlyFootfallChart.jsx';
import VisitsAndDwellPanel from './components/VisitsAndDwellPanel.jsx';
import CannibalizationPanel from './components/CannibalizationPanel.jsx';
import KeplerMapPanel from './components/KeplerMapPanel.jsx';

export default function App() {
  const [activeTab, setActiveTab] = useState('overview');
  const [snapshot, setSnapshot] = useState(null);
  const [spatialData, setSpatialData] = useState(null);
  const [loading, setLoading] = useState(true);
  const [spatialLoading, setSpatialLoading] = useState(true);
  const [error, setError] = useState('');
  const [spatialError, setSpatialError] = useState('');

  const [visitFilters, setVisitFilters] = useState({
    store_id: '',
    event_type: '',
  });
  const [filteredVisits, setFilteredVisits] = useState(null);
  const [visitsLoading, setVisitsLoading] = useState(false);

  const loadAnalytics = useCallback(async () => {
    setLoading(true);
    setError('');
    try {
      const data = await fetchDashboardSnapshot();
      setSnapshot(data);
      setFilteredVisits(data.visits);
    } catch (err) {
      setError(err?.message || 'Unable to connect to GeoPulse FastAPI backend.');
    } finally {
      setLoading(false);
    }
  }, []);

  const loadSpatial = useCallback(async () => {
    setSpatialLoading(true);
    setSpatialError('');
    try {
      const geoData = await fetchSpatialDatasets();
      setSpatialData(geoData);
    } catch (err) {
      setSpatialError(err?.message || 'Unable to fetch GeoJSON spatial datasets.');
    } finally {
      setSpatialLoading(false);
    }
  }, []);

  useEffect(() => {
    loadAnalytics();
    loadSpatial();
  }, [loadAnalytics, loadSpatial]);

  const handleVisitFilterChange = async (nextFilters) => {
    setVisitFilters(nextFilters);
    setVisitsLoading(true);
    try {
      const result = await fetchFilteredVisits({
        store_id: nextFilters.store_id,
        event_type: nextFilters.event_type,
        limit: 100,
      });
      setFilteredVisits(result);
    } catch (err) {
      setError(err?.message || 'Failed to refresh filtered visit events.');
    } finally {
      setVisitsLoading(false);
    }
  };

  const handleStoreSelect = (storeId) => {
    handleVisitFilterChange({ ...visitFilters, store_id: storeId });
  };

  const overview = snapshot?.overview;
  const stores = snapshot?.stores?.stores || [];

  return (
    <div className="gp-container">
      <header className="gp-header">
        <div>
          <h1 className="gp-title">GeoPulse</h1>
          <p className="gp-subtitle">
            Hyper-Local Retail Mobility Analytics ·{' '}
            {overview ? `${overview.study_zone_name} (${overview.city})` : 'Connecting to FastAPI...'}
          </p>
        </div>

        <div className="gp-header-actions">
          {overview?.is_synthetic && (
            <span className="gp-pill synthetic">Synthetic Verification Dataset</span>
          )}
          {overview?.pipeline_status && (
            <span className="gp-pill success">Pipeline: {overview.pipeline_status}</span>
          )}
          <button
            type="button"
            className="gp-btn"
            onClick={() => {
              loadAnalytics();
              loadSpatial();
            }}
            disabled={loading || spatialLoading}
          >
            <RefreshCw size={15} />
            Refresh Data
          </button>
        </div>
      </header>

      {error && (
        <div className="gp-banner-error" role="alert">
          <strong>Backend Connection Error:</strong> {error}
          <div style={{ marginTop: '0.6rem', fontSize: '0.84rem', color: '#fca5a5' }}>
            Ensure FastAPI is running on port 8000 (<code>uvicorn src.member2_analytics_viz.api.main:app --port 8000</code>).
          </div>
          <div style={{ marginTop: '0.75rem' }}>
            <button type="button" className="gp-btn" onClick={loadAnalytics}>
              Retry Connection
            </button>
          </div>
        </div>
      )}

      <nav className="gp-tabs" aria-label="Dashboard sections">
        <button
          type="button"
          className={`gp-tab ${activeTab === 'overview' ? 'active' : ''}`}
          onClick={() => setActiveTab('overview')}
        >
          <BarChart3 size={16} />
          Overview &amp; Footfall
        </button>
        <button
          type="button"
          className={`gp-tab ${activeTab === 'visits' ? 'active' : ''}`}
          onClick={() => setActiveTab('visits')}
        >
          <Layers size={16} />
          Visits, Dwell &amp; Cannibalization
        </button>
        <button
          type="button"
          className={`gp-tab ${activeTab === 'map' ? 'active' : ''}`}
          onClick={() => setActiveTab('map')}
        >
          <MapIcon size={16} />
          Kepler.gl Spatial Map
        </button>
      </nav>

      {loading && !snapshot ? (
        <div className="gp-loading">Loading analytics metrics from GeoPulse FastAPI...</div>
      ) : snapshot ? (
        <>
          {activeTab === 'overview' && (
            <>
              <KpiCards overview={overview} />
              <StoreMetricsPanel
                stores={stores}
                selectedStoreId={visitFilters.store_id}
                onSelectStore={handleStoreSelect}
              />
              <HourlyFootfallChart hourlyFootfall={snapshot.hourlyFootfall} />
            </>
          )}

          {activeTab === 'visits' && (
            <div style={{ display: 'flex', flexDirection: 'column', gap: '1.5rem' }}>
              <VisitsAndDwellPanel
                stores={stores}
                visitsData={filteredVisits || snapshot.visits}
                dwellDuration={snapshot.dwellDuration}
                devicesData={snapshot.devices}
                filters={visitFilters}
                onFilterChange={handleVisitFilterChange}
                visitsLoading={visitsLoading}
              />
              <CannibalizationPanel cannibalization={snapshot.cannibalization} />
            </div>
          )}

          {activeTab === 'map' && (
            <KeplerMapPanel
              spatialData={spatialData}
              loading={spatialLoading}
              error={spatialError}
              onRetry={loadSpatial}
            />
          )}
        </>
      ) : null}
    </div>
  );
}
