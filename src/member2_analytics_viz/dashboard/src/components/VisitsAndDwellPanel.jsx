import React from 'react';

export default function VisitsAndDwellPanel({
  stores,
  visitsData,
  dwellDuration,
  devicesData,
  filters,
  onFilterChange,
  visitsLoading,
}) {
  const visits = visitsData?.visits || [];
  const devices = devicesData?.devices || [];
  const overallDwell = dwellDuration?.overall_summary_minutes || {};

  return (
    <div style={{ display: 'flex', flexDirection: 'column', gap: '1.5rem' }}>
      <section className="gp-card">
        <div style={{ display: 'flex', justifyContent: 'space-between', flexWrap: 'wrap', gap: '1rem' }}>
          <div>
            <h2 className="gp-section-title">Detected Store Visit & Catchment Presence Events</h2>
            <p className="gp-section-sub">
              Showing {visits.length} of {visitsData?.total_matching ?? 0} matching events (
              {visitsData?.confirmed_visits_count ?? 0} confirmed,{' '}
              {visitsData?.catchment_presence_count ?? 0} presence)
            </p>
          </div>
          <div className="gp-filters">
            <select
              className="gp-select"
              value={filters.store_id}
              onChange={(e) => onFilterChange({ ...filters, store_id: e.target.value })}
              aria-label="Filter visits by store"
            >
              <option value="">All Stores</option>
              {stores.map((s) => (
                <option key={s.store_id} value={s.store_id}>
                  {s.store_name}
                </option>
              ))}
            </select>

            <select
              className="gp-select"
              value={filters.event_type}
              onChange={(e) => onFilterChange({ ...filters, event_type: e.target.value })}
              aria-label="Filter visits by event type"
            >
              <option value="">All Event Types</option>
              <option value="confirmed_store_visit">Confirmed Store Visit</option>
              <option value="catchment_presence">Catchment Presence</option>
            </select>
          </div>
        </div>

        {visitsLoading ? (
          <div className="gp-loading">Refreshing visit events from API...</div>
        ) : visits.length === 0 ? (
          <div className="gp-loading">No visit events match the selected filters.</div>
        ) : (
          <div className="gp-table-wrap">
            <table className="gp-table">
              <thead>
                <tr>
                  <th>Device</th>
                  <th>Store</th>
                  <th>Classification</th>
                  <th>Entry (UTC)</th>
                  <th>Exit (UTC)</th>
                  <th>Dwell (min)</th>
                  <th>Pings</th>
                  <th>Avg Speed (m/s)</th>
                </tr>
              </thead>
              <tbody>
                {visits.map((v) => (
                  <tr key={v.event_id}>
                    <td>{v.device_id}</td>
                    <td>{v.store_name}</td>
                    <td>
                      <span className={`gp-badge ${v.is_confirmed_visit ? 'confirmed' : 'presence'}`}>
                        {v.event_type}
                      </span>
                    </td>
                    <td>{v.entry_timestamp_utc}</td>
                    <td>{v.exit_timestamp_utc}</td>
                    <td>{v.dwell_duration_minutes}</td>
                    <td>{v.ping_count}</td>
                    <td>{v.avg_speed_mps}</td>
                  </tr>
                ))}
              </tbody>
            </table>
          </div>
        )}
      </section>

      <div className="gp-grid-2">
        <section className="gp-card">
          <h2 className="gp-section-title">Device Mobility Summary</h2>
          <p className="gp-section-sub">
            Per-device visit counts, unique stores reached, and dwell time
          </p>
          <div className="gp-table-wrap">
            <table className="gp-table">
              <thead>
                <tr>
                  <th>Device ID</th>
                  <th>Visits</th>
                  <th>Confirmed</th>
                  <th>Unique Stores</th>
                  <th>Total Dwell (min)</th>
                  <th>Avg Dwell (min)</th>
                </tr>
              </thead>
              <tbody>
                {devices.map((d) => (
                  <tr key={d.device_id}>
                    <td>{d.device_id}</td>
                    <td>{d.total_detected_visits}</td>
                    <td>{d.confirmed_visits}</td>
                    <td>{d.unique_stores_visited}</td>
                    <td>{d.total_dwell_minutes}</td>
                    <td>{d.avg_dwell_minutes}</td>
                  </tr>
                ))}
              </tbody>
            </table>
          </div>
        </section>

        <section className="gp-card">
          <h2 className="gp-section-title">Dwell Duration Statistics</h2>
          <p className="gp-section-sub">
            Confirmed dwell criteria: 5–240 min &amp; avg speed &le; 3.0 km/h (0.833 m/s)
          </p>
          <div className="gp-table-wrap">
            <table className="gp-table">
              <thead>
                <tr>
                  <th>Segment</th>
                  <th>Total (min)</th>
                  <th>Mean (min)</th>
                  <th>Min (min)</th>
                  <th>Max (min)</th>
                </tr>
              </thead>
              <tbody>
                <tr>
                  <td>All Detected Events</td>
                  <td>{overallDwell.total_minutes ?? '-'}</td>
                  <td>{overallDwell.mean_minutes ?? '-'}</td>
                  <td>{overallDwell.min_minutes ?? '-'}</td>
                  <td>{overallDwell.max_minutes ?? '-'}</td>
                </tr>
                {Object.entries(dwellDuration?.by_event_type || {}).map(([type, stats]) => (
                  <tr key={type}>
                    <td>{type}</td>
                    <td>{stats.total_minutes}</td>
                    <td>{stats.mean_minutes}</td>
                    <td>{stats.min_minutes}</td>
                    <td>{stats.max_minutes}</td>
                  </tr>
                ))}
              </tbody>
            </table>
          </div>
        </section>
      </div>
    </div>
  );
}
