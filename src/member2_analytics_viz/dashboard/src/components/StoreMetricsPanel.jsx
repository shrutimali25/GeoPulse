import React from 'react';

export default function StoreMetricsPanel({ stores, selectedStoreId, onSelectStore }) {
  const maxVisits = Math.max(1, ...stores.map((s) => s.total_detected_visits));
  const maxDwell = Math.max(1, ...stores.map((s) => s.avg_dwell_minutes));

  return (
    <div className="gp-grid-2">
      <section className="gp-card">
        <h2 className="gp-section-title">Store-Wise Footfall Breakdown</h2>
        <p className="gp-section-sub">
          Confirmed physical store visits (green) vs. 500m catchment presence (amber)
        </p>

        {stores.map((store) => {
          const confirmedPct = (store.confirmed_visits / maxVisits) * 100;
          const presencePct = (store.catchment_presence_events / maxVisits) * 100;
          const isSelected = selectedStoreId === store.store_id;

          return (
            <div
              key={store.store_id}
              className="gp-bar-row"
              onClick={() => onSelectStore(isSelected ? '' : store.store_id)}
              style={{
                cursor: 'pointer',
                padding: '0.35rem 0.5rem',
                borderRadius: '6px',
                background: isSelected ? 'rgba(56, 189, 248, 0.08)' : 'transparent',
              }}
              title="Click to filter visit events by store"
            >
              <div className="gp-bar-meta">
                <span>
                  <strong>{store.store_name}</strong>{' '}
                  <span style={{ color: '#94a3b8' }}>({store.store_category})</span>
                </span>
                <span>
                  {store.total_detected_visits} visits ({store.confirmed_visits} confirmed)
                </span>
              </div>
              <div className="gp-bar-track">
                <div className="gp-bar-fill-confirmed" style={{ width: `${confirmedPct}%` }} />
                <div className="gp-bar-fill-presence" style={{ width: `${presencePct}%` }} />
              </div>
            </div>
          );
        })}
      </section>

      <section className="gp-card">
        <h2 className="gp-section-title">Average Dwell Duration by Store</h2>
        <p className="gp-section-sub">
          Mean session duration in minutes per store catchment event
        </p>

        {stores.map((store) => {
          const dwellPct = (store.avg_dwell_minutes / maxDwell) * 100;
          return (
            <div key={store.store_id} className="gp-bar-row">
              <div className="gp-bar-meta">
                <span>{store.store_name}</span>
                <span>
                  {store.avg_dwell_minutes} min avg (min {store.min_dwell_minutes} / max{' '}
                  {store.max_dwell_minutes})
                </span>
              </div>
              <div className="gp-bar-track">
                <div className="gp-bar-fill-accent" style={{ width: `${dwellPct}%` }} />
              </div>
            </div>
          );
        })}
      </section>
    </div>
  );
}
