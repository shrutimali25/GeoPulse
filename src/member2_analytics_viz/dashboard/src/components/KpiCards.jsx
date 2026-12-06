import React from 'react';
import { Activity, Clock, MapPin, ShieldCheck, Store, Users } from 'lucide-react';

export default function KpiCards({ overview }) {
  if (!overview) return null;

  const cards = [
    {
      label: 'GPS Pings Validated',
      value: `${overview.valid_gps_pings} / ${overview.total_gps_pings}`,
      sub: `${overview.spatially_matched_pings} spatially matched (${overview.spatial_match_percentage}%)`,
      icon: Activity,
    },
    {
      label: 'Detected Store Visits',
      value: String(overview.total_detected_visits),
      sub: `${overview.confirmed_visits} confirmed visits · ${overview.catchment_presence_events} catchment presence`,
      icon: Store,
    },
    {
      label: 'Active Devices & POIs',
      value: `${overview.unique_devices} / ${overview.unique_stores}`,
      sub: `${overview.unique_devices} simulated devices across ${overview.unique_stores} retail centers`,
      icon: Users,
    },
    {
      label: 'Mean Dwell Duration',
      value: `${overview.mean_dwell_minutes} min`,
      sub: `Range: ${overview.min_dwell_minutes} – ${overview.max_dwell_minutes} min`,
      icon: Clock,
    },
    {
      label: 'Peak UTC Hour',
      value:
        overview.peak_visiting_hours_utc?.length > 0
          ? overview.peak_visiting_hours_utc.map((h) => `${String(h).padStart(2, '0')}:00`).join(', ')
          : 'N/A',
      sub: `${overview.high_risk_cannibalization_pairs} high-overlap store pairs`,
      icon: MapPin,
    },
    {
      label: 'Data Quality Score',
      value:
        overview.data_quality_score_percentage !== null &&
        overview.data_quality_score_percentage !== undefined
          ? `${overview.data_quality_score_percentage}%`
          : 'N/A',
      sub: `Pipeline: ${overview.pipeline_status || 'UNKNOWN'}`,
      icon: ShieldCheck,
    },
  ];

  return (
    <section className="gp-kpi-grid" aria-label="Key Performance Indicators">
      {cards.map((card) => {
        const Icon = card.icon;
        return (
          <div className="gp-card" key={card.label}>
            <div className="gp-kpi-label">
              <span>{card.label}</span>
              <Icon size={16} color="#38bdf8" />
            </div>
            <p className="gp-kpi-value">{card.value}</p>
            <p className="gp-kpi-sub">{card.sub}</p>
          </div>
        );
      })}
    </section>
  );
}
