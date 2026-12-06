import React from 'react';

export default function HourlyFootfallChart({ hourlyFootfall }) {
  const visitTotals = hourlyFootfall?.hourly_visit_totals_utc || {};
  const pingTotals = hourlyFootfall?.hourly_gps_ping_activity_utc || {};
  const peakHours = new Set(hourlyFootfall?.peak_visiting_hours_utc || []);
  const records = hourlyFootfall?.records || [];

  const hours = Array.from({ length: 24 }, (_, i) => i);
  const maxVisits = Math.max(1, ...hours.map((h) => Number(visitTotals[String(h)] || 0)));

  return (
    <section className="gp-card" style={{ marginBottom: '1.5rem' }}>
      <h2 className="gp-section-title">Hourly Footfall & GPS Telemetry Activity (UTC)</h2>
      <p className="gp-section-sub">
        24-hour distribution from actual store visit events and PySpark GPS ping counts
      </p>

      <div className="gp-hourly-chart" role="img" aria-label="Hourly visit distribution chart">
        {hours.map((hour) => {
          const visits = Number(visitTotals[String(hour)] || 0);
          const pings = Number(pingTotals[String(hour)] || 0);
          const heightPct = visits > 0 ? Math.max(12, (visits / maxVisits) * 100) : 3;
          const isPeak = peakHours.has(hour);

          return (
            <div
              key={hour}
              className="gp-hour-col"
              title={`Hour ${String(hour).padStart(2, '0')}:00 UTC — ${visits} visits, ${pings} GPS pings`}
            >
              <span style={{ fontSize: '0.68rem', color: visits > 0 ? '#f8fafc' : 'transparent', marginBottom: 4 }}>
                {visits}
              </span>
              <div
                className="gp-hour-bar"
                style={{
                  height: `${heightPct}%`,
                  background: isPeak ? '#38bdf8' : visits > 0 ? '#22c55e' : '#334155',
                }}
              />
              <span className="gp-hour-label">{String(hour).padStart(2, '0')}</span>
            </div>
          );
        })}
      </div>

      {records.length > 0 && (
        <div className="gp-table-wrap" style={{ marginTop: '1rem' }}>
          <table className="gp-table">
            <thead>
              <tr>
                <th>UTC Hour</th>
                <th>Store</th>
                <th>Category</th>
                <th>Visits</th>
                <th>Confirmed</th>
                <th>Unique Devices</th>
                <th>Avg Dwell (min)</th>
                <th>Peak Status</th>
              </tr>
            </thead>
            <tbody>
              {records.map((rec) => (
                <tr key={`${rec.hour_of_day_utc}-${rec.store_id}`}>
                  <td>{String(rec.hour_of_day_utc).padStart(2, '0')}:00</td>
                  <td>{rec.store_name}</td>
                  <td>{rec.store_category}</td>
                  <td>{rec.visit_count}</td>
                  <td>{rec.confirmed_visit_count}</td>
                  <td>{rec.unique_devices}</td>
                  <td>{rec.avg_dwell_minutes}</td>
                  <td>
                    <span className={`gp-badge ${rec.is_peak_hour ? 'confirmed' : 'negligible'}`}>
                      {rec.is_peak_hour ? 'Peak Hour' : 'Off-Peak'}
                    </span>
                  </td>
                </tr>
              ))}
            </tbody>
          </table>
        </div>
      )}
    </section>
  );
}
