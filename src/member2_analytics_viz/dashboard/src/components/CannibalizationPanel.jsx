import React from 'react';

export default function CannibalizationPanel({ cannibalization }) {
  if (!cannibalization) return null;

  const pairs = cannibalization.pairs || [];
  const dist = cannibalization.risk_category_distribution || {};
  const summary = cannibalization.overall_summary || {};

  return (
    <section className="gp-card">
      <div style={{ display: 'flex', justifyContent: 'space-between', flexWrap: 'wrap', gap: '1rem' }}>
        <div>
          <h2 className="gp-section-title">Store Cannibalization &amp; Visitor Overlap Analysis</h2>
          <p className="gp-section-sub">
            Pairwise 500m catchment area intersection (EPSG:32643) and shared customer device overlap
          </p>
        </div>
        <div style={{ display: 'flex', gap: '0.5rem', flexWrap: 'wrap', alignItems: 'center' }}>
          <span className="gp-badge high">HIGH: {dist.HIGH ?? 0}</span>
          <span className="gp-badge medium">MEDIUM: {dist.MEDIUM ?? 0}</span>
          <span className="gp-badge low">LOW: {dist.LOW ?? 0}</span>
          <span className="gp-badge negligible">NEGLIGIBLE: {dist.NEGLIGIBLE ?? 0}</span>
        </div>
      </div>

      <p style={{ color: '#94a3b8', fontSize: '0.84rem', marginTop: 0 }}>
        Pairs with catchment overlap: <strong>{summary.pairs_with_catchment_overlap ?? 0}</strong> ·
        Pairs with shared visitors: <strong>{summary.pairs_with_shared_visitors ?? 0}</strong> ·
        Max catchment overlap: <strong>{summary.max_catchment_overlap_pct ?? 0}%</strong>
      </p>

      <div className="gp-table-wrap">
        <table className="gp-table">
          <thead>
            <tr>
              <th>Store A</th>
              <th>Store B</th>
              <th>Visitors A / B</th>
              <th>Shared Visitors</th>
              <th>Visitor Overlap %</th>
              <th>Jaccard</th>
              <th>Intersection Area (m²)</th>
              <th>Catchment Overlap %</th>
              <th>Risk</th>
            </tr>
          </thead>
          <tbody>
            {pairs.map((pair) => {
              const cls = pair.cannibalization_risk_category.toLowerCase();
              return (
                <tr key={`${pair.store_a}-${pair.store_b}`}>
                  <td>{pair.store_a}</td>
                  <td>{pair.store_b}</td>
                  <td>
                    {pair.unique_visitors_a} / {pair.unique_visitors_b}
                  </td>
                  <td>{pair.shared_visitors}</td>
                  <td>{pair.visitor_overlap_percentage}%</td>
                  <td>{pair.jaccard_similarity}</td>
                  <td>{pair.catchment_intersection_area.toLocaleString()}</td>
                  <td>{pair.catchment_overlap_percentage}%</td>
                  <td>
                    <span className={`gp-badge ${cls}`}>{pair.cannibalization_risk_category}</span>
                  </td>
                </tr>
              );
            })}
          </tbody>
        </table>
      </div>

      {cannibalization.disclaimer && (
        <div className="gp-banner-info">
          <strong>Methodology Note:</strong> {cannibalization.disclaimer}
        </div>
      )}
    </section>
  );
}
