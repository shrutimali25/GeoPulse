const API_BASE_URL = (import.meta.env.VITE_API_BASE_URL || '').replace(/\/$/, '');

async function requestJson(path, params = {}) {
  const url = new URL(`${API_BASE_URL}${path}`, window.location.origin);
  Object.entries(params).forEach(([key, value]) => {
    if (value !== undefined && value !== null && value !== '') {
      url.searchParams.set(key, String(value));
    }
  });

  const targetUrl = API_BASE_URL ? url.toString() : `${url.pathname}${url.search}`;
  const response = await fetch(targetUrl, {
    headers: {
      Accept: 'application/json',
    },
  });

  if (!response.ok) {
    let detail = `HTTP ${response.status} ${response.statusText}`;
    try {
      const payload = await response.json();
      if (payload && payload.detail) {
        detail = typeof payload.detail === 'string' ? payload.detail : JSON.stringify(payload.detail);
      }
    } catch {
      // keep HTTP status fallback
    }
    throw new Error(`${path}: ${detail}`);
  }

  return response.json();
}

export function fetchDashboardSnapshot() {
  return Promise.all([
    requestJson('/api/v1/overview'),
    requestJson('/api/v1/stores'),
    requestJson('/api/v1/footfall/hourly'),
    requestJson('/api/v1/dwell-duration'),
    requestJson('/api/v1/devices'),
    requestJson('/api/v1/cannibalization'),
    requestJson('/api/v1/visits', { limit: 100 }),
    requestJson('/api/v1/pipeline/status'),
  ]).then(
    ([
      overview,
      stores,
      hourlyFootfall,
      dwellDuration,
      devices,
      cannibalization,
      visits,
      pipelineStatus,
    ]) => ({
      overview,
      stores,
      hourlyFootfall,
      dwellDuration,
      devices,
      cannibalization,
      visits,
      pipelineStatus,
    })
  );
}

export function fetchSpatialDatasets() {
  return Promise.all([
    requestJson('/api/v1/spatial/stores'),
    requestJson('/api/v1/spatial/catchments'),
    requestJson('/api/v1/spatial/gps-pings', { limit: 500 }),
  ]).then(([storesGeoJson, catchmentsGeoJson, gpsPingsGeoJson]) => ({
    storesGeoJson,
    catchmentsGeoJson,
    gpsPingsGeoJson,
  }));
}

export function fetchFilteredVisits(filters) {
  return requestJson('/api/v1/visits', filters);
}
