import React, { useEffect, useMemo, useRef, useState } from 'react';
import { Provider } from 'react-redux';
import { applyMiddleware, combineReducers, compose, createStore } from 'redux';
import KeplerGl from '@kepler.gl/components';
import keplerGlReducer, { enhanceReduxMiddleware } from '@kepler.gl/reducers';
import { addDataToMap } from '@kepler.gl/actions';
import { processGeojson } from '@kepler.gl/processors';

class MapErrorBoundary extends React.Component {
  constructor(props) {
    super(props);
    this.state = { hasError: false, message: '' };
  }

  static getDerivedStateFromError(error) {
    return { hasError: true, message: error?.message || 'Unable to render Kepler.gl map.' };
  }

  render() {
    if (this.state.hasError) {
      return (
        <div className="gp-banner-error" style={{ margin: '1rem' }}>
          <strong>Kepler.gl Rendering Error:</strong> {this.state.message}
        </div>
      );
    }
    return this.props.children;
  }
}

function createKeplerStore() {
  const customKeplerReducer = keplerGlReducer.initialState({
    uiState: {
      readOnly: false,
      currentModal: null,
    },
    mapState: {
      latitude: 12.9338,
      longitude: 77.6215,
      zoom: 13.4,
      pitch: 0,
      bearing: 0,
    },
    mapStyle: {
      styleType: 'dark-matter',
    },
  });

  const reducers = combineReducers({
    keplerGl: customKeplerReducer,
  });

  const middlewares = enhanceReduxMiddleware([]);
  return createStore(reducers, {}, compose(applyMiddleware(...middlewares)));
}

export default function KeplerMapPanel({ spatialData, loading, error, onRetry }) {
  const store = useMemo(() => createKeplerStore(), []);
  const containerRef = useRef(null);
  const [dimensions, setDimensions] = useState({ width: 1100, height: 620 });

  useEffect(() => {
    const el = containerRef.current;
    if (!el) return;

    const updateSize = () => {
      const rect = el.getBoundingClientRect();
      if (rect.width > 0 && rect.height > 0) {
        setDimensions({
          width: Math.floor(rect.width),
          height: Math.floor(rect.height),
        });
      }
    };

    updateSize();
    const observer = new ResizeObserver(updateSize);
    observer.observe(el);
    return () => observer.disconnect();
  }, []);

  useEffect(() => {
    if (!spatialData) return;
    const { storesGeoJson, catchmentsGeoJson, gpsPingsGeoJson } = spatialData;
    const datasets = [];

    if (catchmentsGeoJson?.features?.length) {
      datasets.push({
        info: { id: 'store_catchments_500m', label: '500m Store Catchments' },
        data: processGeojson(catchmentsGeoJson),
      });
    }
    if (gpsPingsGeoJson?.features?.length) {
      datasets.push({
        info: { id: 'gps_telemetry_pings', label: 'Cleaned GPS Pings' },
        data: processGeojson(gpsPingsGeoJson),
      });
    }
    if (storesGeoJson?.features?.length) {
      datasets.push({
        info: { id: 'store_locations', label: 'Retail Store Locations' },
        data: processGeojson(storesGeoJson),
      });
    }

    if (datasets.length === 0) return;

    store.dispatch(
      addDataToMap({
        datasets,
        options: {
          centerMap: true,
          readOnly: false,
        },
        config: {
          version: 'v1',
          config: {
            mapState: {
              latitude: 12.9338,
              longitude: 77.6215,
              zoom: 13.4,
            },
            mapStyle: {
              styleType: 'dark-matter',
            },
            visState: {
              layers: [
                {
                  id: 'catchment-polygons-layer',
                  type: 'geojson',
                  config: {
                    dataId: 'store_catchments_500m',
                    label: '500m Store Catchments',
                    color: [56, 189, 248],
                    isVisible: true,
                    visConfig: {
                      opacity: 0.22,
                      strokeOpacity: 0.9,
                      thickness: 2,
                      strokeColor: [56, 189, 248],
                      filled: true,
                      stroked: true,
                    },
                  },
                },
                {
                  id: 'gps-pings-layer',
                  type: 'geojson',
                  config: {
                    dataId: 'gps_telemetry_pings',
                    label: 'Cleaned GPS Pings',
                    color: [34, 197, 94],
                    isVisible: true,
                    visConfig: {
                      opacity: 0.78,
                      radius: 4.5,
                      filled: true,
                      stroked: false,
                    },
                  },
                },
                {
                  id: 'store-locations-layer',
                  type: 'geojson',
                  config: {
                    dataId: 'store_locations',
                    label: 'Retail Store Locations',
                    color: [245, 158, 11],
                    isVisible: true,
                    visConfig: {
                      opacity: 1.0,
                      radius: 10,
                      filled: true,
                      stroked: true,
                      strokeColor: [255, 255, 255],
                      thickness: 2,
                    },
                  },
                },
              ],
            },
          },
        },
      })
    );
  }, [spatialData, store]);

  const mapboxToken = import.meta.env.VITE_MAPBOX_API_TOKEN || '';
  const storeCount = spatialData?.storesGeoJson?.features?.length ?? 0;
  const catchmentCount = spatialData?.catchmentsGeoJson?.features?.length ?? 0;
  const pingCount = spatialData?.gpsPingsGeoJson?.features?.length ?? 0;

  return (
    <section className="gp-card">
      <div style={{ display: 'flex', justifyContent: 'space-between', flexWrap: 'wrap', gap: '1rem', marginBottom: '1rem' }}>
        <div>
          <h2 className="gp-section-title">Kepler.gl Interactive Spatial Map</h2>
          <p className="gp-section-sub" style={{ marginBottom: 0 }}>
            Live GeoJSON layers from FastAPI: {storeCount} retail stores, {catchmentCount} 500m catchments, and {pingCount} GPS telemetry pings
          </p>
        </div>
        <div style={{ display: 'flex', gap: '0.5rem', alignItems: 'center', flexWrap: 'wrap' }}>
          <span className="gp-pill">Stores: {storeCount}</span>
          <span className="gp-pill">Catchments: {catchmentCount}</span>
          <span className="gp-pill">GPS Pings: {pingCount}</span>
        </div>
      </div>

      {error && (
        <div className="gp-banner-error">
          <strong>Failed to load map spatial data:</strong> {error}
          {onRetry && (
            <div style={{ marginTop: '0.75rem' }}>
              <button type="button" className="gp-btn" onClick={onRetry}>
                Retry Map Load
              </button>
            </div>
          )}
        </div>
      )}

      {loading && !spatialData ? (
        <div className="gp-loading">Loading store GeoJSON boundaries, catchments, and GPS pings...</div>
      ) : (
        <div className="gp-map-shell" ref={containerRef}>
          <MapErrorBoundary>
            <Provider store={store}>
              <KeplerGl
                id="geopulse-map"
                mapboxApiAccessToken={mapboxToken}
                width={dimensions.width}
                height={dimensions.height}
              />
            </Provider>
          </MapErrorBoundary>
        </div>
      )}
    </section>
  );
}
