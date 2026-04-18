import { API_CONFIG } from '../config/api.config.js';

/**
 * Sensing WebSocket Service
 *
 * Manages the connection to the Docker sensing WebSocket server (port 3001)
 * and provides a callback-based API for the UI.
 */

// Always point to the Docker backend WebSocket port
const BACKEND_WS_PORT = '3001';
const _wsProto = (typeof window !== 'undefined' && window.location.protocol === 'https:') ? 'wss:' : 'ws:';
const _wsHost  = (typeof window !== 'undefined' && window.location.hostname) ? `${window.location.hostname}:${BACKEND_WS_PORT}` : `localhost:${BACKEND_WS_PORT}`;
const SENSING_WS_URL = `${_wsProto}//${_wsHost}/ws/sensing`;

const RECONNECT_DELAYS = [1000, 2000, 4000, 8000, 16000];
const MAX_RECONNECT_ATTEMPTS = 20;
const SIM_FALLBACK_AFTER_ATTEMPTS = 5;
const SIMULATION_INTERVAL = 500; // ms

class SensingService {
  constructor() {
    this._ws = null;
    this._listeners = new Set();
    this._stateListeners = new Set();
    this._reconnectAttempt = 0;
    this._reconnectTimer = null;
    this._simTimer = null;
    this._state = 'disconnected';
    this._dataSource = 'reconnecting';
    this._serverSource = null;
    this._lastMessage = null;
    this._rssiHistory = [];
    this._perNodeRssiHistory = {};
    this._maxHistory = 60;
  }

  start() {
    this._connect();
  }

  stop() {
    this._clearTimers();
    if (this._ws) {
      this._ws.close(1000, 'client stop');
      this._ws = null;
    }
    this._setState('disconnected');
  }

  onData(callback) {
    this._listeners.add(callback);
    if (this._lastMessage) callback(this._lastMessage);
    return () => this._listeners.delete(callback);
  }

  onStateChange(callback) {
    this._stateListeners.add(callback);
    callback(this._state);
    return () => this._stateListeners.delete(callback);
  }

  getRssiHistory() {
    return [...this._rssiHistory];
  }

  /** Get per-node RSSI history (object keyed by node_id). */
  getPerNodeRssiHistory() {
    return { ...(this._perNodeRssiHistory || {}) };
  }

  /** Current connection state. */
  get state() {
    return this._state;
  }

  get dataSource() {
    return this._dataSource;
  }

  _connect() {
    if (this._ws && this._ws.readyState <= WebSocket.OPEN) return;
    this._setState('connecting');

    try {
      this._ws = new WebSocket(SENSING_WS_URL);
    } catch (err) {
      console.warn('[Sensing] WebSocket constructor failed:', err.message);
      this._fallbackToSimulation();
      return;
    }

    this._ws.onopen = () => {
      console.info('[Sensing] Connected to', SENSING_WS_URL);
      this._reconnectAttempt = 0;
      this._stopSimulation();
      this._setState('connected');
      this._detectServerSource();
    };

    this._ws.onmessage = (evt) => {
      try {
        const data = JSON.parse(evt.data);
        this._handleData(data);
      } catch (e) {
        console.warn('[Sensing] Invalid message:', e.message);
      }
    };

    this._ws.onclose = (evt) => {
      console.info('[Sensing] Connection closed (code=%d)', evt.code);
      this._ws = null;
      if (evt.code !== 1000) {
        this._scheduleReconnect();
      } else {
        this._setState('disconnected');
        this._setDataSource('reconnecting');
      }
    };
  }

  _scheduleReconnect() {
    if (this._reconnectAttempt >= MAX_RECONNECT_ATTEMPTS) {
      this._fallbackToSimulation();
      return;
    }

    const delay = RECONNECT_DELAYS[Math.min(this._reconnectAttempt, RECONNECT_DELAYS.length - 1)];
    this._reconnectAttempt++;
    this._setState('reconnecting');
    this._setDataSource('reconnecting');

    this._reconnectTimer = setTimeout(() => {
      this._reconnectTimer = null;
      this._connect();
    }, delay);

    if (this._reconnectAttempt >= SIM_FALLBACK_AFTER_ATTEMPTS && this._state !== 'simulated') {
      this._fallbackToSimulation();
    }
  }

  _fallbackToSimulation() {
    this._setState('simulated');
    this._setDataSource('simulated');
    if (this._simTimer) return;

    this._simTimer = setInterval(() => {
      const data = this._generateSimulatedData();
      this._handleData(data);
    }, SIMULATION_INTERVAL);
  }

  _stopSimulation() {
    if (this._simTimer) {
      clearInterval(this._simTimer);
      this._simTimer = null;
    }
  }

  _generateSimulatedData() {
    const t = Date.now() / 1000;
    return {
      type: 'sensing_update',
      timestamp: t,
      source: 'simulated',
      _simulated: true,
      nodes: [{ node_id: 1, rssi_dbm: -45 + Math.sin(t * 0.5) * 3, position: [2, 0, 1.5] }],
      features: { mean_rssi: -45, variance: 1.0 },
      classification: { presence: true, confidence: 0.9 },
      signal_field: { grid_size: [20, 1, 20], values: new Array(400).fill(0.1) }
    };
  }

  async _detectServerSource() {
    try {
      // For Rust backend, /health is more reliable
      const resp = await fetch(`${API_CONFIG.BASE_URL}/health`);
      if (resp.ok) {
        this._setDataSource('live');
      } else {
        this._setDataSource('live');
      }
    } catch {
      this._setDataSource('live');
    }
  }

  _applyServerSource(rawSource) {
    this._serverSource = rawSource;
    if (rawSource === 'esp32' || rawSource === 'wifi' || rawSource === 'live') {
      this._setDataSource('live');
    } else {
      this._setDataSource('server-simulated');
    }
  }

  _handleData(data) {
    this._lastMessage = data;
    if (data.source && this._state === 'connected' && data.source !== this._serverSource) {
      this._applyServerSource(data.source);
    }
    if (data.features && data.features.mean_rssi != null) {
      this._rssiHistory.push(data.features.mean_rssi);
      if (this._rssiHistory.length > this._maxHistory) this._rssiHistory.shift();
    }

    // Per-node RSSI tracking
    if (data.node_features) {
      for (const nf of data.node_features) {
        if (!this._perNodeRssiHistory[nf.node_id]) {
          this._perNodeRssiHistory[nf.node_id] = [];
        }
        this._perNodeRssiHistory[nf.node_id].push(nf.rssi_dbm);
        if (this._perNodeRssiHistory[nf.node_id].length > this._maxHistory) {
          this._perNodeRssiHistory[nf.node_id].shift();
        }
      }
    }

    // Notify all listeners
    for (const cb of this._listeners) {
      try { cb(data); } catch (e) { console.error(e); }
    }
  }

  _setState(newState) {
    if (newState === this._state) return;
    this._state = newState;
    for (const cb of this._stateListeners) {
      try { cb(newState); } catch (e) {}
    }
  }

  _setDataSource(source) {
    if (source === this._dataSource) return;
    this._dataSource = source;
    for (const cb of this._stateListeners) {
      try { cb(this._state); } catch (e) {}
    }
  }

  _clearTimers() {
    this._stopSimulation();
    if (this._reconnectTimer) {
      clearTimeout(this._reconnectTimer);
      this._reconnectTimer = null;
    }
  }
}

export const sensingService = new SensingService();
