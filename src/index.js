/**
 * nodeflux — MQTT ↔ WebSocket bridge
 * src/index.js
 *
 * Usage:
 *   npm start
 *   WS_PORT=8080 MQTT_URL=mqtt://broker.local npm start
 */
'use strict';

const mqtt      = require('mqtt');
const WebSocket = require('ws');
const EventEmitter = require('events');

// ── Config ────────────────────────────────────────────────────────────────────
const cfg = {
  mqtt: {
    url:    process.env.MQTT_URL    || 'mqtt://localhost',
    topics: (process.env.MQTT_TOPICS || 'sensors/#').split(','),
    qos:    0,
  },
  ws: {
    port:   parseInt(process.env.WS_PORT || '8080', 10),
  },
  transforms: {},      // populated via cfg.addTransform()
};

// ── Event bus (decouples MQTT from WS layer) ──────────────────────────────────
const bus = new EventEmitter();
bus.setMaxListeners(500);

// ── Transform pipeline ────────────────────────────────────────────────────────
const transforms = new Map();

function addTransform(topicPattern, fn) {
  transforms.set(topicPattern, fn);
}

function applyTransform(topic, msg) {
  for (const [pattern, fn] of transforms) {
    if (topicMatch(pattern, topic)) {
      try { return fn(msg, topic); }
      catch (e) { console.error(`[transform] ${topic}: ${e.message}`); }
    }
  }
  return msg;
}

// Simple MQTT wildcard → regex
function topicMatch(pattern, topic) {
  const re = pattern
    .replace(/\+/g, '[^/]+')
    .replace(/#$/, '.*');
  return new RegExp(`^${re}$`).test(topic);
}

// ── Payload transcoder ────────────────────────────────────────────────────────
function decode(topic, buf) {
  const raw = buf.toString('utf8');
  try {
    return JSON.parse(raw);
  } catch {
    // Try numeric
    const n = parseFloat(raw);
    if (!isNaN(n)) return { value: n, raw };
    // Binary — hex dump for now
    return { hex: buf.toString('hex'), len: buf.length };
  }
}

// ── MQTT client ───────────────────────────────────────────────────────────────
class MqttSource {
  constructor(url, topics) {
    this.client = mqtt.connect(url, {
      reconnectPeriod: 2000,
      connectTimeout:  5000,
    });

    this.stats = { received: 0, errors: 0 };

    this.client.on('connect', () => {
      console.log(`[mqtt] Connected → ${url}`);
      topics.forEach(t => {
        this.client.subscribe(t, { qos: cfg.mqtt.qos }, (err) => {
          if (err) console.error(`[mqtt] Subscribe error on ${t}:`, err);
          else     console.log(`[mqtt] Subscribed: ${t}`);
        });
      });
    });

    this.client.on('message', (topic, buf) => {
      this.stats.received++;
      try {
        let msg = decode(topic, buf);
        msg = applyTransform(topic, msg);
        bus.emit('message', { topic, payload: msg, ts: Date.now() });
      } catch (e) {
        this.stats.errors++;
        console.error(`[mqtt] Parse error on ${topic}:`, e.message);
      }
    });

    this.client.on('error',       err => console.error('[mqtt] Error:', err.message));
    this.client.on('reconnect',   ()  => console.log('[mqtt] Reconnecting…'));
    this.client.on('offline',     ()  => console.log('[mqtt] Offline'));
  }
}

// ── WebSocket server ──────────────────────────────────────────────────────────
class WsServer {
  constructor(port) {
    this.wss   = new WebSocket.Server({ port });
    this.stats = { clients: 0, sent: 0, dropped: 0 };
    this._setupHandlers();
    console.log(`[ws] Listening on :${port}`);
  }

  _setupHandlers() {
    this.wss.on('connection', (ws, req) => {
      this.stats.clients++;
      const ip = req.socket.remoteAddress;
      console.log(`[ws] Client connected  ip=${ip}  total=${this.stats.clients}`);

      ws.isAlive = true;
      ws.on('pong', () => { ws.isAlive = true; });

      ws.on('message', (data) => {
        // Clients can subscribe to specific topic prefixes
        try {
          const cmd = JSON.parse(data);
          if (cmd.subscribe) ws._filter = cmd.subscribe;
        } catch {}
      });

      ws.on('close', () => {
        this.stats.clients = Math.max(0, this.stats.clients - 1);
        console.log(`[ws] Client disconnected  remaining=${this.stats.clients}`);
      });
    });

    // Heartbeat every 30 s
    this._heartbeat = setInterval(() => {
      this.wss.clients.forEach(ws => {
        if (!ws.isAlive) return ws.terminate();
        ws.isAlive = false;
        ws.ping();
      });
    }, 30_000);
  }

  broadcast(envelope) {
    const json = JSON.stringify(envelope);
    this.wss.clients.forEach(ws => {
      if (ws.readyState !== WebSocket.OPEN) return;
      if (ws._filter && !topicMatch(ws._filter, envelope.topic)) return;
      try {
        ws.send(json);
        this.stats.sent++;
      } catch {
        this.stats.dropped++;
      }
    });
  }

  getStats() { return this.stats; }
}

// ── NodeFlux main class ───────────────────────────────────────────────────────
class NodeFlux {
  constructor(options = {}) {
    Object.assign(cfg.mqtt, options.mqtt || {});
    Object.assign(cfg.ws,   options.ws   || {});

    if (options.transform) {
      for (const [pattern, fn] of Object.entries(options.transform)) {
        addTransform(pattern, fn);
      }
    }
  }

  start() {
    this._mqtt = new MqttSource(cfg.mqtt.url, cfg.mqtt.topics);
    this._ws   = new WsServer(cfg.ws.port);

    bus.on('message', (envelope) => {
      this._ws.broadcast(envelope);
    });

    // Status log every 60 s
    this._statusTimer = setInterval(() => {
      const m = this._mqtt.stats;
      const w = this._ws.getStats();
      console.log(
        `[status] mqtt.rx=${m.received}  ws.clients=${w.clients}` +
        `  ws.sent=${w.sent}  ws.dropped=${w.dropped}`
      );
    }, 60_000);

    console.log('[nodeflux] Running');
    return this;
  }

  stop() {
    if (this._mqtt) this._mqtt.client.end();
    if (this._ws)   this._ws.wss.close();
    clearInterval(this._statusTimer);
  }
}

module.exports = { NodeFlux, addTransform };

// ── CLI entrypoint ────────────────────────────────────────────────────────────
if (require.main === module) {
  new NodeFlux({
    mqtt: { url: cfg.mqtt.url, topics: cfg.mqtt.topics },
    ws:   { port: cfg.ws.port },
    transform: {
      // Example: convert raw ADC counts → voltage
      'sensors/adc/+': (msg) => ({
        ...msg,
        voltage: (msg.value * 3.3) / 4095,
        unit: 'V',
      }),
    },
  }).start();

  process.on('SIGINT', () => { console.log('\n[nodeflux] Shutting down'); process.exit(0); });
}
