// server.js - Smart Agriculture WebSocket Server
// Database saves throttled to once every 60 seconds
// UV Index alerts when transitioning between high/low

require('dotenv').config();

const express = require('express');
const http = require('http');
const WebSocket = require('ws');
const mongoose = require('mongoose');
const path = require('path');
const os = require('os');

const app = express();
const server = http.createServer(app);
const wss = new WebSocket.Server({ server });

// ============================================
// CONFIGURATION
// ============================================
const DB_SAVE_INTERVAL = 60 * 1000; // Save to database every 60 seconds

// UV Alert Thresholds
const UV_HIGH_THRESHOLD = 5;  // UV > 5 is considered "High"

// Get local IP address for display
function getLocalIP() {
  const interfaces = os.networkInterfaces();
  for (const name of Object.keys(interfaces)) {
    for (const iface of interfaces[name]) {
      if (iface.family === 'IPv4' && !iface.internal) {
        return iface.address;
      }
    }
  }
  return '127.0.0.1';
}

const LOCAL_IP = getLocalIP();
const PORT = process.env.PORT || 3000;
const MONGODB_URI = process.env.MONGODB_URI || 'mongodb://127.0.0.1:27017/smart_agriculture';

// MongoDB Connection
mongoose.connect(MONGODB_URI)
  .then(() => console.log('✅ Connected to MongoDB'))
  .catch(err => console.error('❌ MongoDB connection error:', err));

// Schemas
const sensorSchema = new mongoose.Schema({
  Date: String,
  Time: String,
  UV: Number,
  RN: Number,
  MO: Number,
  TP: Number,
  HM: Number,
  HI: Number,
  Pump: Number,
  deviceId: String,
  rssi: Number,
  timestamp: { type: Date, default: Date.now },
});

const alertSchema = new mongoose.Schema({
  type: String,        // 'uv_high', 'uv_low', etc.
  message: String,
  previousValue: Number,
  currentValue: Number,
  timestamp: { type: Date, default: Date.now },
});

const Sensor = mongoose.model('Sensor', sensorSchema);
const Alert = mongoose.model('Alert', alertSchema);

// Client tracking
let espClient = null;
const dashboardClients = new Map();
let clientIdCounter = 0;

// Database throttling
let lastDbSaveTime = 0;
let lastSensorData = null;

// UV State tracking for alerts
let previousUVState = null; // 'high' or 'low' or null (unknown)
let previousUVValue = null;

function getUVState(uvIndex) {
  if (uvIndex === undefined || uvIndex === null || isNaN(uvIndex)) {
    return null;
  }
  return uvIndex > UV_HIGH_THRESHOLD ? 'high' : 'low';
}

function getUVAlertMessage(fromState, toState, uvValue) {
  if (toState === 'high') {
    return `⚠️ UV Index has risen to HIGH (${uvValue.toFixed(1)}) - Take precautions!`;
  } else {
    return `✅ UV Index has dropped to SAFE levels (${uvValue.toFixed(1)})`;
  }
}

// Broadcast alert to all dashboards
function broadcastAlert(alert) {
  const alertMsg = JSON.stringify({ type: 'alert', data: alert });
  
  dashboardClients.forEach((info, client) => {
    if (client.readyState === WebSocket.OPEN) {
      client.send(alertMsg);
    }
  });
  
  console.log(`🚨 Alert broadcast: ${alert.message}`);
}

// WebSocket Connection Handler
wss.on('connection', (ws, req) => {
  const clientIP = req.socket.remoteAddress;
  const clientId = ++clientIdCounter;
  
  console.log(`\n🔌 [${clientId}] New connection from: ${clientIP}`);
  
  ws.send(JSON.stringify({ 
    type: 'welcome', 
    message: 'Connected to Smart Agriculture Server',
    clientId: clientId,
    timestamp: new Date().toISOString()
  }));

  ws.on('message', async (message) => {
    try {
      const data = JSON.parse(message.toString());
      
      // Handle client identification
      if (data.type === 'device') {
        espClient = ws;
        dashboardClients.delete(ws);
        console.log(`🌱 [${clientId}] ESP32 Device registered: ${data.id}`);
        return;
      }
      
      if (data.type === 'dashboard') {
        dashboardClients.set(ws, { id: clientId, connectedAt: new Date() });
        if (espClient === ws) espClient = null;
        console.log(`🖥️  [${clientId}] Dashboard registered. Total dashboards: ${dashboardClients.size}`);
        
        // Send latest reading to newly connected dashboard
        try {
          const latest = await Sensor.findOne().sort({ timestamp: -1 });
          if (latest) {
            ws.send(JSON.stringify({ type: 'sensor', data: latest }));
            console.log(`📤 [${clientId}] Sent latest data to new dashboard`);
          }
          
          // Send recent alerts
          const recentAlerts = await Alert.find().sort({ timestamp: -1 }).limit(5);
          if (recentAlerts.length > 0) {
            ws.send(JSON.stringify({ type: 'recent_alerts', data: recentAlerts }));
          }
        } catch (e) {
          console.log('Could not send latest to new dashboard');
        }
        return;
      }

      // Check if this is sensor data
      if (data.UV !== undefined || data.TP !== undefined) {
        if (!espClient) {
          espClient = ws;
          dashboardClients.delete(ws);
          console.log(`🌱 [${clientId}] ESP32 identified by sensor data`);
        }

        // ========================================
        // UV ALERT DETECTION
        // ========================================
        const currentUVState = getUVState(data.UV);
        
        if (currentUVState !== null && previousUVState !== null && currentUVState !== previousUVState) {
          // UV state has changed! Create alert
          const alert = {
            type: currentUVState === 'high' ? 'uv_high' : 'uv_low',
            message: getUVAlertMessage(previousUVState, currentUVState, data.UV),
            previousValue: previousUVValue,
            currentValue: data.UV,
            timestamp: new Date()
          };
          
          // Save alert to database
          const newAlert = new Alert(alert);
          await newAlert.save();
          
          // Broadcast to all dashboards
          broadcastAlert(alert);
        }
        
        // Update previous state
        if (currentUVState !== null) {
          previousUVState = currentUVState;
          previousUVValue = data.UV;
        }
        // ========================================

        // Store latest data
        lastSensorData = data;

        // Check if we should save to database (throttled to every 60 seconds)
        const now = Date.now();
        const timeSinceLastSave = now - lastDbSaveTime;
        let savedToDb = false;
        
        if (timeSinceLastSave >= DB_SAVE_INTERVAL) {
          // Save to database
          const newReading = new Sensor({
            Date: data.Date,
            Time: data.Time,
            UV: data.UV,
            RN: data.RN,
            MO: data.MO,
            TP: data.TP,
            HM: data.HM,
            HI: data.HI,
            Pump: data.Pump,
            deviceId: data.deviceId,
            rssi: data.rssi,
          });

          await newReading.save();
          lastDbSaveTime = now;
          savedToDb = true;
          console.log(`💾 Data saved to MongoDB (next save in ${DB_SAVE_INTERVAL/1000}s)`);
        }

        // Always broadcast to dashboards (real-time updates)
        const broadcastMsg = JSON.stringify({ type: 'sensor', data });
        let sentCount = 0;
        
        dashboardClients.forEach((info, client) => {
          if (client.readyState === WebSocket.OPEN) {
            client.send(broadcastMsg);
            sentCount++;
          }
        });
        
        // Log broadcast only when saving to DB (reduces console spam)
        if (savedToDb) {
          console.log(`📡 Broadcast to ${sentCount}/${dashboardClients.size} dashboard(s)`);
        }
      }
    } catch (err) {
      console.error(`❌ [${clientId}] Error:`, err.message);
    }
  });

  ws.on('close', () => {
    console.log(`🔌 [${clientId}] Disconnected`);
    dashboardClients.delete(ws);
    if (espClient === ws) {
      espClient = null;
      console.log('🌱 ESP32 disconnected');
    }
  });

  ws.on('error', (err) => {
    console.error(`❌ [${clientId}] Error:`, err.message);
  });
});

// Middleware
app.use((req, res, next) => {
  res.header('Access-Control-Allow-Origin', '*');
  res.header('Access-Control-Allow-Headers', 'Origin, X-Requested-With, Content-Type, Accept');
  next();
});

app.use(express.json());
app.use(express.static(path.join(__dirname, 'public')));

// REST API Endpoints
app.get('/api/status', (req, res) => {
  const now = Date.now();
  const nextSaveIn = Math.max(0, DB_SAVE_INTERVAL - (now - lastDbSaveTime));
  
  res.json({
    server: 'running',
    espConnected: espClient !== null,
    dashboardClients: dashboardClients.size,
    mongodb: mongoose.connection.readyState === 1 ? 'connected' : 'disconnected',
    dbSaveInterval: DB_SAVE_INTERVAL / 1000,
    nextDbSaveIn: Math.round(nextSaveIn / 1000),
    currentUVState: previousUVState,
    timestamp: new Date().toISOString()
  });
});

app.get('/api/latest', async (req, res) => {
  try {
    if (lastSensorData) {
      res.json(lastSensorData);
    } else {
      const latest = await Sensor.findOne().sort({ timestamp: -1 });
      res.json(latest || { message: 'No data yet' });
    }
  } catch (err) {
    res.status(500).json({ error: err.message });
  }
});

app.get('/api/readings', async (req, res) => {
  try {
    const limit = parseInt(req.query.limit) || 50;
    const readings = await Sensor.find().sort({ timestamp: -1 }).limit(limit);
    res.json(readings);
  } catch (err) {
    res.status(500).json({ error: err.message });
  }
});

app.get('/api/alerts', async (req, res) => {
  try {
    const limit = parseInt(req.query.limit) || 20;
    const alerts = await Alert.find().sort({ timestamp: -1 }).limit(limit);
    res.json(alerts);
  } catch (err) {
    res.status(500).json({ error: err.message });
  }
});

app.post('/api/control', (req, res) => {
  const { command } = req.body;

  if (!command) {
    return res.status(400).json({ error: 'Missing command' });
  }

  if (espClient && espClient.readyState === WebSocket.OPEN) {
    espClient.send(JSON.stringify({ command }));
    console.log(`🎮 Command sent to ESP32: ${command}`);
    res.json({ success: true, message: 'Command sent' });
  } else {
    res.status(503).json({ error: 'ESP32 not connected' });
  }
});

// Start server
server.listen(PORT, '0.0.0.0', () => {
  console.log('\n========================================');
  console.log('  Smart Agriculture Server Started');
  console.log('========================================');
  console.log(`🌐 Local:    http://localhost:${PORT}`);
  console.log(`🌐 Network:  http://${LOCAL_IP}:${PORT}`);
  console.log(`📡 WebSocket: ws://${LOCAL_IP}:${PORT}`);
  console.log(`💾 DB Save Interval: ${DB_SAVE_INTERVAL/1000} seconds`);
  console.log(`☀️  UV Alert Threshold: >${UV_HIGH_THRESHOLD} = High`);
  console.log('========================================\n');
}); 