const WebSocket = require('ws');
const express = require('express');
const http = require('http');
const cors = require('cors');

const app = express();
const server = http.createServer(app);
const PORT = process.env.PORT || 10000;

// Middleware
app.use(cors());
app.use(express.json());

// Storage per connessioni
const devices = new Map();
const clients = new Map();

// WebSocket Server
const wss = new WebSocket.Server({ 
  server,
  perMessageDeflate: false
});

// API REST per health check
app.get('/health', (req, res) => {
  res.json({
    status: 'online',
    devices: devices.size,
    clients: clients.size,
    server: 'Render.com',
    timestamp: new Date().toISOString()
  });
});

// WebSocket connection handler
wss.on('connection', (ws, req) => {
  const url = new URL(req.url, `http://${req.headers.host}`);
  const type = url.searchParams.get('type');
  const deviceId = url.searchParams.get('deviceId') || 'POSTYX_001';
  const clientId = generateId();

  console.log(`🔗 Nuova connessione:`, { type, deviceId, clientId });

  if (type === 'device') {
    handleDeviceConnection(ws, deviceId, clientId);
  } else {
    handleClientConnection(ws, deviceId, clientId);
  }
});

function handleDeviceConnection(ws, deviceId, clientId) {
  // Salva connessione dispositivo
  devices.set(deviceId, ws);
  console.log(`📱 Dispositivo ${deviceId} connesso`);

  // Notifica client
  broadcastToClients(deviceId, {
    type: 'device_status',
    deviceId: deviceId,
    status: 'connected',
    timestamp: new Date().toISOString()
  });

  ws.on('message', (message) => {
    try {
      const data = JSON.parse(message);
      console.log(`📨 Dati da ${deviceId}:`, data);

      // Invia a tutti i client
      broadcastToClients(deviceId, {
        type: 'device_data',
        deviceId: deviceId,
        data: data,
        timestamp: new Date().toISOString()
      });

    } catch (error) {
      console.error(`❌ Errore parsing messaggio:`, error);
    }
  });

  ws.on('close', () => {
    console.log(`📱 Dispositivo ${deviceId} disconnesso`);
    devices.delete(deviceId);
    broadcastToClients(deviceId, {
      type: 'device_status',
      deviceId: deviceId,
      status: 'disconnected',
      timestamp: new Date().toISOString()
    });
  });

  ws.on('error', (error) => {
    console.error(`❌ Errore dispositivo ${deviceId}:`, error);
  });

  // Conferma connessione
  ws.send(JSON.stringify({
    type: 'connection_established',
    deviceId: deviceId,
    serverTime: new Date().toISOString()
  }));
}

function handleClientConnection(ws, deviceId, clientId) {
  // Salva connessione client
  clients.set(clientId, {
    ws: ws,
    deviceId: deviceId,
    connectedAt: new Date()
  });

  console.log(`🌐 Client ${clientId} connesso al dispositivo ${deviceId}`);

  // Invia stato dispositivo
  const device = devices.get(deviceId);
  ws.send(JSON.stringify({
    type: 'device_status',
    deviceId: deviceId,
    status: device ? 'connected' : 'disconnected',
    timestamp: new Date().toISOString()
  }));

  ws.on('message', (message) => {
    try {
      const data = JSON.parse(message);
      console.log(`📤 Comando da client ${clientId}:`, data);

      // Invia al dispositivo
      const device = devices.get(deviceId);
      if (device && device.readyState === WebSocket.OPEN) {
        device.send(JSON.stringify({
          ...data,
          clientId: clientId,
          timestamp: new Date().toISOString()
        }));
        
        // Conferma al client
        ws.send(JSON.stringify({
          type: 'command_sent',
          action: data.action,
          timestamp: new Date().toISOString()
        }));
      } else {
        ws.send(JSON.stringify({
          type: 'error',
          message: 'Dispositivo non connesso',
          deviceId: deviceId
        }));
      }

    } catch (error) {
      console.error(`❌ Errore parsing comando:`, error);
      ws.send(JSON.stringify({
        type: 'error',
        message: 'Comando non valido'
      }));
    }
  });

  ws.on('close', () => {
    console.log(`🌐 Client ${clientId} disconnesso`);
    clients.delete(clientId);
  });

  ws.on('error', (error) => {
    console.error(`❌ Errore client ${clientId}:`, error);
    clients.delete(clientId);
  });
}

function broadcastToClients(deviceId, message) {
  clients.forEach((client, clientId) => {
    if (client.deviceId === deviceId && client.ws.readyState === WebSocket.OPEN) {
      try {
        client.ws.send(JSON.stringify(message));
      } catch (error) {
        console.error(`❌ Errore invio a client ${clientId}:`, error);
      }
    }
  });
}

function generateId() {
  return Math.random().toString(36).substr(2, 9) + Date.now().toString(36);
}

server.listen(PORT, () => {
  console.log(`🚀 Server PostyX Cloud in ascolto sulla porta ${PORT}`);
  console.log(`🌐 Health check disponibile su /health`);
});