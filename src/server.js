const express = require('express');
const WebSocket = require('ws');
const http = require('http');
const path = require('path');
require('dotenv').config();

const BackpackRelayServer = require('./relay-server');
const { logger } = require('./utils/logger');

// Configuration
const PORT = 7789;
const BACKPACK_WS_URL = process.env.BACKPACK_WS_URL || 'wss://ws.backpack.tf/events';

// Create Express app and HTTP server
const app = express();
const server = http.createServer(app);

// Create relay server instance
const relayServer = new BackpackRelayServer(server, {
  backpackUrl: BACKPACK_WS_URL,
  port: PORT
});

// Express middleware
app.use(express.json());
app.use(express.static(path.join(__dirname, 'public')));

// Health check endpoint
app.get('/health', (req, res) => {
  const status = relayServer.getStatus();
  res.status(status.healthy ? 200 : 503).json(status);
});

// Status endpoint with detailed information
app.get('/status', (req, res) => {
  const status = relayServer.getDetailedStatus();
  res.json(status);
});

// API endpoint to get connected clients count
app.get('/api/clients', (req, res) => {
  res.json({
    connectedClients: relayServer.getConnectedClientsCount(),
    clients: relayServer.getClientsList()
  });
});

// Root endpoint with basic info
app.get('/', (req, res) => {
  res.json({
    service: 'Backpack.tf WebSocket Relay',
    version: '1.0.0',
    status: 'running',
    endpoints: {
      health: '/health',
      status: '/status',
      clients: '/api/clients',
      websocket: `ws://localhost:${PORT}/relay`
    },
    description: 'Relay server that proxies Backpack.tf WebSocket connections to multiple local clients'
  });
});

// Error handling middleware
app.use((err, req, res, next) => {
  logger.error('Express error:', err);
  res.status(500).json({ error: 'Internal server error' });
});

// Graceful shutdown handling
process.on('SIGTERM', () => {
  logger.info('SIGTERM received, shutting down gracefully');
  relayServer.shutdown();
  server.close(() => {
    logger.info('HTTP server closed');
    process.exit(0);
  });
});

process.on('SIGINT', () => {
  logger.info('SIGINT received, shutting down gracefully');
  relayServer.shutdown();
  server.close(() => {
    logger.info('HTTP server closed');
    process.exit(0);
  });
});

// Start the server
relayServer.start().then(() => {
  server.listen(PORT, () => {
    logger.info(`🚀 Backpack.tf WebSocket Relay Server running on port ${PORT}`);
    logger.info(`📊 Health check: http://localhost:${PORT}/health`);
    logger.info(`🔌 WebSocket endpoint: ws://localhost:${PORT}/relay`);
    logger.info(`📋 Status page: http://localhost:${PORT}/status`);
  });
}).catch(error => {
  logger.error('Failed to start relay server:', error);
  process.exit(1);
});

module.exports = app;