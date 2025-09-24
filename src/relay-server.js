const WebSocket = require('ws');
const ReconnectingWebSocket = require('reconnecting-websocket');
const { logger } = require('./utils/logger');
const { EventEmitter } = require('events');

class BackpackRelayServer extends EventEmitter {
  constructor(httpServer, options = {}) {
    super();
    
    this.httpServer = httpServer;
    this.backpackUrl = options.backpackUrl || 'wss://ws.backpack.tf/events';
    this.port = 7789;
    
    // WebSocket servers
    this.clientWss = null;
    this.backpackWs = null;
    
    // Client management
    this.clients = new Map();
    this.clientIdCounter = 0;
    
    // Connection state
    this.isConnectedToBackpack = false;
    this.reconnectAttempts = 0;
    this.maxReconnectAttempts = 10;
    this.reconnectDelay = 5000; // 5 seconds
    
    // Health monitoring
    this.lastMessageTime = Date.now();
    this.messageCount = 0;
    this.healthCheckInterval = null;
    this.HEALTH_CHECK_INTERVAL = 30000; // 30 seconds
    this.MESSAGE_TIMEOUT = 120000; // 2 minutes without messages triggers reconnect
    
    // Statistics
    this.stats = {
      startTime: Date.now(),
      messagesRelayed: 0,
      totalConnections: 0,
      connectionErrors: 0,
      lastBackpackMessage: null
    };
    
    // Heartbeat for client connections
    this.heartbeatInterval = null;
  }

  async start() {
    try {
      // Create WebSocket server for clients
      this.clientWss = new WebSocket.Server({ 
        server: this.httpServer,
        path: '/relay'
      });
      
      this.setupClientWebSocketServer();
      this.connectToBackpack();
      this.startHeartbeat();
      
      logger.info('🎯 Relay server started successfully');
      
    } catch (error) {
      logger.error('❌ Failed to start relay server:', error);
      throw error;
    }
  }

  setupClientWebSocketServer() {
    this.clientWss.on('connection', (ws, req) => {
      const clientId = ++this.clientIdCounter;
      const clientInfo = {
        id: clientId,
        ws: ws,
        ip: req.socket.remoteAddress,
        userAgent: req.headers['user-agent'],
        connectedAt: new Date(),
        isAlive: true,
        messagesSent: 0
      };
      
      this.clients.set(clientId, clientInfo);
      this.stats.totalConnections++;
      
      logger.info(`📱 Client ${clientId} connected from ${clientInfo.ip}`);
      
      // Send welcome message with current status
      ws.send(JSON.stringify({
        type: 'relay_status',
        connected: this.isConnectedToBackpack,
        clientId: clientId,
        message: 'Connected to Backpack.tf WebSocket Relay'
      }));
      
      // If already connected to Backpack, send the latest status
      if (this.isConnectedToBackpack) {
        ws.send(JSON.stringify({
          type: 'backpack_connected',
          timestamp: Date.now()
        }));
      }
      
      // Handle client messages (mostly for heartbeat)
      ws.on('message', (data) => {
        try {
          const message = JSON.parse(data);
          if (message.type === 'ping') {
            clientInfo.isAlive = true;
            ws.send(JSON.stringify({ type: 'pong' }));
          }
        } catch (error) {
          logger.warn(`📱 Invalid message from client ${clientId}:`, error.message);
        }
      });
      
      // Handle client disconnection
      ws.on('close', () => {
        this.clients.delete(clientId);
        logger.info(`📱 Client ${clientId} disconnected`);
      });
      
      // Handle client errors
      ws.on('error', (error) => {
        logger.error(`📱 Client ${clientId} error:`, error);
        this.clients.delete(clientId);
      });
      
      // Heartbeat response
      ws.on('pong', () => {
        clientInfo.isAlive = true;
      });
    });
  }

  connectToBackpack() {
    if (this.backpackWs) {
      this.backpackWs.close();
    }
    
    logger.info(`🔌 Connecting to Backpack.tf WebSocket: ${this.backpackUrl}`);
    
    // Enhanced reconnection options
    const reconnectOptions = {
      WebSocket: WebSocket,
      headers: {
        'User-Agent': 'Backpack.tf-WebSocket-Relay/1.0.0'
      },
      // More aggressive reconnection settings
      connectionTimeout: 5000, // 5 seconds
      maxRetries: Infinity,
      maxReconnectionDelay: 30000, // Max 30 seconds between reconnects
      minReconnectionDelay: 1000, // Min 1 second between reconnects
      reconnectionDelayGrowFactor: 1.3, // Exponential back-off factor
      minUptime: 5000, // Connection must be up for 5 seconds to be considered stable
      debug: false,
    };
    
    try {
      this.backpackWs = new ReconnectingWebSocket(this.backpackUrl, undefined, reconnectOptions);
      
      this.backpackWs.addEventListener('open', (event) => {
        logger.info('✅ Connected to Backpack.tf WebSocket');
        this.isConnectedToBackpack = true;
        this.reconnectAttempts = 0;
        
        // Reset health monitoring
        this.lastMessageTime = Date.now();
        this.messageCount = 0;
        this.startHealthMonitoring();
        
        // Notify all clients about successful connection
        this.broadcastToClients({
          type: 'backpack_connected',
          timestamp: Date.now()
        });
        
        this.emit('backpack_connected');
      });
      
      this.backpackWs.addEventListener('message', (event) => {
        // Update message tracking for health monitoring
        this.lastMessageTime = Date.now();
        this.messageCount++;
        
        try {
          const message = JSON.parse(event.data);
          this.stats.lastBackpackMessage = Date.now();
          this.stats.messagesRelayed++;
          
          // Relay message to all connected clients
          this.broadcastToClients(message);
          
          // Log important message types
          if (message.type) {
            logger.debug(`📨 Relayed message type: ${message.type} to ${this.clients.size} clients`);
          }
          
        } catch (error) {
          logger.error('❌ Error processing Backpack.tf message:', error);
        }
      });
      
      this.backpackWs.addEventListener('close', (event) => {
        const msg = `🔌 Backpack.tf WebSocket closed: Code: ${event.code}, Reason: ${event.reason || 'No reason provided'}, Clean: ${event.wasClean}`;
        logger.warn(msg);
        this.isConnectedToBackpack = false;
        
        // Stop health monitoring when connection closes
        this.stopHealthMonitoring();
        
        // Notify clients about disconnection
        this.broadcastToClients({
          type: 'backpack_disconnected',
          code: event.code,
          reason: event.reason || 'No reason provided',
          timestamp: Date.now()
        });
        
        this.emit('backpack_disconnected', { code: event.code, reason: event.reason });
      });
      
      this.backpackWs.addEventListener('error', (event) => {
        const errorDetails = {
          message: event.message || 'No message',
          error: event.error || 'No error object',
          type: event.type || 'Unknown type',
          target: event.target ? event.target.url : 'No target URL',
        };
        const msg = `❌ Backpack.tf WebSocket error: ${JSON.stringify(errorDetails, null, 2)}`;
        logger.error(msg);
        this.stats.connectionErrors++;
        this.isConnectedToBackpack = false;
        
        // Notify clients about error
        this.broadcastToClients({
          type: 'backpack_error',
          error: errorDetails.message,
          timestamp: Date.now()
        });
        
        this.emit('backpack_error', errorDetails);
      });
      
    } catch (error) {
      logger.error('❌ Failed to create Backpack.tf WebSocket connection:', error);
    }
  }

  startHealthMonitoring() {
    if (this.healthCheckInterval) {
      clearInterval(this.healthCheckInterval);
    }

    this.healthCheckInterval = setInterval(() => {
      const timeSinceLastMessage = Date.now() - this.lastMessageTime;

      if (timeSinceLastMessage > this.MESSAGE_TIMEOUT) {
        const msg = `🚨 No messages received for ${Math.round(timeSinceLastMessage / 1000)}s, forcing reconnect`;
        logger.warn(msg);

        // Force reconnection by closing the connection
        if (this.backpackWs && this.backpackWs.readyState === WebSocket.OPEN) {
          this.backpackWs.reconnect();
        }
      } else {
        // Log periodic health status
        const msg = `💚 Health check: ${this.messageCount} messages received, last message ${Math.round(timeSinceLastMessage / 1000)}s ago`;
        logger.debug(msg);
      }
    }, this.HEALTH_CHECK_INTERVAL);
  }

  stopHealthMonitoring() {
    if (this.healthCheckInterval) {
      clearInterval(this.healthCheckInterval);
      this.healthCheckInterval = null;
    }
  }

  scheduleReconnect() {
    // ReconnectingWebSocket handles reconnection automatically
    // This method is kept for compatibility but does nothing
    logger.info('🔄 Reconnection is handled automatically by ReconnectingWebSocket');
  }

  broadcastToClients(message) {
    const messageStr = JSON.stringify(message);
    let sentCount = 0;
    
    this.clients.forEach((client, clientId) => {
      if (client.ws.readyState === WebSocket.OPEN) {
        try {
          client.ws.send(messageStr);
          client.messagesSent++;
          sentCount++;
        } catch (error) {
          logger.error(`❌ Error sending to client ${clientId}:`, error);
          this.clients.delete(clientId);
        }
      } else {
        // Clean up dead connections
        this.clients.delete(clientId);
      }
    });
    
    if (sentCount > 0) {
      logger.debug(`📡 Broadcasted message to ${sentCount} clients`);
    }
  }

  startHeartbeat() {
    this.heartbeatInterval = setInterval(() => {
      this.clientWss.clients.forEach((ws) => {
        const client = Array.from(this.clients.values()).find(c => c.ws === ws);
        if (client) {
          if (!client.isAlive) {
            logger.info(`💔 Client ${client.id} failed heartbeat, terminating`);
            ws.terminate();
            this.clients.delete(client.id);
            return;
          }
          
          client.isAlive = false;
          ws.ping();
        }
      });
    }, 30000); // 30 seconds
  }

  getStatus() {
    return {
      healthy: this.isConnectedToBackpack,
      backpackConnected: this.isConnectedToBackpack,
      connectedClients: this.clients.size,
      uptime: Date.now() - this.stats.startTime,
      messagesRelayed: this.stats.messagesRelayed
    };
  }

  getDetailedStatus() {
    return {
      service: 'Backpack.tf WebSocket Relay',
      version: '1.0.0',
      status: {
        healthy: this.isConnectedToBackpack,
        backpackConnected: this.isConnectedToBackpack,
        reconnectAttempts: this.reconnectAttempts,
        maxReconnectAttempts: this.maxReconnectAttempts
      },
      clients: {
        connected: this.clients.size,
        total: this.stats.totalConnections
      },
      statistics: {
        uptime: Date.now() - this.stats.startTime,
        startTime: new Date(this.stats.startTime).toISOString(),
        messagesRelayed: this.stats.messagesRelayed,
        connectionErrors: this.stats.connectionErrors,
        lastBackpackMessage: this.stats.lastBackpackMessage ? new Date(this.stats.lastBackpackMessage).toISOString() : null,
        messageCount: this.messageCount,
        lastMessageTime: new Date(this.lastMessageTime).toISOString(),
        timeSinceLastMessage: Date.now() - this.lastMessageTime,
        healthMonitoringActive: this.healthCheckInterval !== null
      },
      configuration: {
        backpackUrl: this.backpackUrl,
        port: this.port,
        heartbeatInterval: 30000
      }
    };
  }

  getConnectedClientsCount() {
    return this.clients.size;
  }

  getClientsList() {
    return Array.from(this.clients.values()).map(client => ({
      id: client.id,
      ip: client.ip,
      userAgent: client.userAgent,
      connectedAt: client.connectedAt.toISOString(),
      messagesSent: client.messagesSent,
      isAlive: client.isAlive
    }));
  }

  shutdown() {
    logger.info('🛑 Shutting down relay server...');
    
    // Clear heartbeat
    if (this.heartbeatInterval) {
      clearInterval(this.heartbeatInterval);
    }
    
    // Stop health monitoring
    this.stopHealthMonitoring();
    
    // Close Backpack.tf connection
    if (this.backpackWs) {
      this.backpackWs.close();
    }
    
    // Close all client connections
    this.clients.forEach((client) => {
      client.ws.close(1001, 'Server shutting down');
    });
    
    // Close client WebSocket server
    if (this.clientWss) {
      this.clientWss.close();
    }
    
    logger.info('✅ Relay server shutdown complete');
  }
}

module.exports = BackpackRelayServer;