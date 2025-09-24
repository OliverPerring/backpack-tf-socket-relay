#!/usr/bin/env node

/**
 * Simple test client for the Backpack.tf WebSocket Relay
 * This helps verify that the relay is working correctly
 */

const WebSocket = require('ws');

const RELAY_URL = 'ws://localhost:7789/relay';
const CLIENT_NAME = `TestClient-${Date.now()}`;

console.log(`🔌 Connecting test client "${CLIENT_NAME}" to relay...`);

const ws = new WebSocket(RELAY_URL);

let messageCount = 0;
let startTime = Date.now();

ws.on('open', () => {
  console.log('✅ Connected to WebSocket relay');
  
  // Send a ping every 30 seconds to keep connection alive
  setInterval(() => {
    if (ws.readyState === WebSocket.OPEN) {
      ws.send(JSON.stringify({ type: 'ping', clientName: CLIENT_NAME }));
      console.log('💗 Sent ping to relay');
    }
  }, 30000);
});

ws.on('message', (data) => {
  try {
    const message = JSON.parse(data);
    messageCount++;
    
    const elapsed = Math.round((Date.now() - startTime) / 1000);
    
    if (message.type === 'relay_status') {
      console.log(`📋 Relay Status: ${JSON.stringify(message, null, 2)}`);
    } else if (message.type === 'backpack_connected') {
      console.log('🎯 Backpack.tf connection established');
    } else if (message.type === 'backpack_disconnected') {
      console.log('⚠️  Backpack.tf connection lost');
    } else if (message.type === 'pong') {
      console.log('🏓 Received pong from relay');
    } else {
      console.log(`📨 [${elapsed}s] Message #${messageCount}: ${message.event || message.type || 'unknown'}`);
      
      // Log detailed info for the first few messages
      if (messageCount <= 3) {
        console.log(`   📄 Details: ${JSON.stringify(message, null, 2).substring(0, 200)}...`);
      }
    }
    
    // Log statistics every 100 messages
    if (messageCount % 100 === 0) {
      const messagesPerSecond = (messageCount / elapsed).toFixed(2);
      console.log(`📊 Stats: ${messageCount} messages in ${elapsed}s (${messagesPerSecond} msg/s)`);
    }
    
  } catch (error) {
    console.error('❌ Error parsing message:', error);
  }
});

ws.on('close', (code, reason) => {
  console.log(`🔌 Connection closed: ${code} ${reason}`);
  const elapsed = Math.round((Date.now() - startTime) / 1000);
  console.log(`📊 Final stats: ${messageCount} messages received in ${elapsed} seconds`);
});

ws.on('error', (error) => {
  console.error('❌ WebSocket error:', error);
});

// Graceful shutdown
process.on('SIGINT', () => {
  console.log('\n🛑 Shutting down test client...');
  ws.close();
  process.exit(0);
});

console.log('📱 Test client started. Press Ctrl+C to stop.');