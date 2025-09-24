# Backpack.tf WebSocket Relay - Copilot Instructions

This is a Node.js WebSocket relay service that solves the "one connection per IP" limitation of the Backpack.tf WebSocket API.

## Project Information

- **Type**: Node.js WebSocket Relay Service
- **Language**: JavaScript (Node.js)
- **Main Dependencies**: 
  - `ws` - WebSocket library
  - `express` - Web framework for HTTP endpoints
  - `dotenv` - Environment configuration
- **Purpose**: Relay WebSocket messages from Backpack.tf to multiple local clients
- **Port**: 3001 (configurable via PORT environment variable)

## Project Structure

- `src/server.js` - Main Express server with HTTP endpoints
- `src/relay-server.js` - Core WebSocket relay logic 
- `src/utils/logger.js` - Logging utility
- `.env.example` - Environment configuration template
- `README.md` - Comprehensive documentation

## Key Features

- Single connection to Backpack.tf WebSocket API
- Multiple local client support via relay
- Health monitoring and status endpoints
- Automatic reconnection and heartbeat management
- Graceful shutdown handling
- Comprehensive logging

## Usage

- Start with `npm start` (production) or `npm run dev` (development)
- Connect local clients to `ws://localhost:3001/relay`
- Monitor status at `http://localhost:3001/status`
- Health check at `http://localhost:3001/health`