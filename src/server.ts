// src/server.ts
import express, { Request, Response } from 'express';
import { createYoga } from 'graphql-yoga';
import { createServer } from 'http';
import { schema } from './graphql/schema';
import cors from 'cors';
import { config } from './config';
import { sseManager } from './services/sse-manager';
import { SSEConnection } from './types';
import { v4 as uuidv4 } from 'uuid';

const app = express();

// Enable CORS
app.use(cors());

// Create GraphQL Yoga instance
const yoga = createYoga({
  schema,
  graphiql: true, // Enable GraphiQL interface
});

// Handle GraphQL endpoint
app.use(yoga.graphqlEndpoint, yoga);

// SSE endpoint for real-time events
app.get('/events', (req: Request, res: Response) => {
  // Set SSE headers
  res.writeHead(200, {
    'Content-Type': 'text/event-stream',
    'Cache-Control': 'no-cache',
    'Connection': 'keep-alive',
    'Access-Control-Allow-Origin': '*',
  });

  // Create a unique connection ID
  const connectionId = uuidv4();
  
  // Create connection object
  const connection: SSEConnection = {
    id: connectionId,
    res,
    userId: req.query.userId as string || undefined,
    connectedAt: new Date(),
  };

  // Add connection to manager
  sseManager.addConnection(connection);

  // Send initial connection event
  res.write(`data: ${JSON.stringify({ 
    type: 'CONNECTION_ESTABLISHED', 
    data: { connectionId },
    timestamp: new Date().toISOString()
  })}\n\n`);

  // Handle connection close
  req.on('close', () => {
    console.log(`SSE connection closed: ${connectionId}`);
    sseManager.removeConnection(connectionId);
  });

  req.on('disconnect', () => {
    console.log(`SSE connection disconnected: ${connectionId}`);
    sseManager.removeConnection(connectionId);
  });
});

// Health check endpoint
app.get('/health', (req: Request, res: Response) => {
  res.json({ 
    status: 'OK', 
    timestamp: new Date().toISOString(),
    uptime: process.uptime(),
    connections: sseManager.getActiveConnectionCount()
  });
});

// Create HTTP server
const server = createServer(app);

// Graceful shutdown
process.on('SIGTERM', () => {
  console.log('Received SIGTERM, shutting down gracefully');
  sseManager.cleanup();
  server.close(() => {
    console.log('Process terminated');
  });
});

process.on('SIGINT', () => {
  console.log('Received SIGINT, shutting down gracefully');
  sseManager.cleanup();
  server.close(() => {
    console.log('Process terminated');
  });
});

// Start the server
server.listen(config.port, () => {
  console.log(`🚀 BFF Server ready at http://localhost:${config.port}${yoga.graphqlEndpoint}`);
  console.log(`📊 SSE endpoint available at http://localhost:${config.port}/events`);
  console.log(`🏥 Health check available at http://localhost:${config.port}/health`);
});

export { server };