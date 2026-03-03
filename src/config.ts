// src/config.ts
import dotenv from 'dotenv';

dotenv.config();

export const config = {
  port: parseInt(process.env.PORT || '4000'),
  db: {
    host: process.env.DB_HOST || 'localhost',
    port: parseInt(process.env.DB_PORT || '5432'),
    user: process.env.DB_USER || 'postgres',
    password: process.env.DB_PASSWORD || 'postgres',
    database: process.env.DB_NAME || 'bff_event_streaming',
  },
  kafka: {
    brokers: process.env.KAFKA_BROKERS?.split(',') || ['localhost:9092'],
    clientId: process.env.KAFKA_CLIENT_ID || 'bff-service',
    groupId: process.env.KAFKA_GROUP_ID || 'bff-consumer-group',
  },
  sse: {
    heartbeatInterval: parseInt(process.env.SSE_HEARTBEAT_INTERVAL || '30000'), // 30 seconds
    maxRetries: parseInt(process.env.SSE_MAX_RETRIES || '5'),
    reconnectDelay: parseInt(process.env.SSE_RECONNECT_DELAY || '1000'), // Initial delay in ms
  },
  outbox: {
    pollInterval: parseInt(process.env.OUTBOX_POLL_INTERVAL || '5000'), // 5 seconds
    batchSize: parseInt(process.env.OUTBOX_BATCH_SIZE || '100'),
  },
  polling: {
    interval: parseInt(process.env.POLLING_INTERVAL || '300000'), // 5 minutes
  },
};