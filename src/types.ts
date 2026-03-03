// src/types.ts
export interface BusinessEntity {
  id: string;
  status: string;
  data: Record<string, any>;
  updatedAt: Date;
}

export interface OutboxEvent {
  id: string;
  type: string;
  payload: Record<string, any>;
  processed: boolean;
  createdAt: Date;
  processedAt?: Date;
}

export interface KafkaMessage {
  key?: string;
  value: string;
  topic: string;
  partition: number;
  offset: string;
  timestamp: string;
}

export interface SSEConnection {
  id: string;
  res: any; // Express response object
  userId?: string;
  connectedAt: Date;
}

export interface EventPayload {
  type: string;
  data: any;
  timestamp: Date;
}