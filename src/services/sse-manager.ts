// src/services/sse-manager.ts
import { SSEConnection, EventPayload } from '../types';
import { config } from '../config';

export class SSEManager {
  private connections: Map<string, SSEConnection> = new Map();
  private heartbeatInterval: NodeJS.Timeout | null = null;

  constructor() {
    this.startHeartbeat();
  }

  /**
   * Add a new SSE connection
   */
  addConnection(connection: SSEConnection): void {
    this.connections.set(connection.id, connection);
    console.log(`SSE connection added: ${connection.id}, total: ${this.connections.size}`);
  }

  /**
   * Remove an SSE connection
   */
  removeConnection(id: string): void {
    const connection = this.connections.get(id);
    if (connection) {
      // Close the response stream if still open
      try {
        connection.res.end();
      } catch (error) {
        console.error('Error closing SSE connection:', error);
      }
      this.connections.delete(id);
      console.log(`SSE connection removed: ${id}, total: ${this.connections.size}`);
    }
  }

  /**
   * Send an event to all active connections
   */
  sendToAll(event: EventPayload): void {
    const eventData = `data: ${JSON.stringify(event)}\n\n`;
    
    // Filter out connections that might be closed
    const activeConnections = Array.from(this.connections.entries());
    
    for (const [id, connection] of activeConnections) {
      try {
        connection.res.write(eventData);
      } catch (error) {
        console.error(`Error sending to connection ${id}:`, error);
        // Remove the connection if it's no longer valid
        this.removeConnection(id);
      }
    }
  }

  /**
   * Send an event to a specific connection
   */
  sendToConnection(id: string, event: EventPayload): boolean {
    const connection = this.connections.get(id);
    if (!connection) {
      return false;
    }

    try {
      connection.res.write(`data: ${JSON.stringify(event)}\n\n`);
      return true;
    } catch (error) {
      console.error(`Error sending to connection ${id}:`, error);
      this.removeConnection(id);
      return false;
    }
  }

  /**
   * Send an event to connections filtered by user ID
   */
  sendToUser(userId: string, event: EventPayload): void {
    for (const [id, connection] of this.connections.entries()) {
      if (connection.userId === userId) {
        try {
          connection.res.write(`data: ${JSON.stringify(event)}\n\n`);
        } catch (error) {
          console.error(`Error sending to user ${userId} connection ${id}:`, error);
          this.removeConnection(id);
        }
      }
    }
  }

  /**
   * Get total number of active connections
   */
  getActiveConnectionCount(): number {
    return this.connections.size;
  }

  /**
   * Start heartbeat to keep connections alive
   */
  private startHeartbeat(): void {
    this.heartbeatInterval = setInterval(() => {
      const pingData = `data: ping\n\n`;
      
      for (const [id, connection] of this.connections.entries()) {
        try {
          connection.res.write(pingData);
        } catch (error) {
          console.error(`Error sending heartbeat to connection ${id}:`, error);
          this.removeConnection(id);
        }
      }
    }, config.sse.heartbeatInterval);
  }

  /**
   * Stop the heartbeat interval
   */
  stopHeartbeat(): void {
    if (this.heartbeatInterval) {
      clearInterval(this.heartbeatInterval);
      this.heartbeatInterval = null;
    }
  }

  /**
   * Cleanup method to close all connections
   */
  cleanup(): void {
    this.stopHeartbeat();
    
    for (const [id, connection] of this.connections.entries()) {
      try {
        connection.res.end();
      } catch (error) {
        console.error(`Error ending connection ${id}:`, error);
      }
    }
    
    this.connections.clear();
  }
}

// Singleton instance
export const sseManager = new SSEManager();