// src/services/master-backend-poller.ts
import axios from 'axios';
import { config } from '../config';
import { outboxProcessor } from './outbox-processor';
import { EventPayload } from '../types';

export class MasterBackendPoller {
  private isPolling = false;
  private pollingInterval: NodeJS.Timeout | null = null;

  /**
   * Start the polling process
   */
  start(): void {
    console.log('Starting master backend poller...');
    this.pollingInterval = setInterval(
      () => this.pollMasterBackend(),
      config.polling.interval
    );
  }

  /**
   * Stop the polling process
   */
  stop(): void {
    if (this.pollingInterval) {
      clearInterval(this.pollingInterval);
      this.pollingInterval = null;
    }
    console.log('Master backend poller stopped');
  }

  /**
   * Poll the master backend for updates
   */
  async pollMasterBackend(): Promise<void> {
    if (this.isPolling) {
      console.log('Master backend poller is already running, skipping this cycle');
      return;
    }

    this.isPolling = true;

    try {
      console.log('Polling master backend for updates...');
      
      // Make a request to the master backend
      // This is a placeholder URL - in a real implementation, this would be the actual master backend endpoint
      const response = await axios.get('http://master-backend:3000/api/updates', {
        timeout: 10000, // 10 second timeout
      });

      if (response.status === 200 && response.data) {
        console.log('Received updates from master backend');
        
        // Process the received data
        await this.processMasterBackendUpdates(response.data);
      } else {
        console.log('No updates received from master backend');
      }
    } catch (error) {
      console.error('Error polling master backend:', error);
      
      // In a production system, you might want to implement retry logic here
      // or send an alert if the master backend is consistently unavailable
    } finally {
      this.isPolling = false;
    }
  }

  /**
   * Process updates received from the master backend
   */
  private async processMasterBackendUpdates(data: any): Promise<void> {
    try {
      // Create an event payload to broadcast to SSE clients
      const eventPayload: EventPayload = {
        type: 'MASTER_BACKEND_UPDATE',
        data: data,
        timestamp: new Date(),
      };

      // Process and broadcast the event
      await outboxProcessor.processAndBroadcastEvent(
        eventPayload.type,
        eventPayload.data
      );

      console.log('Processed master backend updates');
    } catch (error) {
      console.error('Error processing master backend updates:', error);
      throw error;
    }
  }
}

// Singleton instance
export const masterBackendPoller = new MasterBackendPoller();