// src/services/outbox-processor.ts
import { db } from '../db/connection';
import { outbox } from '../db/schema';
import { eq, and, isNull } from 'drizzle-orm';
import { sseManager } from './sse-manager';
import { EventPayload } from '../types';
import { config } from '../config';

export class OutboxProcessor {
  private isProcessing = false;
  private processingInterval: NodeJS.Timeout | null = null;

  /**
   * Start the outbox processing loop
   */
  start(): void {
    console.log('Starting outbox processor...');
    this.processingInterval = setInterval(
      () => this.processPendingEvents(),
      config.outbox.pollInterval
    );
  }

  /**
   * Stop the outbox processing loop
   */
  stop(): void {
    if (this.processingInterval) {
      clearInterval(this.processingInterval);
      this.processingInterval = null;
    }
    console.log('Outbox processor stopped');
  }

  /**
   * Process pending events from the outbox table
   */
  async processPendingEvents(): Promise<void> {
    if (this.isProcessing) {
      console.log('Outbox processor is already running, skipping this cycle');
      return;
    }

    this.isProcessing = true;

    try {
      // Find unprocessed events, limit the batch size
      const pendingEvents = await db
        .select()
        .from(outbox)
        .where(and(eq(outbox.processed, false)))
        .orderBy(outbox.createdAt)
        .limit(config.outbox.batchSize);

      if (pendingEvents.length === 0) {
        console.log('No pending events in outbox');
        return;
      }

      console.log(`Processing ${pendingEvents.length} pending events`);

      // Process each event
      for (const event of pendingEvents) {
        try {
          // Create an event payload to broadcast to SSE clients
          const eventPayload: EventPayload = {
            type: event.type,
            data: event.payload,
            timestamp: event.createdAt,
          };

          // Broadcast the event to all connected SSE clients
          sseManager.sendToAll(eventPayload);

          // Mark the event as processed
          await db
            .update(outbox)
            .set({ 
              processed: true, 
              processedAt: new Date() 
            })
            .where(eq(outbox.id, event.id));

          console.log(`Processed outbox event: ${event.type} (${event.id})`);
        } catch (error) {
          console.error(`Failed to process outbox event ${event.id}:`, error);
          // Optionally implement retry logic or dead letter queue here
        }
      }
    } catch (error) {
      console.error('Error processing outbox events:', error);
    } finally {
      this.isProcessing = false;
    }
  }

  /**
   * Add an event to the outbox for later processing
   */
  async addToOutbox(type: string, payload: any): Promise<void> {
    try {
      await db.insert(outbox).values({
        type,
        payload,
      });

      console.log(`Added event to outbox: ${type}`);
    } catch (error) {
      console.error('Failed to add event to outbox:', error);
      throw error;
    }
  }

  /**
   * Process a single event immediately and add to outbox for other instances
   */
  async processAndBroadcastEvent(type: string, payload: any): Promise<void> {
    try {
      // First, broadcast to local SSE clients immediately
      const eventPayload: EventPayload = {
        type,
        data: payload,
        timestamp: new Date(),
      };

      sseManager.sendToAll(eventPayload);

      // Then add to outbox for other BFF instances to process
      await this.addToOutbox(type, payload);

      console.log(`Processed and broadcast event: ${type}`);
    } catch (error) {
      console.error('Failed to process and broadcast event:', error);
      throw error;
    }
  }
}

// Singleton instance
export const outboxProcessor = new OutboxProcessor();