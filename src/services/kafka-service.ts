// src/services/kafka-service.ts
import { Kafka, Producer, Consumer, Admin } from 'kafkajs';
import { config } from '../config';
import { sseManager } from './sse-manager';
import { EventPayload } from '../types';

export class KafkaService {
  private kafka: Kafka;
  private producer: Producer;
  private consumer: Consumer;
  private admin: Admin;
  private isInitialized = false;

  constructor() {
    this.kafka = new Kafka({
      clientId: config.kafka.clientId,
      brokers: config.kafka.brokers,
    });

    this.producer = this.kafka.producer();
    this.consumer = this.kafka.consumer({ groupId: config.kafka.groupId });
    this.admin = this.kafka.admin();
  }

  /**
   * Initialize Kafka service
   */
  async initialize(): Promise<void> {
    if (this.isInitialized) {
      return;
    }

    try {
      await this.admin.connect();
      await this.producer.connect();
      await this.consumer.connect();
      
      // Subscribe to master backend updates topic
      await this.consumer.subscribe({ 
        topic: 'master-backend-updates', 
        fromBeginning: true 
      });

      // Run the consumer
      await this.consumer.run({
        eachMessage: async ({ topic, partition, message }) => {
          console.log(`Received message from topic ${topic} partition ${partition}`);
          
          try {
            const messageValue = message.value?.toString();
            if (!messageValue) {
              console.warn('Empty message received');
              return;
            }

            const parsedMessage = JSON.parse(messageValue);
            
            // Process the incoming message and update state
            await this.handleIncomingMessage(parsedMessage);
          } catch (error) {
            console.error('Error processing Kafka message:', error);
          }
        },
      });

      this.isInitialized = true;
      console.log('Kafka service initialized successfully');
    } catch (error) {
      console.error('Failed to initialize Kafka service:', error);
      throw error;
    }
  }

  /**
   * Handle incoming Kafka message
   */
  private async handleIncomingMessage(message: any): Promise<void> {
    // Create an event payload to broadcast to SSE clients
    const eventPayload: EventPayload = {
      type: 'KAFKA_MESSAGE_RECEIVED',
      data: message,
      timestamp: new Date(),
    };

    // Broadcast the event to all connected SSE clients
    sseManager.sendToAll(eventPayload);
    
    console.log('Broadcasted Kafka message to all SSE clients:', eventPayload.type);
  }

  /**
   * Produce a message to a Kafka topic
   */
  async sendMessage(topic: string, message: any, key?: string): Promise<void> {
    try {
      const messageToSend = {
        key: key || undefined,
        value: JSON.stringify(message),
      };

      await this.producer.send({
        topic,
        messages: [messageToSend],
      });

      console.log(`Message sent to topic ${topic}:`, messageToSend.key);
    } catch (error) {
      console.error('Failed to send message to Kafka:', error);
      throw error;
    }
  }

  /**
   * Close Kafka service
   */
  async close(): Promise<void> {
    try {
      await this.consumer.disconnect();
      await this.producer.disconnect();
      await this.admin.disconnect();
      this.isInitialized = false;
      console.log('Kafka service closed successfully');
    } catch (error) {
      console.error('Error closing Kafka service:', error);
      throw error;
    }
  }

  /**
   * Check if Kafka service is initialized
   */
  get initialized(): boolean {
    return this.isInitialized;
  }

  /**
   * Get producer instance (for external use if needed)
   */
  getProducer(): Producer {
    return this.producer;
  }

  /**
   * Get consumer instance (for external use if needed)
   */
  getConsumer(): Consumer {
    return this.consumer;
  }
}

// Singleton instance
export const kafkaService = new KafkaService();