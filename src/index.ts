// src/index.ts
import { kafkaService } from './services/kafka-service';
import { outboxProcessor } from './services/outbox-processor';
import { masterBackendPoller } from './services/master-backend-poller';

async function main() {
  console.log('🚀 Starting BFF Event Streaming Service...');

  try {
    // Initialize Kafka service
    console.log('📡 Initializing Kafka service...');
    await kafkaService.initialize();

    // Start outbox processor
    console.log('📦 Starting outbox processor...');
    outboxProcessor.start();

    // Start master backend poller
    console.log('🔄 Starting master backend poller...');
    masterBackendPoller.start();

    console.log('✅ BFF Service started successfully!');
    console.log('📋 Services running:');
    console.log('   - Kafka consumer/producer');
    console.log('   - Outbox processor');
    console.log('   - Master backend poller');
  } catch (error) {
    console.error('❌ Failed to start BFF service:', error);
    process.exit(1);
  }
}

// Handle graceful shutdown
process.on('SIGTERM', () => {
  console.log('Received SIGTERM, shutting down gracefully');
  kafkaService.close();
  outboxProcessor.stop();
  masterBackendPoller.stop();
});

process.on('SIGINT', () => {
  console.log('Received SIGINT, shutting down gracefully');
  kafkaService.close();
  outboxProcessor.stop();
  masterBackendPoller.stop();
});

// Start the application
main();