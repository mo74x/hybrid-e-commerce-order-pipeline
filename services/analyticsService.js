import { Kafka } from "kafkajs";

const KAFKA_URL = 'localhost:9092';
const EVENT_TOPIC = 'orders_topic';
const GROUP_ID = 'analytics-group'; // Consumer group ID

async function startAnalyticsService() {
    console.log('Starting Analytics Service...');
    let consumer;
    try {
      const kafka = new Kafka({
        clientId: 'analytics-service',
        brokers: [KAFKA_URL],
      });
  
      consumer = kafka.consumer({ groupId: GROUP_ID });
  
      await consumer.connect();
      console.log('[AnalyticsService] Connected to Kafka');
  
      // Subscribe to the topic from the beginning
      await consumer.subscribe({ topic: EVENT_TOPIC, fromBeginning: true });
  
      await consumer.run({
        eachMessage: async ({ topic, partition, message }) => {
          try {
            const order = JSON.parse(message.value.toString());
            console.log(`[AnalyticsService] 📈 Received new event: Order ${order.id} for $${order.price}`);
            // In a real app, you'd save this to a database, update a dashboard, etc.
          } catch (err) {
            console.error(`[AnalyticsService] ❌ Error processing message:`, err);
          }
        },
      });

      // Graceful shutdown
      process.on('SIGTERM', async () => {
        console.log('[AnalyticsService] SIGTERM received, closing connections...');
        if (consumer) await consumer.disconnect();
        process.exit(0);
      });

      process.on('SIGINT', async () => {
        console.log('[AnalyticsService] SIGINT received, closing connections...');
        if (consumer) await consumer.disconnect();
        process.exit(0);
      });
    } catch (err) {
      console.error('❌ [AnalyticsService] Error:', err);
      process.exit(1);
    }
  }
  
  startAnalyticsService();