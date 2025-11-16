import express from 'express';
import amqp from 'amqplib';
import { Kafka } from 'kafkajs';

const app = express();
const PORT = 5555;
app.use(express.json());

// --- RabbitMQ Setup ---
const rabbitmqUrl = 'amqp://user:password@localhost:5672';
const TASK_EXCHANGE = 'order_tasks';
let rabbitmqChannel;

// --- Kafka Setup ---
const KAFKA_URL = 'localhost:9092';
const EVENT_TOPIC = 'orders_topic';
const kafka = new Kafka({ clientId: 'order-producer', brokers: [KAFKA_URL] });
const kafkaProducer = kafka.producer();

async function setupRabbitMQ() {   
try {
          const connection = await amqp.connect(rabbitmqUrl);
          rabbitmqChannel = await connection.createChannel();
          await rabbitmqChannel.assertExchange(TASK_EXCHANGE, 'direct', { durable: true });
          console.log('RabbitMQ connected and exchange created');
} catch (error) {
    console.error('Failed to connect to RabbitMQ**:', error);
    process.exit(1);
}}

async function setupKafka() {
    try {
        await kafkaProducer.connect();
        console.log('Kafka producer connected');
    } catch (error) {
        console.error('Failed to connect to Kafka**:', error);
        process.exit(1);
    }
}
app.post('/order', async (req, res) => {
    const orderData = req.body;
    console.log('New order received:', orderData);
    if (!orderData || !orderData.userId || !orderData.item) {
        return res.status(400).send('Invalid order data');
      }
    
      const orderEvent = {
        id:`order-${Date.now()}`,
        ...orderData,
        timestamp: Date.now().toISOString(),
    };
    const messageBuffer = Buffer.from(JSON.stringify(orderEvent));

    try {
        rabbitmqChannel.publish(TASK_EXCHANGE, 'payment', messageBuffer);
        rabbitmqChannel.publish(TASK_EXCHANGE, 'notification', messageBuffer);
        console.log('Sent tasks to RabbitMQ');

        await kafkaProducer.send({
            topic: EVENT_TOPIC,
            messages: [{ value: messageBuffer }],
          });
          console.log(' Produced event to Kafka');
          res.status(202).json({
            message: 'Order received and processing',
            orderId: orderEvent.id
          });
    } catch (error) {
        console.error('Error publishing to RabbitMQ or Kafka:', error);
        res.status(500).send('Internal server error');
        
    }

})

async function startServer() {
    await setupRabbitMQ();
    await setupKafka();
    
    app.listen(PORT, () => {
      console.log(`🚀 OrderService API running on http://localhost:${PORT}`);
    });
  }
  
  startServer();