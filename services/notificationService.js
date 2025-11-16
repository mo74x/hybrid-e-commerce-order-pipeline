import amqp from 'amqplib';

const RABBIT_MQ_URL = 'amqp://user:password@localhost:5672';
const TASK_EXCHANGE = 'order_tasks';
const ROUTING_KEY = 'notification'; 


async function startNotificationService() {
    console.log('Starting Notification Service...');
    let connection, channel;
    try {
      connection = await amqp.connect(RABBIT_MQ_URL);
      channel = await connection.createChannel();
  
      await channel.assertExchange(TASK_EXCHANGE, 'direct', { durable: true });
      
      // Create an exclusive, non-durable queue
      const { queue } = await channel.assertQueue('', { exclusive: true });
      
      // Bind the queue to the exchange with our specific routing key
      await channel.bindQueue(queue, TASK_EXCHANGE, ROUTING_KEY);
      
      console.log(`[NotificationService] Waiting for tasks with key '${ROUTING_KEY}'...`);
  
      channel.consume(queue, (msg) => {
        if (msg.content) {
          try {
            const order = JSON.parse(msg.content.toString());
            console.log(`[NotificationService] 📧 Sending email for Order ${order.id} to ${order.userId}`);
            
            // Simulate sending email
            setTimeout(() => {
              console.log(`[NotificationService] ✅ Email sent for Order ${order.id}`);
              // Acknowledge the message
              channel.ack(msg);
            }, 1000); // 1-second delay
          } catch (err) {
            console.error(`[NotificationService] ❌ Error processing message:`, err);
            channel.nack(msg, false, false); // Reject and don't requeue
          }
        }
      }, { noAck: false });

      // Graceful shutdown
      process.on('SIGTERM', async () => {
        console.log('[NotificationService] SIGTERM received, closing connections...');
        if (channel) await channel.close();
        if (connection) await connection.close();
        process.exit(0);
      });

      process.on('SIGINT', async () => {
        console.log('[NotificationService] SIGINT received, closing connections...');
        if (channel) await channel.close();
        if (connection) await connection.close();
        process.exit(0);
      });
  
    } catch (err) {
      console.error('❌ [NotificationService] Error:', err);
      process.exit(1);
    }
  }
  
  startNotificationService();