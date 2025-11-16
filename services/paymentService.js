import amqp from 'amqplib';

const RABBIT_MQ_URL = 'amqp://user:password@localhost:5672';
const TASK_EXCHANGE = 'order_tasks';
const ROUTING_KEY = 'payment'; // This service only cares about 'payment' tasks

async function startPaymentService(){
    console.log('Starting Payment Service......');
    let connection, channel;
    try {
        connection = await amqp.connect(RABBIT_MQ_URL);
        channel = await connection.createChannel();
    
        await channel.assertExchange(TASK_EXCHANGE, 'direct', { durable: true });
        
        // Create an exclusive, non-durable queue for this service
        const { queue } = await channel.assertQueue('', { exclusive: true });
        
        // Bind the queue to the exchange with our specific routing key
        await channel.bindQueue(queue, TASK_EXCHANGE, ROUTING_KEY);
        
        console.log(`[PaymentService] Waiting for tasks with key '${ROUTING_KEY}'...`);
    
        channel.consume(queue, (msg) => {
          if (msg.content) {
            try {
              const order = JSON.parse(msg.content.toString());
              console.log(`[PaymentService] 💳 Processing payment for Order ${order.id} ($${order.price})`);
              
              // Simulate work (e.g., calling a payment API)
              setTimeout(() => {
                console.log(`[PaymentService] ✅ Payment complete for Order ${order.id}`);
                // Acknowledge the message to remove it from the queue
                channel.ack(msg);
              }, 2000); // 2-second delay
            } catch (err) {
              console.error(`[PaymentService] ❌ Error processing message:`, err);
              channel.nack(msg, false, false); // Reject and don't requeue
            }
          }
        }, { noAck: false }); // We use 'noAck: false' to manually acknowledge

        // Graceful shutdown
        process.on('SIGTERM', async () => {
          console.log('[PaymentService] SIGTERM received, closing connections...');
          if (channel) await channel.close();
          if (connection) await connection.close();
          process.exit(0);
        });

        process.on('SIGINT', async () => {
          console.log('[PaymentService] SIGINT received, closing connections...');
          if (channel) await channel.close();
          if (connection) await connection.close();
          process.exit(0);
        });
    
      } catch (err) {
        console.error('❌ [PaymentService] Error:', err);
        process.exit(1);
      }
}

startPaymentService();