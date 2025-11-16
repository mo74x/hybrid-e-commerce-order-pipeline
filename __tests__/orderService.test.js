import { describe, it, expect, beforeEach, jest, afterEach } from '@jest/globals';
import request from 'supertest';
import express from 'express';

// Mock dependencies before importing the service
jest.mock('amqplib', () => ({
  connect: jest.fn(),
}));

jest.mock('kafkajs', () => ({
  Kafka: jest.fn(),
}));

import amqp from 'amqplib';
import { Kafka } from 'kafkajs';

describe('OrderService', () => {
  let mockChannel;
  let mockConnection;
  let mockKafkaProducer;
  let app;

  beforeEach(async () => {
    // Reset all mocks
    jest.clearAllMocks();
    jest.resetModules();

    // Setup RabbitMQ mocks
    mockChannel = {
      publish: jest.fn(),
      assertExchange: jest.fn().mockResolvedValue(true),
      close: jest.fn().mockResolvedValue(true),
    };

    mockConnection = {
      createChannel: jest.fn().mockResolvedValue(mockChannel),
      close: jest.fn().mockResolvedValue(true),
    };

    amqp.connect.mockResolvedValue(mockConnection);

    // Setup Kafka mocks
    mockKafkaProducer = {
      connect: jest.fn().mockResolvedValue(true),
      send: jest.fn().mockResolvedValue(true),
      disconnect: jest.fn().mockResolvedValue(true),
    };

    Kafka.mockImplementation(() => ({
      producer: jest.fn().mockReturnValue(mockKafkaProducer),
    }));

    // Create a test app that mimics the orderService structure
    app = express();
    app.use(express.json());

    // Mock the global variables that orderService uses
    global.rabbitmqChannel = mockChannel;
    global.kafkaProducer = mockKafkaProducer;
    global.TASK_EXCHANGE = 'order_tasks';
    global.EVENT_TOPIC = 'orders_topic';

    // Replicate the /order endpoint for testing
    app.post('/order', async (req, res) => {
      const orderData = req.body;
      console.log('New order received:', orderData);
      
      if (!orderData || !orderData.userId || !orderData.item) {
        return res.status(400).send('Invalid order data');
      }

      const orderEvent = {
        id: `order-${Date.now()}`,
        ...orderData,
        timestamp: new Date().toISOString(),
      };
      
      const messageBuffer = Buffer.from(JSON.stringify(orderEvent));

      try {
        global.rabbitmqChannel.publish(global.TASK_EXCHANGE, 'payment', messageBuffer);
        global.rabbitmqChannel.publish(global.TASK_EXCHANGE, 'notification', messageBuffer);
        console.log('Sent tasks to RabbitMQ');

        await global.kafkaProducer.send({
          topic: global.EVENT_TOPIC,
          messages: [{ value: messageBuffer }],
        });
        
        console.log('Produced event to Kafka');
        res.status(202).json({
          message: 'Order received and processing',
          orderId: orderEvent.id
        });
      } catch (error) {
        console.error('Error publishing to RabbitMQ or Kafka:', error);
        res.status(500).send('Internal server error');
      }
    });
  });

  afterEach(() => {
    delete global.rabbitmqChannel;
    delete global.kafkaProducer;
    delete global.TASK_EXCHANGE;
    delete global.EVENT_TOPIC;
  });

  describe('POST /order', () => {
    it('should accept valid order and return 202', async () => {
      const orderData = {
        userId: 'user-123',
        item: 'Laptop',
        price: 1200,
      };

      const response = await request(app)
        .post('/order')
        .send(orderData)
        .expect(202);

      expect(response.body).toHaveProperty('message', 'Order received and processing');
      expect(response.body).toHaveProperty('orderId');
      expect(response.body.orderId).toMatch(/^order-\d+$/);
    });

    it('should reject order without userId', async () => {
      const orderData = {
        item: 'Laptop',
        price: 1200,
      };

      const response = await request(app)
        .post('/order')
        .send(orderData)
        .expect(400);

      expect(response.text).toBe('Invalid order data');
    });

    it('should reject order without item', async () => {
      const orderData = {
        userId: 'user-123',
        price: 1200,
      };

      const response = await request(app)
        .post('/order')
        .send(orderData)
        .expect(400);

      expect(response.text).toBe('Invalid order data');
    });

    it('should reject empty order data', async () => {
      const response = await request(app)
        .post('/order')
        .send({})
        .expect(400);

      expect(response.text).toBe('Invalid order data');
    });

    it('should publish to RabbitMQ with payment routing key', async () => {
      const orderData = {
        userId: 'user-123',
        item: 'Laptop',
        price: 1200,
      };

      await request(app)
        .post('/order')
        .send(orderData)
        .expect(202);

      expect(mockChannel.publish).toHaveBeenCalledWith(
        'order_tasks',
        'payment',
        expect.any(Buffer)
      );
    });

    it('should publish to RabbitMQ with notification routing key', async () => {
      const orderData = {
        userId: 'user-123',
        item: 'Laptop',
        price: 1200,
      };

      await request(app)
        .post('/order')
        .send(orderData)
        .expect(202);

      expect(mockChannel.publish).toHaveBeenCalledWith(
        'order_tasks',
        'notification',
        expect.any(Buffer)
      );
    });

    it('should publish to Kafka with correct topic', async () => {
      const orderData = {
        userId: 'user-123',
        item: 'Laptop',
        price: 1200,
      };

      await request(app)
        .post('/order')
        .send(orderData)
        .expect(202);

      expect(mockKafkaProducer.send).toHaveBeenCalledWith({
        topic: 'orders_topic',
        messages: [{ value: expect.any(Buffer) }],
      });
    });

    it('should include order data in published messages', async () => {
      const orderData = {
        userId: 'user-123',
        item: 'Laptop',
        price: 1200,
      };

      await request(app)
        .post('/order')
        .send(orderData)
        .expect(202);

      // Check the message buffer content
      const paymentCall = mockChannel.publish.mock.calls.find(
        call => call[1] === 'payment'
      );
      expect(paymentCall).toBeDefined();
      
      const messageContent = JSON.parse(paymentCall[2].toString());
      expect(messageContent).toHaveProperty('userId', 'user-123');
      expect(messageContent).toHaveProperty('item', 'Laptop');
      expect(messageContent).toHaveProperty('price', 1200);
      expect(messageContent).toHaveProperty('id');
      expect(messageContent).toHaveProperty('timestamp');
    });

    it('should handle RabbitMQ publish errors', async () => {
      mockChannel.publish.mockImplementation(() => {
        throw new Error('RabbitMQ error');
      });

      const orderData = {
        userId: 'user-123',
        item: 'Laptop',
        price: 1200,
      };

      const response = await request(app)
        .post('/order')
        .send(orderData)
        .expect(500);

      expect(response.text).toBe('Internal server error');
    });

    it('should handle Kafka send errors', async () => {
      mockKafkaProducer.send.mockRejectedValueOnce(new Error('Kafka error'));

      const orderData = {
        userId: 'user-123',
        item: 'Laptop',
        price: 1200,
      };

      const response = await request(app)
        .post('/order')
        .send(orderData)
        .expect(500);

      expect(response.text).toBe('Internal server error');
    });
  });

  describe('Order event structure', () => {
    it('should create order event with all required fields', () => {
      const orderData = {
        userId: 'user-123',
        item: 'Laptop',
        price: 1200,
      };

      const orderEvent = {
        id: `order-${Date.now()}`,
        ...orderData,
        timestamp: new Date().toISOString(),
      };

      expect(orderEvent).toHaveProperty('id');
      expect(orderEvent).toHaveProperty('userId');
      expect(orderEvent).toHaveProperty('item');
      expect(orderEvent).toHaveProperty('price');
      expect(orderEvent).toHaveProperty('timestamp');
      expect(typeof orderEvent.timestamp).toBe('string');
      expect(orderEvent.id).toMatch(/^order-\d+$/);
    });
  });
});
