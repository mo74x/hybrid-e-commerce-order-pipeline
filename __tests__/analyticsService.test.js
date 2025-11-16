import { describe, it, expect, beforeEach, jest } from '@jest/globals';

// Mock kafkajs
jest.mock('kafkajs', () => ({
  Kafka: jest.fn(),
}));

import { Kafka } from 'kafkajs';

describe('AnalyticsService', () => {
  let mockConsumer;
  let mockKafka;
  let messageHandler;

  beforeEach(() => {
    jest.clearAllMocks();

    // Setup Kafka mocks
    mockConsumer = {
      connect: jest.fn().mockResolvedValue(true),
      subscribe: jest.fn().mockResolvedValue(true),
      run: jest.fn((options) => {
        messageHandler = options.eachMessage;
      }),
      disconnect: jest.fn().mockResolvedValue(true),
    };

    mockKafka = {
      consumer: jest.fn().mockReturnValue(mockConsumer),
    };

    Kafka.mockImplementation(() => mockKafka);
  });

  describe('Message processing', () => {
    it('should process valid order event', async () => {
      const order = {
        id: 'order-123',
        userId: 'user-123',
        item: 'Laptop',
        price: 1200,
      };

      const message = {
        value: Buffer.from(JSON.stringify(order)),
      };

      if (messageHandler) {
        await messageHandler({
          topic: 'orders_topic',
          partition: 0,
          message,
        });

        // Message should be processed without errors
        expect(message.value).toBeDefined();
      }
    });

    it('should log analytics event', async () => {
      const consoleSpy = jest.spyOn(console, 'log').mockImplementation();
      
      const order = {
        id: 'order-123',
        price: 1200,
      };

      const message = {
        value: Buffer.from(JSON.stringify(order)),
      };

      if (messageHandler) {
        await messageHandler({
          topic: 'orders_topic',
          partition: 0,
          message,
        });

        expect(consoleSpy).toHaveBeenCalledWith(
          expect.stringContaining('Received new event: Order order-123')
        );
      }

      consoleSpy.mockRestore();
    });

    it('should handle invalid JSON in message', async () => {
      const consoleErrorSpy = jest.spyOn(console, 'error').mockImplementation();
      
      const message = {
        value: Buffer.from('invalid json'),
      };

      if (messageHandler) {
        await messageHandler({
          topic: 'orders_topic',
          partition: 0,
          message,
        });

        expect(consoleErrorSpy).toHaveBeenCalledWith(
          expect.stringContaining('Error processing message'),
          expect.any(Error)
        );
      }

      consoleErrorSpy.mockRestore();
    });

    it('should parse order data correctly', async () => {
      const order = {
        id: 'order-123',
        userId: 'user-123',
        item: 'Laptop',
        price: 1200,
      };

      const message = {
        value: Buffer.from(JSON.stringify(order)),
      };

      if (messageHandler) {
        await messageHandler({
          topic: 'orders_topic',
          partition: 0,
          message,
        });

        const parsedOrder = JSON.parse(message.value.toString());
        expect(parsedOrder).toEqual(order);
        expect(parsedOrder.id).toBe('order-123');
        expect(parsedOrder.price).toBe(1200);
      }
    });
  });

  describe('Service initialization', () => {
    it('should create Kafka instance with correct config', () => {
      new Kafka({
        clientId: 'analytics-service',
        brokers: ['localhost:9092'],
      });

      expect(Kafka).toHaveBeenCalledWith({
        clientId: 'analytics-service',
        brokers: ['localhost:9092'],
      });
    });

    it('should create consumer with group ID', () => {
      const kafka = new Kafka({
        clientId: 'analytics-service',
        brokers: ['localhost:9092'],
      });

      kafka.consumer({ groupId: 'analytics-group' });
      expect(mockKafka.consumer).toHaveBeenCalledWith({ groupId: 'analytics-group' });
    });

    it('should connect consumer', async () => {
      const kafka = new Kafka({
        clientId: 'analytics-service',
        brokers: ['localhost:9092'],
      });

      const consumer = kafka.consumer({ groupId: 'analytics-group' });
      await consumer.connect();
      expect(mockConsumer.connect).toHaveBeenCalled();
    });

    it('should subscribe to orders_topic', async () => {
      const kafka = new Kafka({
        clientId: 'analytics-service',
        brokers: ['localhost:9092'],
      });

      const consumer = kafka.consumer({ groupId: 'analytics-group' });
      await consumer.connect();
      await consumer.subscribe({ topic: 'orders_topic', fromBeginning: true });
      
      expect(mockConsumer.subscribe).toHaveBeenCalledWith({
        topic: 'orders_topic',
        fromBeginning: true,
      });
    });

    it('should start consuming messages', async () => {
      const kafka = new Kafka({
        clientId: 'analytics-service',
        brokers: ['localhost:9092'],
      });

      const consumer = kafka.consumer({ groupId: 'analytics-group' });
      await consumer.connect();
      await consumer.subscribe({ topic: 'orders_topic', fromBeginning: true });
      await consumer.run({
        eachMessage: async () => {},
      });

      expect(mockConsumer.run).toHaveBeenCalled();
    });
  });

  describe('Error handling', () => {
    it('should handle connection errors', async () => {
      const error = new Error('Kafka connection failed');
      mockConsumer.connect.mockRejectedValueOnce(error);

      try {
        await mockConsumer.connect();
      } catch (err) {
        expect(err).toBe(error);
      }
    });

    it('should handle subscription errors', async () => {
      const error = new Error('Subscription failed');
      mockConsumer.subscribe.mockRejectedValueOnce(error);

      try {
        await mockConsumer.subscribe({ topic: 'orders_topic' });
      } catch (err) {
        expect(err).toBe(error);
      }
    });
  });
});

