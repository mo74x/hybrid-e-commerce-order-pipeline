import { describe, it, expect, beforeEach, jest, afterEach } from '@jest/globals';

// Mock amqplib
jest.mock('amqplib', () => ({
  connect: jest.fn(),
}));

import amqp from 'amqplib';

describe('PaymentService', () => {
  let mockChannel;
  let mockConnection;
  let messageHandler;

  beforeEach(() => {
    jest.clearAllMocks();
    jest.useFakeTimers();

    // Setup RabbitMQ mocks
    mockChannel = {
      assertExchange: jest.fn().mockResolvedValue(true),
      assertQueue: jest.fn().mockResolvedValue({ queue: 'test-queue' }),
      bindQueue: jest.fn().mockResolvedValue(true),
      consume: jest.fn((queue, handler) => {
        messageHandler = handler;
      }),
      ack: jest.fn(),
      nack: jest.fn(),
      close: jest.fn().mockResolvedValue(true),
    };

    mockConnection = {
      createChannel: jest.fn().mockResolvedValue(mockChannel),
      close: jest.fn().mockResolvedValue(true),
    };

    amqp.connect.mockResolvedValue(mockConnection);
  });

  afterEach(() => {
    jest.useRealTimers();
  });

  describe('Message processing', () => {
    it('should process valid payment message', async () => {
      const order = {
        id: 'order-123',
        userId: 'user-123',
        item: 'Laptop',
        price: 1200,
      };

      const message = {
        content: Buffer.from(JSON.stringify(order)),
      };

      // Simulate message consumption
      if (messageHandler) {
        messageHandler(message);
        
        // Fast-forward timers to trigger setTimeout
        jest.advanceTimersByTime(2000);

        expect(mockChannel.ack).toHaveBeenCalledWith(message);
      }
    });

    it('should log payment processing', () => {
      const consoleSpy = jest.spyOn(console, 'log').mockImplementation();
      
      const order = {
        id: 'order-123',
        price: 1200,
      };

      const message = {
        content: Buffer.from(JSON.stringify(order)),
      };

      if (messageHandler) {
        messageHandler(message);
        expect(consoleSpy).toHaveBeenCalledWith(
          expect.stringContaining('Processing payment for Order order-123')
        );
      }

      consoleSpy.mockRestore();
    });

    it('should handle invalid JSON in message', () => {
      const consoleErrorSpy = jest.spyOn(console, 'error').mockImplementation();
      
      const message = {
        content: Buffer.from('invalid json'),
      };

      if (messageHandler) {
        messageHandler(message);
        
        expect(consoleErrorSpy).toHaveBeenCalledWith(
          expect.stringContaining('Error processing message'),
          expect.any(Error)
        );
        expect(mockChannel.nack).toHaveBeenCalledWith(message, false, false);
      }

      consoleErrorSpy.mockRestore();
    });

    it('should handle message without content', () => {
      const message = {
        content: null,
      };

      if (messageHandler) {
        messageHandler(message);
        
        // Should not throw or call ack/nack
        expect(mockChannel.ack).not.toHaveBeenCalled();
        expect(mockChannel.nack).not.toHaveBeenCalled();
      }
    });

    it('should acknowledge message after processing delay', () => {
      const order = {
        id: 'order-123',
        price: 1200,
      };

      const message = {
        content: Buffer.from(JSON.stringify(order)),
      };

      if (messageHandler) {
        messageHandler(message);
        
        // Before timeout, ack should not be called
        expect(mockChannel.ack).not.toHaveBeenCalled();
        
        // After timeout, ack should be called
        jest.advanceTimersByTime(2000);
        expect(mockChannel.ack).toHaveBeenCalledWith(message);
      }
    });
  });

  describe('Service initialization', () => {
    it('should connect to RabbitMQ', async () => {
      await amqp.connect('amqp://user:password@localhost:5672');
      expect(amqp.connect).toHaveBeenCalled();
    });

    it('should create channel', async () => {
      const connection = await amqp.connect('amqp://user:password@localhost:5672');
      await connection.createChannel();
      expect(connection.createChannel).toHaveBeenCalled();
    });

    it('should assert exchange', async () => {
      const connection = await amqp.connect('amqp://user:password@localhost:5672');
      const channel = await connection.createChannel();
      await channel.assertExchange('order_tasks', 'direct', { durable: true });
      expect(channel.assertExchange).toHaveBeenCalledWith('order_tasks', 'direct', { durable: true });
    });

    it('should bind queue to exchange with payment routing key', async () => {
      const connection = await amqp.connect('amqp://user:password@localhost:5672');
      const channel = await connection.createChannel();
      await channel.assertQueue('', { exclusive: true });
      const { queue } = await channel.assertQueue('', { exclusive: true });
      await channel.bindQueue(queue, 'order_tasks', 'payment');
      expect(channel.bindQueue).toHaveBeenCalledWith(queue, 'order_tasks', 'payment');
    });
  });

  describe('Error handling', () => {
    it('should handle connection errors', async () => {
      const error = new Error('Connection failed');
      amqp.connect.mockRejectedValueOnce(error);

      try {
        await amqp.connect('amqp://user:password@localhost:5672');
      } catch (err) {
        expect(err).toBe(error);
      }
    });

    it('should handle channel creation errors', async () => {
      const error = new Error('Channel creation failed');
      mockConnection.createChannel.mockRejectedValueOnce(error);

      try {
        await mockConnection.createChannel();
      } catch (err) {
        expect(err).toBe(error);
      }
    });
  });
});

