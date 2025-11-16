# Unit Tests

This project includes comprehensive unit tests for all services.

## Running Tests

```bash
# Run all tests
npm test

# Run tests in watch mode
npm run test:watch

# Run tests with coverage
npm run test:coverage
```

## Test Structure

Tests are located in the `__tests__/` directory:

- `orderService.test.js` - Tests for the order service API endpoint
- `paymentService.test.js` - Tests for payment message processing
- `notificationService.test.js` - Tests for notification message processing
- `analyticsService.test.js` - Tests for analytics event processing

## Test Coverage

The tests cover:

1. **Order Service**
   - Order validation (userId, item required)
   - Order event creation
   - RabbitMQ message publishing
   - Kafka event publishing
   - Error handling

2. **Payment Service**
   - Message processing
   - Payment logging
   - Error handling for invalid JSON
   - Message acknowledgment

3. **Notification Service**
   - Email notification processing
   - Message handling
   - Error handling

4. **Analytics Service**
   - Event processing
   - Kafka consumer setup
   - Message parsing
   - Error handling

## Mocking

All external dependencies are mocked:
- `amqplib` (RabbitMQ) - Mocked connection and channel
- `kafkajs` (Kafka) - Mocked producer and consumer
- `express` - Used with supertest for API testing

## Notes

- Tests use Jest with ES module support
- Fake timers are used for testing setTimeout/setInterval
- All async operations are properly handled

