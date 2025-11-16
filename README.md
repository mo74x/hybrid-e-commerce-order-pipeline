# Hybrid E-Commerce Order Pipeline

A microservices-based e-commerce order processing system that uses **RabbitMQ** for task distribution and **Kafka** for event streaming.

## Architecture

This project demonstrates a hybrid messaging architecture:

- **RabbitMQ**: Used for task distribution (payment processing, notifications)
- **Kafka**: Used for event streaming (analytics, event sourcing)

## Services

### 1. Order Service (`services/orderService.js`)
- REST API endpoint for receiving orders
- Publishes tasks to RabbitMQ (payment, notification)
- Publishes events to Kafka for analytics

### 2. Payment Service (`services/paymentService.js`)
- Consumes payment tasks from RabbitMQ
- Processes payments asynchronously
- Acknowledges completed payments

### 3. Notification Service (`services/notificationService.js`)
- Consumes notification tasks from RabbitMQ
- Sends email notifications
- Handles notification delivery

### 4. Analytics Service (`services/analyticsService.js`)
- Consumes order events from Kafka
- Processes analytics data
- Can be extended to save to database or update dashboards

## Prerequisites

- Node.js (v18+)
- Docker and Docker Compose
- npm or yarn

## Setup

1. **Clone the repository**
   ```bash
   git clone <repository-url>
   cd "Hybrid E-Commerce Order Pipeline"
   ```

2. **Install dependencies**
   ```bash
   npm install
   ```

3. **Start infrastructure services (RabbitMQ, Kafka, Zookeeper)**
   ```bash
   docker-compose up -d
   ```

4. **Start all services**
   ```bash
   npm start
   ```

## Usage

### Create an Order

```bash
curl -X POST http://localhost:5555/order \
  -H "Content-Type: application/json" \
  -d '{
    "userId": "user-123",
    "item": "Laptop",
    "price": 1200
  }'
```

Or use the npm script:
```bash
npm run test-order
```

### Access Management UIs

- **RabbitMQ Management**: http://localhost:15672
  - Username: `user`
  - Password: `password`

## Testing

Run unit tests:
```bash
node --experimental-vm-modules ./node_modules/jest/bin/jest.js
```

Run tests in watch mode:
```bash
node --experimental-vm-modules ./node_modules/jest/bin/jest.js --watch
```

Run tests with coverage:
```bash
node --experimental-vm-modules ./node_modules/jest/bin/jest.js --coverage
```

## Project Structure

```
.
├── services/
│   ├── orderService.js       # Order API and message publishing
│   ├── paymentService.js     # Payment processing
│   ├── notificationService.js # Email notifications
│   └── analyticsService.js   # Analytics event processing
├── __tests__/                # Unit tests
├── docker-compose.yml        # Infrastructure setup
├── package.json              # Dependencies and scripts
└── README.md                 # This file
```

## Technology Stack

- **Node.js** - Runtime environment
- **Express** - REST API framework
- **RabbitMQ** - Message queue for tasks
- **Kafka** - Event streaming platform
- **Jest** - Testing framework
- **Docker** - Containerization

## Features

- ✅ Asynchronous order processing
- ✅ Task distribution via RabbitMQ
- ✅ Event streaming via Kafka
- ✅ Comprehensive unit tests
- ✅ Graceful shutdown handling
- ✅ Error handling and recovery
- ✅ Dockerized infrastructure

## License

ISC

## Author

Mohamed Arafa

