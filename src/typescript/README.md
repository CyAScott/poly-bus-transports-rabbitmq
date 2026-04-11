# poly-bus-rabbitmq

The RabbitMQ transport for PolyBus.

## Prerequisites

- Node.js 18+
- npm 9+
- RabbitMQ server (for runtime/integration scenarios)

## Installation

```bash
npm install poly-bus-rabbitmq poly-bus@0.3.11
```

## Quick Start

### Setting Up Development Environment

```bash
# Navigate to the typescript directory
cd src/typescript

# Install dependencies
npm install
```

## Usage

```ts
import { PolyBusBuilder } from "poly-bus";
import { RabbitMqConfig } from "poly-bus-rabbitmq";

const builder = new PolyBusBuilder("my-service");

const rabbitMq = new RabbitMqConfig();
rabbitMq.connectionString = "amqp://guest:guest@localhost:5672";
rabbitMq.queueName = "my-service";

builder.withTransport(async (b, bus) => rabbitMq.create(b, bus));
```

## Behavior

The transport mirrors the .NET implementation in this repository:

- Command, event, and direct exchanges.
- Dead-letter queue setup.
- Delayed delivery queues using binary routing segments and TTL dead-letter chaining.
- Routing key format:
  - Publish: `MessageType.Endpoint.Name.Major.Minor.Patch`
  - Subscribe: `MessageType.Endpoint.Name.Major.#`

## Exports

- `RabbitMqConfig`
- `RabbitMqTransport`

## Development

```bash
cd src/typescript
npm install
npm run build
npm test
```

## Building The Project

```bash
cd src/typescript
npm run build
```

## Running Tests

```bash
# Run all tests once
npm test

# Run a specific test file
npx jest src/__tests__/transport/rabbitmq/rabbitmq-transport.test.ts

# Run tests matching a test name pattern
npx jest -t "formats publish routing keys"

# Run RabbitMQ integration tests (creates and deletes its own RabbitMQ virtual host)
# Optional: set RABBITMQ_MANAGEMENT_URL if management API is not on http://localhost:15672
RABBITMQ_CONNECTION_STRING=amqp://guest:guest@localhost:5672 \
npx jest src/__tests__/transport/rabbitmq/rabbitmq-transport.integration.test.ts --runInBand
```

## Development Workflow

### Code Quality

Current package scripts include:

- `npm run build` for TypeScript compilation
- `npm test` for Jest test execution

If you want stricter checks, common additions are:

- `npm run typecheck` using `tsc --noEmit`
- linting with ESLint
- formatting with Prettier

## Configuration

### RabbitMqConfig

Common options:

- `connectionString` (required): AMQP connection URI.
- `queueName`: endpoint queue name.
- `deadLetterQueueName`: dead-letter queue endpoint.
- `commandExchangeName`, `eventExchangeName`, `directExchangeName`: exchange naming overrides.
- `delayDelivery`: delayed message exchange prefix.
- `networkRecoveryIntervalMs`: reconnect interval.

### Routing Behavior

Routing keys mirror the .NET implementation:

- Publish format: `MessageType.Endpoint.Name.Major.Minor.Patch`
- Subscribe format: `MessageType.Endpoint.Name.Major.#`

## Dependencies

### Runtime Dependencies

- `amqplib`
- `poly-bus@0.3.11`

### Development Dependencies

- `typescript`
- `jest`
- `@types/node`
- `@types/amqplib`
- `rimraf`

## Common Commands

```bash
cd src/typescript

# Install, build, and test
npm install
npm run build
npm test

# Clean output
npm run clean

# Inspect generated package files
npm pack --dry-run
```

## Troubleshooting

### Environment Issues

1. Verify Node.js version:

```bash
node --version
npm --version
```

2. Ensure RabbitMQ is reachable via your connection string.

### Build Issues

1. Clean and rebuild:

```bash
npm run clean
npm run build
```

2. If type declaration or module resolution errors appear, delete `node_modules` and reinstall:

```bash
rm -rf node_modules package-lock.json
npm install
```

### Test Issues

1. Run one file directly to isolate failures:

```bash
npx jest src/__tests__/transport/rabbitmq/rabbitmq-transport.test.ts
```

2. Use test name filtering to narrow down behavioral regressions.

## Contributing

1. Run `npm run build` and `npm test` before committing.
2. Add tests for new transport behavior.
3. Keep behavior aligned with the .NET and Python transport implementations.
4. Update README examples and configuration docs when APIs change.

## License

See the repository LICENSE file for licensing details.
