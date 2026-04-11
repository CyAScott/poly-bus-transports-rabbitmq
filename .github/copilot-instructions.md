# GitHub Copilot Instructions for PolyBus RabbitMQ Transport

## Project Overview

This repository contains **RabbitMQ transport implementations** for the [PolyBus messaging framework](https://github.com/poly-bus/poly-bus). It extends PolyBus with RabbitMQ (AMQP 0.9.1) connectivity, providing unified interfaces across TypeScript, Python, and .NET for building polyglot distributed systems.

### Scope
This is a **transport plugin repository**, not a complete framework. It implements:
- `RabbitMqConfig`: Configuration for RabbitMQ connections and routing
- `RabbitMqTransport`: Transport layer bridging PolyBus to RabbitMQ brokers

Applications use this via the PolyBus library (`poly-bus` npm/PyPI, `Poly.Bus` NuGet), which provides the core messaging API.

## Core Architecture Principles

### Transport Integration Layer
```
Application Code → IPolyBus API → Handler Pipeline → Transaction Management → RabbitMqTransport → AMQP Broker
```

### Key Components in This Repo
1. **RabbitMqConfig**: Connection settings, exchange/queue topology, routing rules
2. **RabbitMqTransport**: Implements transport interface for RabbitMQ AMQP broker
3. **Routing**: Message routing via exchange patterns (Commands/Events/Direct)
4. **Dead-Letter Handling**: Poison pill and retry patterns with DLX/DLQ
5. **Async Channel Adapter**: Wraps blocking AMQP connections in async facades

## Language-Specific Guidelines

### TypeScript (`src/typescript/`)

**Technology Stack:**
- Node.js 14+, TypeScript 5.2+
- `amqplib@0.10.8` for AMQP connectivity
- `poly-bus@0.3.11` (peer dependency)
- Jest for testing, ESLint for linting
- Rollup for multi-target bundling (CommonJS, ESM, UMD)

**Coding Conventions:**
- Use async/await for all asynchronous operations
- Implement interfaces with `implements` keyword
- Export types and interfaces alongside implementations
- Use descriptive variable names (e.g., `connection`, `channel`)
- Handle blocking connections via event pumps (asyncio-like patterns in Node)

**RabbitMQ-Specific:**
- Class `RabbitMqConfig`: connection URI, exchange/queue topology, dead-letter settings
- Class `RabbitMqTransport`: implements transport interface for RabbitMQ
- Routing pattern: `{MessageType}.{Endpoint}.{Name}.{Major}.{Minor}.{Patch}`
- Exchange types: `direct` (Commands), `topic` (Events), `direct` (Direct messages)

**Package Structure:**
- Source: `src/transport/rabbitmq/`
- Main exports: `RabbitMqConfig`, `RabbitMqTransport`
- Output: `dist/` with CommonJS, ESM, UMD targets
- Type definitions: `dist/index.d.ts`

**Build System:**
```bash
npm install          # Install deps
npm run build        # Build all targets
npm test             # Run Jest tests
npm run test:coverage # Coverage report
npm run lint         # ESLint check
npm run lint:fix     # Auto-fix
```

### Python (`src/python/`)

**Technology Stack:**
- Python 3.8-3.12 with full async/await
- `pika>=1.3.0` for AMQP connectivity
- `poly-bus>=0.3.10` (dependency)
- pytest, pytest-asyncio, pytest-cov for testing
- black, isort, flake8, mypy for code quality

**Coding Conventions:**
- Use type hints everywhere (enforced by mypy strict mode)
- Follow PEP 8 style guide (enforced by black/isort)
- Use `async`/`await` for all asynchronous operations
- Implement abstract base classes with `ABC` and `@abstractmethod`
- Use snake_case for variables/functions, PascalCase for classes
- Document with docstrings (Google/NumPy style)

**RabbitMQ-Specific:**
- Class `RabbitMqConfig`: connection parameters, exchange/queue topology, dead-letter settings
- Class `RabbitMqTransport`: implements transport interface for RabbitMQ
- `AsyncChannelAdapter`: wraps pika's blocking channel in async interface
- Routing pattern: `{message_type}.{endpoint}.{name}.{major}.{minor}.{patch}`
- Exchange types: `direct` (Commands), `topic` (Events), `direct` (Direct messages)

**Type Safety Example:**
```python
from abc import ABC, abstractmethod
from typing import Optional

class RabbitMqConfig:
    def __init__(self, connection_string: str) -> None:
        self.connection_string = connection_string
```

**Package Structure:**
- Source: `src/transport/rabbitmq/`
- Main exports: `RabbitMqConfig`, `RabbitMqTransport`
- Tests mirror source structure in `tests/`

**Development:**
```bash
./dev.sh install     # Setup venv and install
./dev.sh test        # Run pytest with coverage
./dev.sh lint        # Check code quality (flake8, mypy)
./dev.sh format      # Format code (black/isort)
./dev.sh type-check  # Run mypy strict
```

### .NET (`src/dotnet/`)

**Technology Stack:**
- .NET Standard 2.1 (cross-platform library)
- `Poly.Bus@0.3.7` (NuGet dependency)
- `RabbitMQ.Client@7.2.0` for AMQP connectivity
- xUnit for testing
- Solution: `PolyBus.Transports.RabbitMq.slnx`

**Coding Conventions:**
- Use PascalCase for public members, camelCase for private
- Implement interfaces explicitly: `public class RabbitMqTransport : ITransport`
- Use `async`/`await` with `Task<T>` return types
- Properties over fields for public APIs
- Use expression bodies for simple members
- Leverage C# modern features (pattern matching, null-coalescing, etc.)

**RabbitMQ-Specific:**
- Class `RabbitMqConfig`: connection string, exchange/queue topology, dead-letter policy
- Class `RabbitMqTransport`: implements transport interface for RabbitMQ
- Routing pattern: `{MessageType.Name}.{Endpoint.Name}.{MajorVersion}.{MinorVersion}.{PatchVersion}`
- Exchange types: routing key patterns for Command/Event/Direct dispatch

**Project Structure:**
- Library: `PolyBus.Transports.RabbitMq/`
- Tests: `PolyBus.Transports.RabbitMq.Tests/`
- Config: `Directory.Build.props` for shared build rules

**Build & Test:**
```bash
dotnet restore       # Restore dependencies
dotnet build         # Build solution
dotnet test          # Run xUnit tests
./lint.sh            # Run static analysis
```

## Cross-Language Consistency

### RabbitMQ Configuration
All implementations must support identical configuration namespacing:

| Concept | TypeScript | Python | .NET |
|---------|-----------|--------|------|
| Config Class | `RabbitMqConfig` | `RabbitMqConfig` | `RabbitMqConfig` |
| Transport Class | `RabbitMqTransport` | `RabbitMqTransport` | `RabbitMqTransport` |
| Connection Property | `connectionString` | `connection_string` | `ConnectionString` |
| Methods | `getExchangeName()` | `get_exchange_name()` | `GetExchangeName()` |
| Properties | `deadLetterExchange` | `dead_letter_exchange` | `DeadLetterExchange` |

### Message Routing Patterns
All implementations use the same routing pattern:
```
{MessageType}.{Endpoint}.{Name}.{Major}.{Minor}.{Patch}
```

**Examples:**
- Commands: `command.my-service.create-order.1.0.0`
- Events: `event.order-service.order-created.1.2.3`
- Direct: `direct.service-name.handler-name.1.0.0`

### Exchange & Queue Topology
All implementations maintain same topology:
- **Command Exchanges**: `direct` binding pattern, routing key = message route
- **Event Exchanges**: `topic` binding pattern, routing key = message route with wildcards
- **Direct Exchanges**: `direct` binding pattern for point-to-point
- **Dead-Letter Queues**: Suffix `.dlq` with TTL/retry configuration

### Connection String Format
Consistent across all languages:
```
amqp://username:password@hostname:port
amqp://user:pass@localhost:5672
```

### API Parity
All implementations must support:
- Same `RabbitMqConfig` properties and methods
- Async/await patterns (fully async transport)
- Transaction semantics via PolyBus's handler pipeline
- Same error handling and exception types
- Connection pooling and resource cleanup
- Dead-letter queue routing

## RabbitMQ-Specific Patterns

### Connection Management
All implementations wrap blocking AMQP connections with async facades:

**TypeScript:**
```typescript
// amqplib returns blocking connection, wrapped with event pump for async support
const connection = await amqplib.connect(url, options);
const channel = await connection.createChannel();
```

**Python:**
```python
# pika BlockingConnection wrapped in AsyncChannelAdapter
connection = pika.BlockingConnection(connection_params)
channel = connection.channel()
# Adapter provides async interface to blocking channel
```

**.NET:**
```csharp
// RabbitMQ.Client provides async-ready API
var connection = await factory.CreateConnectionAsync();
var channel = await connection.CreateChannelAsync();
```

### Routing Key Construction
Generate routing keys consistently using message metadata:

```
exchange_name = type (command/event/direct)
routing_key = {message_type}.{endpoint}.{name}.{major}.{minor}.{patch}
```

### Dead-Letter Queue Pattern
All implementations implement retry/poison-pill handling:
1. Configure DLX on main queue
2. Route expired/rejected messages to `.dlq` queue
3. Implement TTL and max retries on DLQ messages
4. Use message headers to track retry count

### Error Handling Strategy
- **Connection Errors**: Reconnect with backoff
- **Channel Errors**: Recreate channel, maintain queues/exchanges
- **Serialization Errors**: Route to DLQ via PolyBus error handlers
- **Timeout Errors**: Implement per-message timeouts via TTL

## Transport Interface Implementation

`RabbitMqTransport` must implement the PolyBus `ITransport` interface across all languages:

**Key Methods:**
- `start()` / `Start()` - Connect to RabbitMQ, declare exchanges/queues
- `stop()` / `Stop()` - Close channels and connections gracefully
- `send(message)` / `Send(message)` - Publish to appropriate exchange
- `createTransaction()` / `CreateTransaction()` - Create atomic message batch
- `subscribe(handler)` / `Subscribe(handler)` - Register incoming message handler

**Config Integration:**
- `RabbitMqConfig` provides routing, topology, and connection settings
- Transport reads config during `start()` to declare exchanges/queues
- Config includes dead-letter settings, TTL, exchange types, etc.

## Common RabbitMQ Transport Usage Patterns

### Basic Configuration & Setup

**TypeScript:**
```typescript
import { RabbitMqConfig, RabbitMqTransport } from 'poly-bus-rabbitmq';

const config = new RabbitMqConfig({
  connectionString: 'amqp://guest:guest@localhost:5672',
  exchangePrefix: 'my-app'
});

const transport = new RabbitMqTransport(config);
await transport.start();
```

**Python:**
```python
from poly_bus_rabbit_mq import RabbitMqConfig, RabbitMqTransport

config = RabbitMqConfig(connection_string='amqp://guest:guest@localhost:5672')
transport = RabbitMqTransport(config)
await transport.start()
```

**.NET:**
```csharp
var config = new RabbitMqConfig { ConnectionString = "amqp://guest:guest@localhost:5672" };
var transport = new RabbitMqTransport(config);
await transport.Start();
```

### Dead-Letter Queue Configuration
Configure retry/poison-pill handling:

```
Main Queue → Expired/Rejected → DLX → Dead-Letter Queue → Retry Handler
```

**TypeScript:**
```typescript
config.deadLetterExchange = 'dlx-my-app';
config.messageTimeToLive = 30000; // 30 seconds
config.maxRetries = 3;
```

**Python:**
```python
config.dead_letter_exchange = 'dlx-my-app'
config.message_time_to_live = 30000
config.max_retries = 3
```

**.NET:**
```csharp
config.DeadLetterExchange = "dlx-my-app";
config.MessageTimeToLive = 30000;
config.MaxRetries = 3;
```

## Error Handling in RabbitMQ Transport

### Transport-Level Errors
1. **Connection Errors**: Implement exponential backoff reconnection
2. **Channel Errors**: Recover by recreating channel, preserving queue/exchange state
3. **Queue Errors**: Handle full queues, malformed messages
4. **Network Timeouts**: Use reasonable defaults with configurable overrides

### Message-Level Errors
1. **Serialization Errors**: Messages that fail deserialization route to DLQ
2. **Handler Failures**: PolyBus's error handlers determine routing (DLQ vs retry)
3. **Acknowledgment Failures**: Negative ACKs trigger DLX routing
4. **TTL Expiration**: Expired messages automatically route to DLQ

### Implementation Strategy
- Use connection string retries: exponential backoff with jitter
- Implement per-channel error recovery
- Preserve RabbitMQ message metadata for tracing
- Log errors with correlation IDs for debugging

## Testing Guidelines

### Unit Tests
- Test individual transport components (config parsing, routing logic, message serialization)
- Mock RabbitMQ connections and channels
- Test error conditions and edge cases
- Verify routing key generation matches specification

### Integration Tests
- Test complete transport workflow with a real RabbitMQ instance (docker recommended)
- Verify exchanges/queues are declared correctly per config
- Test message send/receive across different message types (Command/Event/Direct)
- Verify dead-letter routing and TTL handling
- Test connection recovery and reconnection logic
- Validate transaction semantics (commit/abort)

### Transport-Specific Test Scenarios
1. **Topology**: Verify exchanges/queues created with correct settings
2. **Routing**: Message routed to correct exchange/queue based on type and config
3. **Dead-Letter**: Expired/rejected messages route to DLQ correctly
4. **Connection**: Lost connections trigger reconnection with backoff
5. **Channel Recovery**: Channel failures recreate without losing state
6. **Transaction Atomicity**: All messages in transaction publish or none do

### Coverage Goals
- Aim for >90% code coverage on transport code
- Focus on critical paths: connection, send, subscribe, error handling
- All public APIs in `RabbitMqConfig` and `RabbitMqTransport` must have tests

## Documentation Standards

### Code Comments
- Document RabbitMQ-specific behavior and AMQP concepts
- Explain routing key patterns and exchange configuration
- Note connection pooling and channel reuse strategies
- Include links to AMQP specification where relevant
- Document dead-letter and retry logic clearly

### README Files
- `src/{language}/README.md`: Language-specific setup and usage
- Include RabbitMQ prerequisites (version, configuration)
- Show connect/subscribe/send examples
- Document configuration options (exchanges, queues, DLQ settings)
- List language-specific considerations and gotchas

### Examples
- Show basic RabbitMQ configuration
- Demonstrate Command/Event/Direct message patterns
- Show error handling and reconnection
- Include dead-letter queue setup examples
- Keep examples simple and runnable

## Code Review Checklist

When generating code:
- [ ] Follows language-specific naming conventions
- [ ] Uses async/await appropriately
- [ ] Includes error handling
- [ ] Has type annotations (TypeScript/Python) or strong typing (.NET)
- [ ] Maintains API parity with other languages
- [ ] Includes relevant tests
- [ ] Follows DRY principle
- [ ] Handles edge cases
- [ ] Documents public APIs
- [ ] Uses appropriate design patterns

## Performance Considerations

- **Async Operations**: All I/O must be asynchronous
- **Handler Pipeline**: Keep handlers lightweight, avoid blocking
- **Message Size**: Be mindful of large payloads
- **Connection Pooling**: Transport implementations should pool connections
- **Memory Management**: Dispose resources properly in all languages

## Security Considerations

- **Message Validation**: Validate incoming messages
- **Serialization**: Prevent injection attacks in JSON handlers
- **Transport Security**: Support TLS/SSL in transport implementations
- **Authentication**: Support auth mechanisms in transports
- **Authorization**: Provide hooks for message-level authorization

## Common Commands

### TypeScript
```bash
cd src/typescript
npm install          # Install dependencies
npm run build        # Build all targets
npm test             # Run tests
npm run test:coverage # Coverage report
npm run lint         # Check code quality
npm run lint:fix     # Auto-fix linting issues
```

### Python
```bash
cd src/python
./dev.sh install     # Setup virtual env and install
./dev.sh test        # Run tests with coverage
./dev.sh lint        # Check code quality
./dev.sh format      # Format code (black/isort)
./dev.sh type-check  # Run mypy
```

### .NET
```bash
cd src/dotnet
dotnet restore       # Restore dependencies
dotnet build         # Build solution
dotnet test          # Run tests
./lint.sh            # Run linting
```

## Resources

- **Main README**: `/README.md`
- **Contributing Guide**: `/CONTRIBUTING.md` (if exists)
- **PolyBus Library**: [GitHub - poly-bus/poly-bus](https://github.com/poly-bus/poly-bus)
- **Language READMEs**: `src/{language}/README.md`
- **RabbitMQ Documentation**: https://www.rabbitmq.com/documentation.html
- **AMQP 0.9.1 Specification**: https://www.rabbitmq.com/amqp-0-9-1-reference.html

## When in Doubt

1. **Consistency First**: Match existing patterns in the codebase
2. **Check Other Languages**: See how feature is implemented in other languages
3. **Test Everything**: Write tests before/during implementation
4. **Document APIs**: All public interfaces need documentation
5. **Ask Questions**: Better to clarify than implement incorrectly
