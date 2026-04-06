# PolyBus .NET RabbitMQ Transport

A .NET implementation of the PolyBus RabbitMQ transport.

## Prerequisites

- .NET SDK 10.0+ (tests target .NET 10)
- RabbitMQ server
- RabbitMQ Management API enabled (for integration tests)

## Quick Start

### Setting Up Development Environment

```bash
# Navigate to the dotnet directory
cd src/dotnet

# Restore dependencies
dotnet restore PolyBus.Transports.RabbitMq.slnx

# Build all projects
dotnet build PolyBus.Transports.RabbitMq.slnx
```

### Package Usage

```csharp
using PolyBus;
using PolyBus.Transport.RabbitMq;

var builder = new PolyBusBuilder("my-service");

var rabbitMq = new RabbitMqConfig
{
		ConnectionString = "amqp://guest:guest@localhost:5672",
		QueueName = "my-service"
};

builder.TransportFactory = rabbitMq.Create;

var bus = await builder.Build();
await bus.Start();
```

## Building The Project

```bash
cd src/dotnet
dotnet build PolyBus.Transports.RabbitMq.slnx
```

## Running Tests

```bash
# Run all tests
dotnet test PolyBus.Transports.RabbitMq.slnx

# Run only transport tests
dotnet test PolyBus.Transports.RabbitMq.Tests/PolyBus.Transports.RabbitMq.Tests.csproj

# Collect cross-platform code coverage
dotnet test PolyBus.Transports.RabbitMq.Tests/PolyBus.Transports.RabbitMq.Tests.csproj \
	--collect:"XPlat Code Coverage"
```

## Development Workflow

### Code Quality And Linting

```bash
cd src/dotnet

# Run build + analyzer checks + format verification
./lint.sh

# Auto-fix formatting
dotnet format PolyBus.Transports.RabbitMq.slnx
```

The shared analyzer settings are configured in `Directory.Build.props`.

### Local RabbitMQ Configuration For Tests

Integration tests use this environment variable:

```bash
export RABBITMQ_CONNECTION_STRING="amqp://guest:guest@localhost:5672"
```

Tests create isolated virtual hosts and call the management API on port `15672`.

## Configuration

### RabbitMqConfig

Common options:

- `ConnectionString` (required): AMQP connection URI.
- `QueueName`: endpoint queue name (defaults to bus name).
- `DeadLetterQueueName`: dead-letter queue endpoint.
- `CommandExchangeName`, `EventExchangeName`, `DirectExchangeName`: exchange naming overrides.
- `DelayDelivery`: delayed message exchange prefix.
- `NetworkRecoveryInterval`: reconnect interval.
- `QueueArguments`: queue options (defaults to quorum queue).

### Routing Behavior

Routing keys match the other implementations in this repository:

- Publish format: `MessageType.Endpoint.Name.Major.Minor.Patch`
- Subscribe format: `MessageType.Endpoint.Name.Major.#`

## Dependencies

### Runtime Dependencies

- `Poly.Bus` (core messaging abstractions)
- `RabbitMQ.Client`

### Test Dependencies

- `NUnit`
- `NUnit3TestAdapter`
- `Microsoft.NET.Test.Sdk`

## Common Commands

```bash
cd src/dotnet

# Restore, build, and test
dotnet restore PolyBus.Transports.RabbitMq.slnx
dotnet build PolyBus.Transports.RabbitMq.slnx
dotnet test PolyBus.Transports.RabbitMq.slnx

# Run checks and formatting
./lint.sh
dotnet format PolyBus.Transports.RabbitMq.slnx

# Package the transport project
dotnet pack PolyBus.Transports.RabbitMq/PolyBus.Transports.RabbitMq.csproj -c Release
```

## Troubleshooting

### Environment Issues

1. Verify SDK version:

```bash
dotnet --version
```

2. Ensure RabbitMQ is reachable from your connection string.

3. Confirm management API access on `http://<host>:15672` for test setup.

### Build Or Test Issues

1. Clear artifacts and rebuild:

```bash
dotnet clean PolyBus.Transports.RabbitMq.slnx
dotnet restore PolyBus.Transports.RabbitMq.slnx
dotnet build PolyBus.Transports.RabbitMq.slnx
```

2. If tests fail with connection/setup errors, confirm `RABBITMQ_CONNECTION_STRING` credentials and permissions.

### Formatting And Analyzer Issues

1. Apply automatic fixes:

```bash
dotnet format PolyBus.Transports.RabbitMq.slnx
```

2. Re-run checks:

```bash
./lint.sh
```

## Contributing

1. Follow existing analyzer and formatting rules.
2. Run `./lint.sh` and `dotnet test` before committing.
3. Add or update tests for behavior changes.
4. Keep implementation parity with Python and TypeScript transports where relevant.
5. Update documentation when adding features or configuration options.

## License

See the repository LICENSE file for licensing details.