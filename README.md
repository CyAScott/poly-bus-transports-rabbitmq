# PolyBus RabbitMQ Transport

RabbitMQ transport implementation for PolyBus message bus framework.

## Overview

This repository contains RabbitMQ transport implementations for PolyBus in both .NET and Python.

## Projects

### .NET Implementation

Located in `src/dotnet/`

- **PolyBus.Transports.RabbitMq** - Core RabbitMQ transport library
- **PolyBus.Transports.RabbitMq.Tests** - Comprehensive test suite

See [.NET README](src/dotnet/README.md) for details.

### Python Implementation

Located in `src/python/`

- **transport/rabbitmq** - Python RabbitMQ transport library
- **tests/transport/rabbitmq** - Python test suite (translated from .NET)

See [Python README](src/python/README.md) for details.

## Requirements

### .NET
- .NET 8.0 or later
- RabbitMQ server

### Python
- Python 3.8+
- poly-bus>=0.3.10
- RabbitMQ server

## Getting Started

### .NET

```bash
cd src/dotnet
dotnet restore
dotnet build
dotnet test
```

### Python

```bash
cd src/python
pip install -e ".[dev]"
pytest tests/transport/rabbitmq/
```

## License

See LICENSE file for details.
