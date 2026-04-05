"""Test endpoint configuration."""

from typing import Any, Callable, Optional

from transport.rabbitmq import RabbitMqConfig


class TestEndpoint:
    """Test endpoint wrapper for PolyBus testing."""

    def __init__(self) -> None:
        """Initialize test endpoint."""
        self.on_message_received: Callable[[Any], None] = lambda _: None
        self.bus: Optional[Any] = None
        self.builder: Optional[Any] = None  # PolyBusBuilder instance
        self.config: RabbitMqConfig = RabbitMqConfig()
        self._transport: Optional[Any] = None

    @property
    def transport(self) -> Any:
        """Get the RabbitMQ transport from the bus."""
        if self.bus is None:
            return None
        return self.bus.transport

    async def handler(self, transaction: Any, next_handler: Callable) -> None:
        """
        Handle incoming transaction.

        Args:
            transaction: Incoming transaction to process
            next_handler: Next handler in pipeline
        """
        await self.on_message_received(transaction)
        await next_handler()
