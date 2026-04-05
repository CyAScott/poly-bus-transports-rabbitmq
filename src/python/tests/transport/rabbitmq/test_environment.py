"""Test environment setup for RabbitMQ transport tests."""

import base64
import json
import os
import uuid
from dataclasses import asdict, is_dataclass
from typing import Any, Awaitable, Callable, Dict, List, Optional, Type
from urllib.parse import quote, urlparse

import httpx

from transport.rabbitmq.rabbitmq_transport import RabbitMqTransport

from .alpha_command import AlphaCommand
from .alpha_event import AlphaEvent
from .test_endpoint import TestEndpoint
from .test_logger import create_test_logger


class TestMessageInfo:
    """Simple message metadata used by integration tests."""

    def __init__(
        self,
        *,
        msg_type: str,
        endpoint: str,
        name: str,
        major: int,
        minor: int,
        patch: int,
    ) -> None:
        self.type = msg_type
        self.endpoint = endpoint
        self.name = name
        self.major = major
        self.minor = minor
        self.patch = patch

    def to_header(self) -> str:
        """Serialize metadata into the header format used by the transport."""
        return (
            f"endpoint={self.endpoint}, type={self.type.lower()}, "
            f"name={self.name}, version={self.major}.{self.minor}.{self.patch}"
        )


class TestMessages:
    """Message registry compatible with RabbitMqTransport expectations."""

    def __init__(self) -> None:
        self._by_type: Dict[Type[Any], TestMessageInfo] = {}
        self._by_header: Dict[str, TestMessageInfo] = {}

    def add(self, message_type: Type[Any]) -> TestMessageInfo:
        version = message_type.version()
        info = TestMessageInfo(
            msg_type=message_type.message_type(),
            endpoint=message_type.endpoint(),
            name=message_type.message_name(),
            major=version[0],
            minor=version[1],
            patch=version[2],
        )
        self._by_type[message_type] = info
        self._by_header[info.to_header()] = info
        return info

    def get_message_info(self, message_type: Type[Any]) -> TestMessageInfo:
        return self._by_type[message_type]

    def get_header_by_message_info(self, message_info: TestMessageInfo) -> str:
        return message_info.to_header()

    def get_attribute_from_header(self, header: str) -> Optional[TestMessageInfo]:
        return self._by_header.get(header)


class TestOutgoingMessage:
    """Outgoing message model used by test transactions."""

    def __init__(
        self,
        message: Any,
        message_info: TestMessageInfo,
        endpoint: Optional[str],
    ) -> None:
        self.message = message
        self.message_info = message_info
        self.endpoint = endpoint
        self.headers: Dict[str, str] = {}
        self.body: str = ""
        self.deliver_at: Optional[Any] = None


class TestIncomingMessage:
    """Incoming message model used by test transactions."""

    def __init__(
        self,
        *,
        body: str,
        message_info: TestMessageInfo,
        headers: Dict[str, str],
    ) -> None:
        self.body = body
        self.message_info = message_info
        self.headers = headers
        self.message: Any = body


class TestOutgoingTransaction:
    """Transaction that buffers outgoing messages until commit."""

    def __init__(self, bus: "TestBus") -> None:
        self.bus = bus
        self.outgoing_messages: List[TestOutgoingMessage] = []

    def add(self, message: Any, endpoint: Optional[str] = None) -> TestOutgoingMessage:
        info = self.bus.messages.get_message_info(type(message))
        outgoing = TestOutgoingMessage(message, info, endpoint)
        self.outgoing_messages.append(outgoing)
        return outgoing

    async def commit(self) -> None:
        await self.bus.send(self)


class TestIncomingTransaction:
    """Transaction wrapper for a received message."""

    def __init__(self, bus: "TestBus", incoming_message: TestIncomingMessage) -> None:
        self.bus = bus
        self.incoming_message = incoming_message

    async def commit(self) -> None:
        await self.bus.process(self)


class TestBus:
    """Minimal bus implementation sufficient for RabbitMQ transport tests."""

    def __init__(
        self,
        *,
        name: str,
        transport: RabbitMqTransport,
        messages: TestMessages,
        incoming_pipeline: List[Callable[[Any, Callable[[], Awaitable[None]]], Awaitable[None]]],
        outgoing_pipeline: List[Callable[[Any, Callable[[], Awaitable[None]]], Awaitable[None]]],
    ) -> None:
        self.name = name
        self.transport = transport
        self.messages = messages
        self.incoming_pipeline = incoming_pipeline
        self.outgoing_pipeline = outgoing_pipeline

    async def create_outgoing_transaction(self) -> TestOutgoingTransaction:
        return TestOutgoingTransaction(self)

    def create_incoming_message(
        self, *, body: str, message_info: TestMessageInfo, headers: Dict[str, str]
    ) -> TestIncomingMessage:
        return TestIncomingMessage(body=body, message_info=message_info, headers=headers)

    async def create_incoming_transaction(
        self, incoming_message: TestIncomingMessage
    ) -> TestIncomingTransaction:
        return TestIncomingTransaction(self, incoming_message)

    async def _run_pipeline(
        self,
        handlers: List[Callable[[Any, Callable[[], Awaitable[None]]], Awaitable[None]]],
        transaction: Any,
    ) -> None:
        async def invoke(index: int) -> None:
            if index >= len(handlers):
                return
            await handlers[index](transaction, lambda: invoke(index + 1))

        await invoke(0)

    async def send(self, transaction: TestOutgoingTransaction) -> None:
        await self._run_pipeline(self.outgoing_pipeline, transaction)

    async def process(self, transaction: TestIncomingTransaction) -> None:
        await self._run_pipeline(self.incoming_pipeline, transaction)

    async def start(self) -> None:
        await self.transport.start()

    async def stop(self) -> None:
        await self.transport.stop()


class TestEnvironment:
    """Test environment for RabbitMQ transport tests."""

    def __init__(self) -> None:
        """Initialize test environment."""
        self.logger = create_test_logger("TestEnvironment")
        self.alpha = TestEndpoint()
        self.beta = TestEndpoint()
        self.connection_string = os.getenv(
            "RABBITMQ_CONNECTION_STRING", "amqp://guest:guest@localhost:5672"
        )
        # Use a unique vhost for each test based on test ID
        self.vhost = f"/python-{uuid.uuid4().hex[:16]}"

    async def setup(self) -> None:
        """Set up test environment."""
        await self._create_vhost()
        await self._setup_endpoint(self.alpha, "alpha")
        await self._setup_endpoint(self.beta, "beta")

    async def _create_vhost(self) -> None:
        """Create a virtual host for testing via RabbitMQ Management API."""
        uri = urlparse(self.connection_string)
        vhost_encoded = quote(self.vhost.lstrip("/"), safe="")

        # Create basic auth credentials
        user_pass = f"{uri.username or 'guest'}:{uri.password or 'guest'}"
        auth_bytes = base64.b64encode(user_pass.encode("ascii"))
        auth_header = f"Basic {auth_bytes.decode('ascii')}"

        async with httpx.AsyncClient(
            base_url=f"http://{uri.hostname}:15672/api/",
            headers={"Authorization": auth_header},
            timeout=30.0,
        ) as client:
            # Delete vhost if it exists
            try:
                await client.delete(f"vhosts/{vhost_encoded}")
            except Exception:
                pass  # Ignore if vhost doesn't exist

            # Create new vhost
            response = await client.put(f"vhosts/{vhost_encoded}")
            response.raise_for_status()

    async def _setup_endpoint(self, endpoint: TestEndpoint, name: str) -> None:
        """
        Set up a test endpoint.

        Args:
            endpoint: Test endpoint to configure
            name: Name of the endpoint
        """
        # Note: This is a stub - you'll need to implement the actual PolyBus setup
        # once you have the PolyBus Python library available

        # Configure RabbitMQ transport
        connection_parts = self.connection_string.rstrip("/")
        endpoint.config.connection_string = f"{connection_parts}/{self.vhost.lstrip('/')}"
        endpoint.config.dead_letter_queue_name = f"{name}.dead.letters"
        endpoint.config.queue_name = name
        endpoint.config.log = create_test_logger(f"RabbitMqTransport.{name}")

        messages = TestMessages()
        messages.add(AlphaCommand)
        messages.add(AlphaEvent)

        message_types_by_name: Dict[str, Type[Any]] = {
            AlphaCommand.message_name(): AlphaCommand,
            AlphaEvent.message_name(): AlphaEvent,
        }

        async def serializer(
            transaction: TestOutgoingTransaction,
            next_handler: Callable[[], Awaitable[None]],
        ) -> None:
            for outgoing in transaction.outgoing_messages:
                payload = outgoing.message
                if is_dataclass(payload):
                    payload = asdict(payload)
                elif hasattr(payload, "__dict__"):
                    payload = payload.__dict__
                outgoing.body = json.dumps(payload)
                outgoing.headers["content-type"] = "application/json"
            await next_handler()

        async def deserializer(
            transaction: TestIncomingTransaction,
            next_handler: Callable[[], Awaitable[None]],
        ) -> None:
            incoming = transaction.incoming_message
            payload = json.loads(incoming.body)
            message_type = message_types_by_name.get(incoming.message_info.name)
            if message_type is not None and isinstance(payload, dict):
                incoming.message = message_type(**payload)
            else:
                incoming.message = payload
            await next_handler()

        async def transport_sender(
            transaction: TestOutgoingTransaction,
            next_handler: Callable[[], Awaitable[None]],
        ) -> None:
            await transport.handle(transaction)
            await next_handler()

        placeholder_bus = type("_PlaceholderBus", (), {"name": name})()
        transport = RabbitMqTransport(endpoint.config, placeholder_bus)

        bus = TestBus(
            name=name,
            transport=transport,
            messages=messages,
            incoming_pipeline=[deserializer, endpoint.handler],
            outgoing_pipeline=[serializer, transport_sender],
        )
        transport.bus = bus
        endpoint.bus = bus

        self.logger.info(f"Configured endpoint: {name}")

    async def start(self) -> None:
        """Start both endpoints."""
        if self.alpha.bus:
            await self.alpha.bus.start()
        if self.beta.bus:
            await self.beta.bus.start()

    async def stop(self) -> None:
        """Stop both endpoints."""
        if self.alpha.bus:
            await self.alpha.bus.stop()
        if self.beta.bus:
            await self.beta.bus.stop()
