"""RabbitMQ transport tests - Python translation of C# tests."""

import asyncio
import time
from datetime import datetime, timedelta

import pytest

from .alpha_command import AlphaCommand
from .alpha_event import AlphaEvent
from .test_environment import TestEnvironment


@pytest.fixture
async def test_env():
    """Create and setup test environment."""
    env = TestEnvironment()
    await env.setup()
    yield env
    await env.stop()


@pytest.mark.asyncio
@pytest.mark.timeout(300)  # 5 minutes timeout
async def test_send_before_starting(test_env: TestEnvironment) -> None:
    """Test sending a message before starting the transport."""
    # Arrange
    message_received = asyncio.Event()

    def on_message(_: object) -> None:
        # This should not be called
        message_received.set()

    test_env.alpha.on_message_received = on_message

    # Act - should not throw an error because the transaction should be able
    # to save the message for sending later
    transaction = await test_env.beta.bus.create_outgoing_transaction()
    transaction.add(AlphaCommand(name="Test"))
    await transaction.commit()

    # Assert
    assert test_env.alpha.transport is None or test_env.alpha.transport.channel is None
    assert (
        test_env.alpha.transport is None or test_env.alpha.transport.connection is None
    )
    assert test_env.beta.transport is None or test_env.beta.transport.channel is None
    assert (
        test_env.beta.transport is None or test_env.beta.transport.connection is None
    )
    assert not message_received.is_set()


@pytest.mark.asyncio
@pytest.mark.timeout(300)
async def test_send_after_started(test_env: TestEnvironment) -> None:
    """Test sending a message after starting the transport."""
    # Arrange
    message_received = asyncio.Event()

    def on_message(_: object) -> None:
        message_received.set()

    test_env.alpha.on_message_received = on_message

    # Act - send a command from beta endpoint to alpha endpoint
    await test_env.start()

    transaction = await test_env.beta.bus.create_outgoing_transaction()
    transaction.add(AlphaCommand(name="Test"))
    await transaction.commit()
    await asyncio.wait_for(message_received.wait(), timeout=10.0)

    # Assert
    assert test_env.alpha.transport.channel is not None
    assert test_env.alpha.transport.connection is not None
    assert test_env.beta.transport.channel is not None
    assert test_env.beta.transport.connection is not None
    assert message_received.is_set()


@pytest.mark.asyncio
@pytest.mark.timeout(300)
async def test_send_with_explicit_endpoint(test_env: TestEnvironment) -> None:
    """Test sending a message to an explicit endpoint (dead letter queue)."""
    # Arrange
    message_received = asyncio.Event()

    def on_message(_: object) -> None:
        # This should not be called
        message_received.set()

    test_env.alpha.on_message_received = on_message

    # Act - send to the dead letters queue instead of normal processing queue
    await test_env.start()
    endpoint = test_env.alpha.transport.dead_letter_endpoint
    transaction = await test_env.alpha.bus.create_outgoing_transaction()
    transaction.add(AlphaCommand(name="Test"), endpoint=endpoint)
    await transaction.commit()

    # Assert
    assert not message_received.is_set()
    # Verify message is in dead letter queue:
    result = await test_env.alpha.transport.channel.basic_get(endpoint, auto_ack=True)
    assert result is not None


@pytest.mark.asyncio
@pytest.mark.timeout(300)
async def test_send_with_headers(test_env: TestEnvironment) -> None:
    """Test sending a message with custom headers."""
    # Arrange
    header_key = "X-Custom-Header"
    header_value = "HeaderValue"
    received_header = asyncio.Future()

    def on_message(message: object) -> None:
        # Extract header value from incoming message
        header_val = message.incoming_message.headers.get(header_key, "")
        received_header.set_result(header_val)
        pass

    test_env.alpha.on_message_received = on_message

    # Act - send a command with a custom header
    await test_env.start()

    transaction = await test_env.alpha.bus.create_outgoing_transaction()
    message = transaction.add(AlphaCommand(name="Test"))
    message.headers[header_key] = header_value
    await transaction.commit()
    actual_header_value = await asyncio.wait_for(received_header, timeout=10.0)

    # Assert
    assert actual_header_value == header_value


@pytest.mark.asyncio
@pytest.mark.timeout(300)
async def test_send_with_delay(test_env: TestEnvironment) -> None:
    """Test sending a message with delayed delivery."""
    # Arrange
    delay_seconds = 5  # 5 seconds
    start_time = time.time()
    elapsed_time = asyncio.Future()

    def on_message(_: object) -> None:
        elapsed = time.time() - start_time
        elapsed_time.set_result(elapsed)

    test_env.alpha.on_message_received = on_message

    # Act - send a command with delayed delivery
    await test_env.start()

    transaction = await test_env.alpha.bus.create_outgoing_transaction()
    message = transaction.add(AlphaCommand(name="Test"))
    message.deliver_at = datetime.utcnow() + timedelta(seconds=delay_seconds)
    await transaction.commit()
    elapsed = await asyncio.wait_for(elapsed_time, timeout=delay_seconds + 5.0)

    # Assert - allow 1 second of leeway
    assert delay_seconds - 1.0 <= elapsed <= delay_seconds + 1.0
    test_env.alpha.config.log.info(f"Elapsed time for delayed message: {elapsed:.0f}ms")


@pytest.mark.asyncio
@pytest.mark.timeout(300)
async def test_send_with_expired_delay(test_env: TestEnvironment) -> None:
    """Test sending a message with an expired delivery time (in the past)."""
    # Arrange
    message_received = asyncio.Event()

    def on_message(_: object) -> None:
        message_received.set()

    test_env.alpha.on_message_received = on_message

    # Act - schedule command to be delivered in the past
    await test_env.start()

    transaction = await test_env.alpha.bus.create_outgoing_transaction()
    message = transaction.add(AlphaCommand(name="Test"))
    message.deliver_at = datetime.utcnow() - timedelta(seconds=1)  # 1 second in the past
    await transaction.commit()
    await asyncio.wait_for(message_received.wait(), timeout=10.0)

    # Assert
    assert message_received.is_set()


@pytest.mark.asyncio
@pytest.mark.timeout(300)
async def test_start_when_already_started(test_env: TestEnvironment) -> None:
    """Test that starting an already started transport doesn't throw an error."""
    # Act
    await test_env.start()

    # Assert - starting again should not throw an error
    try:
        await test_env.start()
        # Should not raise an exception
    except Exception as e:
        pytest.fail(f"Starting already started transport raised exception: {e}")


@pytest.mark.asyncio
@pytest.mark.timeout(300)
async def test_subscribe_before_started(test_env: TestEnvironment) -> None:
    """Test that subscribing before starting throws an error."""
    # Arrange
    message_received = asyncio.Event()

    def on_message(_: object) -> None:
        message_received.set()

    test_env.beta.on_message_received = on_message

    # Act & Assert - subscribing before starting should throw an error
    with pytest.raises(RuntimeError):
        message_info = test_env.beta.bus.messages.get_message_info(AlphaEvent)
        await test_env.beta.transport.subscribe(message_info)

    transaction = await test_env.alpha.bus.create_outgoing_transaction()
    transaction.add(AlphaEvent(name="Test"))
    await transaction.commit()

    # Wait a bit to ensure message is not received
    await asyncio.sleep(1.0)
    assert not message_received.is_set()


@pytest.mark.asyncio
@pytest.mark.timeout(300)
async def test_subscribe(test_env: TestEnvironment) -> None:
    """Test subscribing to an event."""
    # Arrange
    message_received = asyncio.Event()

    def on_message(_: object) -> None:
        message_received.set()

    test_env.beta.on_message_received = on_message
    await test_env.start()

    # Act - subscribe to event and send it
    message_info = test_env.beta.bus.messages.get_message_info(AlphaEvent)
    await test_env.beta.transport.subscribe(message_info)

    transaction = await test_env.alpha.bus.create_outgoing_transaction()
    transaction.add(AlphaEvent(name="Test"))
    await transaction.commit()
    await asyncio.wait_for(message_received.wait(), timeout=10.0)

    # Assert
    assert message_received.is_set()
