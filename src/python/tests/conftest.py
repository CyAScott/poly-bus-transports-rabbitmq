"""Pytest configuration for RabbitMQ transport tests."""

import sys
from pathlib import Path

import pytest

# Add src directory to Python path for imports
src_path = Path(__file__).parent.parent / "src"
sys.path.insert(0, str(src_path))


@pytest.fixture(scope="session")
def rabbitmq_available():
    """
    Check if RabbitMQ is available for testing.

    This fixture can be used to skip tests if RabbitMQ is not running.
    """
    import socket

    try:
        # Try to connect to RabbitMQ default port
        sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        sock.settimeout(1)
        result = sock.connect_ex(("localhost", 5672))
        sock.close()
        return result == 0
    except Exception:
        return False


@pytest.fixture(autouse=True)
def check_rabbitmq(rabbitmq_available, request):
    """
    Automatically skip tests if RabbitMQ is not available.

    Tests can opt-out by using the marker: @pytest.mark.no_rabbitmq_check
    """
    if "no_rabbitmq_check" not in request.keywords:
        if not rabbitmq_available:
            pytest.skip("RabbitMQ is not available")
