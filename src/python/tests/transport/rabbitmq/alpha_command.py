"""Alpha command message for testing."""

from dataclasses import dataclass


@dataclass
class AlphaCommand:
    """Test command message."""

    name: str

    @staticmethod
    def message_type() -> str:
        """Get message type."""
        return "Command"

    @staticmethod
    def endpoint() -> str:
        """Get endpoint name."""
        return "alpha"

    @staticmethod
    def message_name() -> str:
        """Get message name."""
        return "AlphaCommand"

    @staticmethod
    def version() -> tuple:
        """Get message version (major, minor, patch)."""
        return (1, 0, 0)
