"""Alpha event message for testing."""

from dataclasses import dataclass


@dataclass
class AlphaEvent:
    """Test event message."""

    name: str

    @staticmethod
    def message_type() -> str:
        """Get message type."""
        return "Event"

    @staticmethod
    def endpoint() -> str:
        """Get endpoint name."""
        return "alpha"

    @staticmethod
    def message_name() -> str:
        """Get message name."""
        return "AlphaEvent"

    @staticmethod
    def version() -> tuple:
        """Get message version (major, minor, patch)."""
        return (1, 0, 0)
