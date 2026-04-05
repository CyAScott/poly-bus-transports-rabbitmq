"""Test logger that outputs to stdout for pytest capture."""

import logging
import sys
from datetime import datetime


class TestLogger(logging.Logger):
    """Custom logger for test output."""

    def __init__(self, name: str) -> None:
        """Initialize test logger."""
        super().__init__(name)
        self.setLevel(logging.DEBUG)

        # Create handler that writes to stdout
        handler = logging.StreamHandler(sys.stdout)
        handler.setLevel(logging.DEBUG)

        # Create formatter
        formatter = logging.Formatter(
            "%(asctime)s.%(msecs)03d [%(levelname)s] %(name)s: %(message)s",
            datefmt="%H:%M:%S",
        )
        handler.setFormatter(formatter)

        self.addHandler(handler)

    def log_with_timestamp(
        self, level: int, msg: str, *args: object, **kwargs: object
    ) -> None:
        """Log with timestamp."""
        timestamp = datetime.utcnow().strftime("%H:%M:%S.%f")[:-3]
        super().log(level, f"{timestamp} {msg}", *args, **kwargs)


def create_test_logger(name: str) -> logging.Logger:
    """Create a test logger instance."""
    return TestLogger(name)
