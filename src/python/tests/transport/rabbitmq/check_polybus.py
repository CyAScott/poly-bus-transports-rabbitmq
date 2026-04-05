#!/usr/bin/env python3
"""
Check if poly-bus package is properly installed and importable.

This script verifies that the poly-bus package can be imported correctly.
Once all imports work, the test suite can be fully enabled.
"""

import sys


def check_import(module_path: str, description: str) -> bool:
    """
    Try to import a module and report the result.

    Args:
        module_path: The module to import
        description: Human-readable description

    Returns:
        True if import succeeded, False otherwise
    """
    try:
        __import__(module_path)
        print(f"✅ {description}")
        return True
    except Exception as e:
        print(f"❌ {description}")
        print(f"   Error: {e}")
        return False


def main() -> int:
    """
    Main function to check all required imports.

    Returns:
        0 if all imports work, 1 otherwise
    """
    print("=" * 60)
    print("Poly-Bus Package Import Check")
    print("=" * 60)
    print()

    checks = [
        ("transport.transaction.message.handlers.serializers.json_handlers", "JsonHandlers"),
        ("transport.transaction.message.message_info", "MessageInfo"),
        ("transport.transaction.message.messages", "Messages"),
        ("transport.transaction.message.handlers.incoming_handler", "IncomingHandler"),
        ("transport.transaction.message.handlers.outgoing_handler", "OutgoingHandler"),
        ("transport.transaction.incoming_transaction", "IncomingTransaction"),
        ("transport.transaction.outgoing_transaction", "OutgoingTransaction"),
        ("transport.i_transport", "ITransport"),
    ]

    # Try to find poly_bus_builder
    builder_found = False
    for possible_path in ["poly_bus_builder", "src.poly_bus_builder", "transport.poly_bus_builder"]:
        if check_import(possible_path, f"PolyBusBuilder (trying {possible_path})"):
            builder_found = True
            break

    print()
    results = [check_import(module, desc) for module, desc in checks]
    results.append(builder_found)

    print()
    print("=" * 60)
    if all(results):
        print("✅ All imports successful! Tests can be enabled.")
        print()
        print("Next steps:")
        print("1. Uncomment the test code in test_rabbitmq_transport.py")
        print("2. Uncomment the setup code in test_environment.py")
        print("3. Run: pytest tests/transport/rabbitmq/ -v")
        return 0
    else:
        print("❌ Some imports failed. Tests cannot run yet.")
        print()
        print("This is likely due to:")
        print("1. Package structure issues in poly-bus")
        print("2. Missing dependencies in poly-bus")
        print("3. Incorrect package installation")
        print()
        print("Wait for poly-bus package update or fix local installation.")
        return 1


if __name__ == "__main__":
    sys.exit(main())
