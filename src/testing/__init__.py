"""
Connection testing utilities.

Validates complete connection configurations by creating temporary connector
instances and attempting to read or write test messages. For source connectors,
test results are streamed back via Server-Sent Events (SSE).
"""

from .tester import ConnectionTester, TestResult

__all__ = ["ConnectionTester", "TestResult"]
