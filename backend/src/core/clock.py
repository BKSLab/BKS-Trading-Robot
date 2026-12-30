"""Injectable UTC clock.

Domain and application code receive `UtcNow` through constructors/dependencies
so tests can pin time instead of monkey-patching `datetime`.
"""

from collections.abc import Callable
from datetime import UTC, datetime

UtcNow = Callable[[], datetime]


def system_utc_now() -> datetime:
    """Current wall-clock time in UTC."""
    return datetime.now(UTC)
