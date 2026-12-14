class PermanentError(Exception):
    """Retrying will not help (bad payload, unknown type, business rule)."""


class TransientError(Exception):
    """Retrying may succeed (downstream timeout, temporary unavailability)."""


def classify_error(exc: BaseException) -> str:
    if isinstance(exc, PermanentError):
        return "permanent"
    if isinstance(exc, (ValueError, KeyError, TypeError)):
        return "permanent"
    # TransientError, DB/network errors, and unknowns are retried (bounded),
    # then dead-lettered. Never silently drop an accepted event.
    return "transient"
