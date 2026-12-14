import random


def retry_delay(retry_number: int, base: float = 2.0, maximum: float = 60.0,
                jitter: float = 0.0) -> float:
    """Delay before retry N (1-based): 2, 4, 8, 16, ... capped at maximum."""
    if retry_number < 1:
        raise ValueError("retry_number must be >= 1")
    delay = min(base * (2 ** (retry_number - 1)), maximum)
    if jitter:
        delay += random.uniform(0, jitter)
    return delay
