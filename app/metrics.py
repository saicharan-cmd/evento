from prometheus_client import Counter, Histogram

EVENTS_RECEIVED = Counter("events_received_total", "Events accepted", ["event_type"])
EVENTS_PROCESSED = Counter("events_processed_total", "Events processed", ["event_type", "outcome"])
DUPLICATES = Counter("duplicate_events_total", "Duplicate deliveries detected", ["event_type"])
RETRIES = Counter("event_retries_total", "Retry attempts scheduled", ["event_type"])
FAILURES = Counter("event_failures_total", "Processing failures", ["event_type", "kind"])
PROCESSING_LATENCY = Histogram("event_processing_seconds", "Processing latency", ["event_type"])
