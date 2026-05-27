# Each process (api, worker) has its own registry; scrape both.

from prometheus_client import CollectorRegistry, Counter, Gauge, Histogram

REGISTRY = CollectorRegistry()

events_received = Counter(
    "events_received_total",
    "Events accepted by the producer and pushed to the queue.",
    registry=REGISTRY,
)

events_processed = Counter(
    "events_processed_total",
    "Events written to the database.",
    registry=REGISTRY,
)

events_duplicate = Counter(
    "events_duplicate_total",
    "Events dropped because their id was already in the database.",
    registry=REGISTRY,
)

events_failed = Counter(
    "events_failed_total",
    "Events that failed processing.",
    ["reason"],
    registry=REGISTRY,
)

events_dlq = Counter(
    "events_dlq_total",
    "Events sent to the dead-letter stream.",
    registry=REGISTRY,
)

processing_seconds = Histogram(
    "event_processing_seconds",
    "End-to-end processing time per event.",
    buckets=(0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2, 5),
    registry=REGISTRY,
)

queue_pending = Gauge(
    "queue_pending_messages",
    "Messages in the consumer-group PEL (delivered, not yet ACKed).",
    registry=REGISTRY,
)

queue_length = Gauge(
    "queue_length_messages",
    "Stream length (XLEN).",
    registry=REGISTRY,
)
