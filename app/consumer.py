# Worker process. Reads from the Redis stream, converts amount to USD,
# writes to Postgres. See README for delivery semantics and retry policy.

from __future__ import annotations

import asyncio
import logging
import os
import signal
from datetime import datetime, timezone
from decimal import Decimal, InvalidOperation

from prometheus_client import start_http_server
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.exc import SQLAlchemyError
from tenacity import (
    AsyncRetrying,
    retry_if_exception_type,
    stop_after_attempt,
    wait_exponential_jitter,
)

from app.config import Settings, get_settings
from app.currency import CurrencyConverter, CurrencyError
from app.database import SessionLocal, init_db
from app.metrics import (
    REGISTRY,
    events_dlq,
    events_duplicate,
    events_failed,
    events_processed,
    processing_seconds,
    queue_length,
    queue_pending,
)
from app.models import Transaction
from app.queue import EventQueue

log = logging.getLogger(__name__)


class PermanentError(Exception):
    """Event will never succeed; goes straight to DLQ."""


class TransientError(Exception):
    """Event might succeed if retried."""


def _parse_event(fields: dict[str, str]) -> dict:
    try:
        return {
            "id": fields["id"],
            "user_id": fields["user_id"],
            "amount": Decimal(fields["amount"]),
            "currency": fields["currency"].upper(),
            "timestamp": datetime.fromisoformat(fields["timestamp"]),
        }
    except (KeyError, InvalidOperation, ValueError) as e:
        raise PermanentError(f"unparseable event: {e}") from e


async def _process_one(
    fields: dict[str, str], converter: CurrencyConverter
) -> bool:
    """Returns True if inserted, False if dropped as a duplicate."""
    parsed = _parse_event(fields)

    try:
        amount_usd, fx_rate = await converter.to_usd(parsed["amount"], parsed["currency"])
    except CurrencyError as e:
        msg = str(e)
        if "unknown currency" in msg or "non-positive rate" in msg:
            raise PermanentError(msg) from e
        raise TransientError(msg) from e

    row = {
        "id": parsed["id"],
        "user_id": parsed["user_id"],
        "amount": parsed["amount"],
        "currency": parsed["currency"],
        "amount_usd": amount_usd,
        "fx_rate": fx_rate,
        "event_ts": parsed["timestamp"],
        "processed_at": datetime.now(tz=timezone.utc),
    }

    try:
        async with SessionLocal() as session:
            stmt = pg_insert(Transaction).values(**row).on_conflict_do_nothing(
                index_elements=["id"]
            )
            result = await session.execute(stmt)
            await session.commit()
            return (result.rowcount or 0) > 0
    except SQLAlchemyError as e:
        raise TransientError(f"db error: {e}") from e


async def _process_with_retry(fields: dict[str, str], converter: CurrencyConverter) -> bool:
    async for attempt in AsyncRetrying(
        stop=stop_after_attempt(3),
        wait=wait_exponential_jitter(initial=0.2, max=2.0),
        retry=retry_if_exception_type(TransientError),
        reraise=True,
    ):
        with attempt:
            return await _process_one(fields, converter)
    raise RuntimeError("unreachable")  # pragma: no cover


async def _handle(
    queue: EventQueue,
    message_id: str,
    fields: dict[str, str],
    converter: CurrencyConverter,
    settings: Settings,
) -> None:
    with processing_seconds.time():
        try:
            inserted = await _process_with_retry(fields, converter)
        except PermanentError as e:
            log.warning("permanent failure for %s: %s", message_id, e)
            events_failed.labels(reason="permanent").inc()
            await queue.send_to_dlq(message_id, fields, f"permanent: {e}")
            events_dlq.inc()
            await queue.ack(message_id)
            return
        except TransientError as e:
            # If we've already redelivered this too many times, push it to
            # the DLQ so it stops blocking the stream. Otherwise leave it in
            # the PEL; XAUTOCLAIM will hand it back on a later loop.
            attempts = await queue.delivery_count(message_id)
            log.warning(
                "transient failure for %s (attempt %d): %s", message_id, attempts, e
            )
            events_failed.labels(reason="transient").inc()
            if attempts >= settings.max_delivery_attempts:
                log.error("giving up on %s after %d attempts", message_id, attempts)
                await queue.send_to_dlq(message_id, fields, f"max_attempts: {e}")
                events_dlq.inc()
                await queue.ack(message_id)
            return
        except Exception as e:  # pragma: no cover
            log.exception("unexpected error processing %s: %s", message_id, e)
            events_failed.labels(reason="unexpected").inc()
            return

    if inserted:
        events_processed.inc()
    else:
        events_duplicate.inc()
    await queue.ack(message_id)


async def _gauge_refresher(queue: EventQueue, stop: asyncio.Event) -> None:
    while not stop.is_set():
        try:
            queue_pending.set(await queue.pending_count())
            queue_length.set(await queue.stream_length())
        except Exception as e:  # pragma: no cover
            log.warning("gauge refresh failed: %s", e)
        try:
            await asyncio.wait_for(stop.wait(), timeout=5.0)
        except asyncio.TimeoutError:
            pass


async def run() -> None:
    logging.basicConfig(
        level=os.getenv("LOG_LEVEL", "INFO"),
        format="%(asctime)s %(levelname)s %(name)s %(message)s",
    )
    settings = get_settings()
    await init_db()

    queue = EventQueue.from_settings(settings)
    await queue.ensure_group()
    converter = CurrencyConverter(api_url=settings.currency_api_url)

    start_http_server(settings.metrics_port, registry=REGISTRY)
    log.info("metrics on :%d", settings.metrics_port)

    stop = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        loop.add_signal_handler(sig, stop.set)

    gauge_task = asyncio.create_task(_gauge_refresher(queue, stop))

    log.info(
        "consumer %s on stream=%s group=%s started",
        settings.consumer_name,
        settings.stream_name,
        settings.consumer_group,
    )

    try:
        while not stop.is_set():
            # First, scoop up anything a dead worker left in the PEL.
            claimed = await queue.claim_stale()
            for mid, fields in claimed:
                await _handle(queue, mid, fields, converter, settings)
                if stop.is_set():
                    break

            # Then read new messages. Short block so shutdown stays snappy.
            messages = await queue.read(block_ms=2_000)
            for mid, fields in messages:
                await _handle(queue, mid, fields, converter, settings)
                if stop.is_set():
                    break
    finally:
        log.info("shutting down consumer")
        stop.set()
        gauge_task.cancel()
        try:
            await gauge_task
        except (asyncio.CancelledError, Exception):
            pass
        await converter.aclose()
        await queue.close()


if __name__ == "__main__":
    asyncio.run(run())
