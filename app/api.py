from __future__ import annotations

import base64
import json
import logging
from contextlib import asynccontextmanager
from datetime import datetime
from decimal import Decimal
from typing import Annotated

from fastapi import Depends, FastAPI, HTTPException, Query, Response
from prometheus_client import CONTENT_TYPE_LATEST, generate_latest
from sqlalchemy import func, select
from sqlalchemy.ext.asyncio import AsyncSession

from app.config import get_settings
from app.database import get_session, init_db
from app.metrics import (
    REGISTRY,
    events_received,
    queue_length,
    queue_pending,
)
from app.models import (
    IngestResponse,
    Transaction,
    TransactionEvent,
    TransactionOut,
    TransactionPage,
    UserSummary,
)
from app.queue import EventQueue

log = logging.getLogger(__name__)


@asynccontextmanager
async def lifespan(app: FastAPI):
    settings = get_settings()
    await init_db()
    queue = EventQueue.from_settings(settings)
    await queue.ensure_group()
    app.state.queue = queue
    try:
        yield
    finally:
        await queue.close()


app = FastAPI(title="Event Processor", lifespan=lifespan)


def get_queue() -> EventQueue:
    return app.state.queue


@app.post("/events", response_model=IngestResponse, status_code=202)
async def ingest(
    event: TransactionEvent,
    queue: Annotated[EventQueue, Depends(get_queue)],
) -> IngestResponse:
    payload = {
        "id": event.id,
        "user_id": event.user_id,
        "amount": str(event.amount),
        "currency": event.currency,
        "timestamp": event.timestamp.isoformat(),
    }
    await queue.publish(payload)
    events_received.inc()
    return IngestResponse(accepted=True, id=event.id)


@app.get("/users/{user_id}/summary", response_model=UserSummary)
async def user_summary(
    user_id: str,
    session: Annotated[AsyncSession, Depends(get_session)],
) -> UserSummary:
    stmt = select(
        func.count(Transaction.id),
        func.coalesce(func.sum(Transaction.amount_usd), 0),
    ).where(Transaction.user_id == user_id)
    count, total = (await session.execute(stmt)).one()
    return UserSummary(
        user_id=user_id,
        transaction_count=int(count),
        total_usd=Decimal(total),
    )


@app.get("/users/{user_id}/transactions", response_model=TransactionPage)
async def user_transactions(
    user_id: str,
    session: Annotated[AsyncSession, Depends(get_session)],
    from_: datetime | None = Query(None, alias="from"),
    to: datetime | None = Query(None),
    limit: int = Query(50, ge=1, le=500),
    cursor: str | None = Query(None),
) -> TransactionPage:
    stmt = select(Transaction).where(Transaction.user_id == user_id)
    if from_ is not None:
        stmt = stmt.where(Transaction.event_ts >= from_)
    if to is not None:
        stmt = stmt.where(Transaction.event_ts < to)

    if cursor is not None:
        try:
            decoded = json.loads(base64.urlsafe_b64decode(cursor.encode()).decode())
            cur_ts = datetime.fromisoformat(decoded["ts"])
            cur_id = decoded["id"]
        except Exception as e:
            raise HTTPException(400, f"invalid cursor: {e}") from e
        stmt = stmt.where(
            (Transaction.event_ts < cur_ts)
            | ((Transaction.event_ts == cur_ts) & (Transaction.id < cur_id))
        )

    stmt = stmt.order_by(Transaction.event_ts.desc(), Transaction.id.desc()).limit(
        limit + 1
    )
    rows = (await session.execute(stmt)).scalars().all()

    has_more = len(rows) > limit
    page = rows[:limit]
    next_cursor: str | None = None
    if has_more and page:
        last = page[-1]
        payload = json.dumps({"ts": last.event_ts.isoformat(), "id": last.id})
        next_cursor = base64.urlsafe_b64encode(payload.encode()).decode()

    return TransactionPage(
        user_id=user_id,
        items=[TransactionOut.from_row(r) for r in page],
        next_cursor=next_cursor,
        has_more=has_more,
    )


@app.get("/healthz")
async def healthz() -> dict[str, str]:
    return {"status": "ok"}


@app.get("/metrics")
async def metrics(queue: Annotated[EventQueue, Depends(get_queue)]) -> Response:
    try:
        queue_pending.set(await queue.pending_count())
        queue_length.set(await queue.stream_length())
    except Exception as e:  # pragma: no cover
        log.warning("could not refresh queue gauges: %s", e)
    return Response(generate_latest(REGISTRY), media_type=CONTENT_TYPE_LATEST)
