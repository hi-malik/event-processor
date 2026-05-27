# Same INSERT ... ON CONFLICT DO NOTHING path the worker uses, but against
# in-memory SQLite (which honours the same construct).

from datetime import datetime, timezone
from decimal import Decimal

import pytest
from sqlalchemy import func, select
from sqlalchemy.dialects.sqlite import insert as sqlite_insert
from sqlalchemy.ext.asyncio import AsyncSession

from app.models import Transaction


def _row(event_id: str, *, user_id: str = "u1", amount: str = "10") -> dict:
    return {
        "id": event_id,
        "user_id": user_id,
        "amount": Decimal(amount),
        "currency": "USD",
        "amount_usd": Decimal(amount),
        "fx_rate": Decimal("1"),
        "event_ts": datetime(2026, 1, 1, tzinfo=timezone.utc),
        "processed_at": datetime.now(tz=timezone.utc),
    }


async def _insert(session: AsyncSession, row: dict) -> int:
    stmt = sqlite_insert(Transaction).values(**row).on_conflict_do_nothing(
        index_elements=["id"]
    )
    result = await session.execute(stmt)
    await session.commit()
    return result.rowcount or 0


@pytest.mark.asyncio
async def test_first_insert_succeeds(session: AsyncSession):
    rowcount = await _insert(session, _row("evt-1"))
    assert rowcount == 1

    count = (await session.execute(select(func.count(Transaction.id)))).scalar_one()
    assert count == 1


@pytest.mark.asyncio
async def test_duplicate_id_is_silently_ignored(session: AsyncSession):
    await _insert(session, _row("evt-1", amount="10"))
    # Same id, different amount -- should NOT overwrite or raise.
    rowcount = await _insert(session, _row("evt-1", amount="999"))

    assert rowcount == 0

    rows = (await session.execute(select(Transaction))).scalars().all()
    assert len(rows) == 1
    assert rows[0].amount == Decimal("10")


@pytest.mark.asyncio
async def test_different_ids_both_stored(session: AsyncSession):
    await _insert(session, _row("evt-1"))
    await _insert(session, _row("evt-2"))
    await _insert(session, _row("evt-3"))

    count = (await session.execute(select(func.count(Transaction.id)))).scalar_one()
    assert count == 3


@pytest.mark.asyncio
async def test_summary_aggregates_per_user(session: AsyncSession):
    await _insert(session, _row("a", user_id="alice", amount="10"))
    await _insert(session, _row("b", user_id="alice", amount="20"))
    await _insert(session, _row("c", user_id="bob", amount="5"))
    # Duplicate id for alice -- should be ignored, not double-counted.
    await _insert(session, _row("a", user_id="alice", amount="9999"))

    stmt = select(
        func.count(Transaction.id),
        func.coalesce(func.sum(Transaction.amount_usd), 0),
    ).where(Transaction.user_id == "alice")
    count, total = (await session.execute(stmt)).one()
    assert count == 2
    assert Decimal(total) == Decimal("30")
