from datetime import datetime
from decimal import Decimal

from pydantic import BaseModel, Field, field_validator
from sqlalchemy import DateTime, Index, Numeric, String
from sqlalchemy.orm import DeclarativeBase, Mapped, mapped_column


class Base(DeclarativeBase):
    pass


class Transaction(Base):
    # `id` is the client-supplied event id. UNIQUE on the PK + ON CONFLICT
    # DO NOTHING is our dedup primitive.
    __tablename__ = "transactions"

    id: Mapped[str] = mapped_column(String, primary_key=True)
    user_id: Mapped[str] = mapped_column(String, nullable=False, index=True)
    amount: Mapped[Decimal] = mapped_column(Numeric(20, 4), nullable=False)
    currency: Mapped[str] = mapped_column(String(3), nullable=False)
    amount_usd: Mapped[Decimal] = mapped_column(Numeric(20, 4), nullable=False)
    fx_rate: Mapped[Decimal] = mapped_column(Numeric(20, 8), nullable=False)
    event_ts: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    processed_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False
    )

    __table_args__ = (
        Index("ix_transactions_user_ts", "user_id", "event_ts"),
    )


class TransactionEvent(BaseModel):
    id: str = Field(min_length=1, max_length=128)
    user_id: str = Field(min_length=1, max_length=128)
    amount: Decimal
    currency: str = Field(min_length=3, max_length=3)
    timestamp: datetime

    @field_validator("currency")
    @classmethod
    def upper_currency(cls, v: str) -> str:
        return v.upper()

    @field_validator("amount")
    @classmethod
    def positive_amount(cls, v: Decimal) -> Decimal:
        if v <= 0:
            raise ValueError("amount must be positive")
        return v


class IngestResponse(BaseModel):
    accepted: bool
    id: str


class TransactionOut(BaseModel):
    id: str
    user_id: str
    amount: Decimal
    currency: str
    amount_usd: Decimal
    fx_rate: Decimal
    event_ts: datetime
    processed_at: datetime

    @classmethod
    def from_row(cls, t: Transaction) -> "TransactionOut":
        return cls(
            id=t.id,
            user_id=t.user_id,
            amount=t.amount,
            currency=t.currency,
            amount_usd=t.amount_usd,
            fx_rate=t.fx_rate,
            event_ts=t.event_ts,
            processed_at=t.processed_at,
        )


class UserSummary(BaseModel):
    user_id: str
    transaction_count: int
    total_usd: Decimal


class TransactionPage(BaseModel):
    user_id: str
    items: list[TransactionOut]
    next_cursor: str | None = None
    has_more: bool
