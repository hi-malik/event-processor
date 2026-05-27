from collections.abc import AsyncIterator
from functools import lru_cache

from sqlalchemy.ext.asyncio import (
    AsyncEngine,
    AsyncSession,
    async_sessionmaker,
    create_async_engine,
)

from app.config import get_settings
from app.models import Base


@lru_cache
def _engine() -> AsyncEngine:
    return create_async_engine(
        get_settings().database_url,
        pool_size=10,
        max_overflow=10,
        pool_pre_ping=True,
        future=True,
    )


@lru_cache
def _session_factory() -> async_sessionmaker[AsyncSession]:
    return async_sessionmaker(
        bind=_engine(),
        expire_on_commit=False,
        class_=AsyncSession,
    )


# Lazy so importing this module doesn't try to load asyncpg outside a
# container with the driver installed.
class _SessionLocalProxy:
    def __call__(self) -> AsyncSession:
        return _session_factory()()


SessionLocal = _SessionLocalProxy()


async def init_db() -> None:
    async with _engine().begin() as conn:
        await conn.run_sync(Base.metadata.create_all)


async def get_session() -> AsyncIterator[AsyncSession]:
    async with _session_factory()() as session:
        yield session
