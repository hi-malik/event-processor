from __future__ import annotations

import logging
from typing import Any

import redis.asyncio as redis
from redis.exceptions import ResponseError

from app.config import Settings

log = logging.getLogger(__name__)


class EventQueue:
    def __init__(self, client: redis.Redis, settings: Settings) -> None:
        self.client = client
        self.stream = settings.stream_name
        self.dlq = settings.dlq_stream_name
        self.group = settings.consumer_group
        self.consumer = settings.consumer_name
        self.batch_size = settings.batch_size
        self.reclaim_idle_ms = settings.reclaim_idle_ms

    @classmethod
    def from_settings(cls, settings: Settings) -> "EventQueue":
        client = redis.from_url(settings.redis_url, decode_responses=True)
        return cls(client, settings)

    async def ensure_group(self) -> None:
        try:
            await self.client.xgroup_create(
                name=self.stream,
                groupname=self.group,
                id="0",
                mkstream=True,
            )
            log.info("Created consumer group %s on %s", self.group, self.stream)
        except ResponseError as e:
            if "BUSYGROUP" in str(e):
                return
            raise

    async def publish(self, payload: dict[str, str]) -> str:
        return await self.client.xadd(self.stream, payload)

    async def read(self, block_ms: int = 5_000) -> list[tuple[str, dict[str, str]]]:
        resp = await self.client.xreadgroup(
            groupname=self.group,
            consumername=self.consumer,
            streams={self.stream: ">"},
            count=self.batch_size,
            block=block_ms,
        )
        return _flatten_xread(resp)

    async def claim_stale(self) -> list[tuple[str, dict[str, str]]]:
        """Recovery path for crashed workers: anything in the PEL idle longer
        than reclaim_idle_ms gets reassigned to us.
        """
        try:
            # Returns (next_cursor, [(id, fields), ...], deleted_ids)
            result = await self.client.xautoclaim(
                name=self.stream,
                groupname=self.group,
                consumername=self.consumer,
                min_idle_time=self.reclaim_idle_ms,
                start_id="0-0",
                count=self.batch_size,
            )
        except ResponseError as e:
            log.warning("xautoclaim failed: %s", e)
            return []

        _, claimed, _ = result
        return [(mid, fields) for mid, fields in claimed if fields is not None]

    async def ack(self, message_id: str) -> None:
        await self.client.xack(self.stream, self.group, message_id)

    async def delivery_count(self, message_id: str) -> int:
        info = await self.client.xpending_range(
            name=self.stream,
            groupname=self.group,
            min=message_id,
            max=message_id,
            count=1,
        )
        if not info:
            return 0
        return int(info[0]["times_delivered"])

    async def send_to_dlq(
        self, message_id: str, fields: dict[str, str], reason: str
    ) -> None:
        payload: dict[str, Any] = {
            **fields,
            "_dlq_reason": reason,
            "_dlq_source_id": message_id,
        }
        await self.client.xadd(self.dlq, payload)

    async def pending_count(self) -> int:
        summary = await self.client.xpending(self.stream, self.group)
        return int(summary.get("pending", 0)) if summary else 0

    async def stream_length(self) -> int:
        try:
            return int(await self.client.xlen(self.stream))
        except ResponseError:
            return 0

    async def close(self) -> None:
        await self.client.aclose()


def _flatten_xread(
    resp: list[tuple[str, list[tuple[str, dict[str, str]]]]] | None,
) -> list[tuple[str, dict[str, str]]]:
    if not resp:
        return []
    out: list[tuple[str, dict[str, str]]] = []
    for _stream, messages in resp:
        for mid, fields in messages:
            out.append((mid, fields))
    return out
