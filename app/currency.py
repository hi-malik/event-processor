from __future__ import annotations

import logging
import time
from decimal import Decimal

import httpx
from tenacity import (
    AsyncRetrying,
    retry_if_exception_type,
    stop_after_attempt,
    wait_exponential_jitter,
)

log = logging.getLogger(__name__)


class CurrencyError(Exception):
    """No rate available, even after retries."""


class CurrencyConverter:
    """Convert amounts to USD via an external rates API.

    Upstream contract: GET returns {"base": "USD", "rates": {"EUR": 0.92, ...}},
    where rates[X] means "1 USD = rates[X] X". So X -> USD is `amount / rates[X]`.
    """

    def __init__(
        self,
        api_url: str,
        client: httpx.AsyncClient | None = None,
        cache_ttl_s: float = 60.0,
    ) -> None:
        self._api_url = api_url
        self._client = client or httpx.AsyncClient(timeout=2.0)
        self._owns_client = client is None
        self._cache_ttl_s = cache_ttl_s
        self._rates: dict[str, Decimal] = {}
        self._fetched_at: float = 0.0

    async def aclose(self) -> None:
        if self._owns_client:
            await self._client.aclose()

    async def _fetch_rates(self) -> dict[str, Decimal]:
        async def _do_call() -> dict[str, Decimal]:
            resp = await self._client.get(self._api_url)
            resp.raise_for_status()
            data = resp.json()
            rates = {k.upper(): Decimal(str(v)) for k, v in data["rates"].items()}
            rates.setdefault(data.get("base", "USD").upper(), Decimal("1"))
            return rates

        async for attempt in AsyncRetrying(
            stop=stop_after_attempt(4),
            wait=wait_exponential_jitter(initial=0.2, max=2.0),
            retry=retry_if_exception_type(
                (httpx.HTTPError, httpx.TimeoutException, KeyError)
            ),
            reraise=True,
        ):
            with attempt:
                return await _do_call()
        raise CurrencyError("unreachable")  # pragma: no cover

    async def _rates_fresh(self) -> dict[str, Decimal]:
        now = time.monotonic()
        if self._rates and (now - self._fetched_at) < self._cache_ttl_s:
            return self._rates
        try:
            self._rates = await self._fetch_rates()
            self._fetched_at = now
        except Exception as e:
            # Prefer a stale rate over dropping the event.
            if self._rates:
                log.warning("rate fetch failed, using cached rates: %s", e)
                return self._rates
            raise CurrencyError(f"rate fetch failed and no cache: {e}") from e
        return self._rates

    async def to_usd(self, amount: Decimal, currency: str) -> tuple[Decimal, Decimal]:
        """Returns (amount_in_usd, multiplier_applied)."""
        currency = currency.upper()
        if currency == "USD":
            return amount, Decimal("1")

        rates = await self._rates_fresh()
        if currency not in rates:
            raise CurrencyError(f"unknown currency: {currency}")

        rate_per_usd = rates[currency]
        if rate_per_usd <= 0:
            raise CurrencyError(f"non-positive rate for {currency}: {rate_per_usd}")

        fx_to_usd = Decimal("1") / rate_per_usd
        usd = (amount * fx_to_usd).quantize(Decimal("0.0001"))
        return usd, fx_to_usd
