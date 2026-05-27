# httpx.MockTransport lets us exercise the real AsyncClient + tenacity
# retry code without touching the network.

from decimal import Decimal
from itertools import count

import httpx
import pytest

from app.currency import CurrencyConverter, CurrencyError


def _client_returning(payload: dict) -> httpx.AsyncClient:
    def handler(_request: httpx.Request) -> httpx.Response:
        return httpx.Response(200, json=payload)

    return httpx.AsyncClient(transport=httpx.MockTransport(handler))


@pytest.mark.asyncio
async def test_usd_passthrough_uses_no_network():
    # Transport returns 500 on any call; USD should short-circuit before it.
    transport = httpx.MockTransport(
        lambda r: httpx.Response(500, json={"err": "should not be called"})
    )
    client = httpx.AsyncClient(transport=transport)
    conv = CurrencyConverter("http://x/rates", client=client)

    usd, fx = await conv.to_usd(Decimal("123.45"), "USD")

    assert usd == Decimal("123.45")
    assert fx == Decimal("1")
    await conv.aclose()


@pytest.mark.asyncio
async def test_eur_to_usd_uses_correct_inverse_rate():
    payload = {"base": "USD", "rates": {"EUR": 0.5, "GBP": 0.8}}
    conv = CurrencyConverter("http://x/rates", client=_client_returning(payload))

    usd, fx = await conv.to_usd(Decimal("10"), "EUR")

    # 1 USD = 0.5 EUR  =>  10 EUR = 20 USD
    assert usd == Decimal("20.0000")
    assert fx == Decimal("2")
    await conv.aclose()


@pytest.mark.asyncio
async def test_lowercase_currency_normalized():
    payload = {"base": "USD", "rates": {"EUR": 0.5}}
    conv = CurrencyConverter("http://x/rates", client=_client_returning(payload))

    usd, _ = await conv.to_usd(Decimal("10"), "eur")

    assert usd == Decimal("20.0000")
    await conv.aclose()


@pytest.mark.asyncio
async def test_unknown_currency_raises_permanently():
    payload = {"base": "USD", "rates": {"EUR": 0.92}}
    conv = CurrencyConverter("http://x/rates", client=_client_returning(payload))

    with pytest.raises(CurrencyError, match="unknown currency"):
        await conv.to_usd(Decimal("10"), "XXX")
    await conv.aclose()


@pytest.mark.asyncio
async def test_retry_then_succeed_on_transient_5xx():
    attempts = count()

    def handler(_request: httpx.Request) -> httpx.Response:
        n = next(attempts)
        if n < 2:
            return httpx.Response(503, json={"err": "down"})
        return httpx.Response(200, json={"base": "USD", "rates": {"EUR": 0.5}})

    client = httpx.AsyncClient(transport=httpx.MockTransport(handler))
    conv = CurrencyConverter("http://x/rates", client=client)

    usd, _ = await conv.to_usd(Decimal("10"), "EUR")

    assert usd == Decimal("20.0000")
    await conv.aclose()


@pytest.mark.asyncio
async def test_gives_up_after_max_attempts_when_no_cache():
    def handler(_r: httpx.Request) -> httpx.Response:
        return httpx.Response(500, json={"err": "down"})

    client = httpx.AsyncClient(transport=httpx.MockTransport(handler))
    conv = CurrencyConverter("http://x/rates", client=client)

    with pytest.raises(CurrencyError):
        await conv.to_usd(Decimal("10"), "EUR")
    await conv.aclose()


@pytest.mark.asyncio
async def test_cache_served_when_upstream_fails_after_success():
    state = {"phase": "good"}

    def handler(_r: httpx.Request) -> httpx.Response:
        if state["phase"] == "good":
            return httpx.Response(200, json={"base": "USD", "rates": {"EUR": 0.5}})
        return httpx.Response(500)

    client = httpx.AsyncClient(transport=httpx.MockTransport(handler))
    # ttl=0 -> every call tries a refetch
    conv = CurrencyConverter("http://x/rates", client=client, cache_ttl_s=0)

    usd1, _ = await conv.to_usd(Decimal("10"), "EUR")
    assert usd1 == Decimal("20.0000")

    state["phase"] = "bad"
    usd2, _ = await conv.to_usd(Decimal("4"), "EUR")
    assert usd2 == Decimal("8.0000")

    await conv.aclose()


@pytest.mark.asyncio
async def test_non_positive_rate_rejected():
    payload = {"base": "USD", "rates": {"EUR": 0}}
    conv = CurrencyConverter("http://x/rates", client=_client_returning(payload))

    with pytest.raises(CurrencyError, match="non-positive"):
        await conv.to_usd(Decimal("10"), "EUR")
    await conv.aclose()
