# Mock rates server so docker-compose is self-contained.
# In prod swap for exchangerate.host / openexchangerates / whatever.

from fastapi import FastAPI

app = FastAPI()

RATES = {
    "USD": 1.0,
    "EUR": 0.92,
    "GBP": 0.79,
    "JPY": 156.4,
    "INR": 83.2,
    "AUD": 1.52,
    "CAD": 1.36,
    "CHF": 0.88,
    "CNY": 7.24,
    "BRL": 5.05,
}


@app.get("/rates")
def rates() -> dict:
    return {"base": "USD", "rates": RATES}


@app.get("/healthz")
def healthz() -> dict:
    return {"status": "ok"}
