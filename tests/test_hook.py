"""Hook tests — verify retry policy and 4xx behavior without Airflow runtime.

We mock `BaseHook.get_connection` so we don't need a live Airflow metastore.
"""
from datetime import date
from types import SimpleNamespace
from unittest.mock import patch

import pytest
import requests
import responses

from leadtech.hooks.open_exchange_rates import (
    OpenExchangeRatesAPIError,
    OpenExchangeRatesHook,
    QuotaExceededError,
)


def _fake_conn():
    return SimpleNamespace(
        host="https://openexchangerates.org",
        extra_dejson={"app_id": "fake-app-id"},
    )


@pytest.fixture
def hook():
    h = OpenExchangeRatesHook()
    # Speed up tenacity: zero waits during tests.
    h._request_with_retry.retry.wait = lambda *_a, **_kw: 0  # type: ignore[attr-defined]
    return h


@responses.activate
def test_happy_path(hook):
    responses.add(
        responses.GET,
        "https://openexchangerates.org/api/historical/2025-06-01.json",
        json={"base": "USD", "timestamp": 1, "rates": {"EUR": 0.9}},
        status=200,
    )
    with patch.object(OpenExchangeRatesHook, "get_connection", return_value=_fake_conn()):
        payload = hook.get_historical(date(2025, 6, 1))
    assert payload["rates"]["EUR"] == 0.9


@responses.activate
def test_retries_on_5xx_then_succeeds(hook):
    url = "https://openexchangerates.org/api/historical/2025-06-01.json"
    responses.add(responses.GET, url, status=503)
    responses.add(responses.GET, url, status=503)
    responses.add(
        responses.GET, url, status=200,
        json={"base": "USD", "timestamp": 1, "rates": {"EUR": 0.9}},
    )
    with patch.object(OpenExchangeRatesHook, "get_connection", return_value=_fake_conn()):
        payload = hook.get_historical(date(2025, 6, 1))
    assert payload["rates"]["EUR"] == 0.9
    assert len(responses.calls) == 3  # two retries + success


@responses.activate
def test_does_not_retry_on_401(hook):
    url = "https://openexchangerates.org/api/historical/2025-06-01.json"
    responses.add(responses.GET, url, status=401, json={"message": "invalid_app_id"})
    with patch.object(OpenExchangeRatesHook, "get_connection", return_value=_fake_conn()):
        with pytest.raises(OpenExchangeRatesAPIError):
            hook.get_historical(date(2025, 6, 1))
    assert len(responses.calls) == 1


@responses.activate
def test_quota_exhausted_surfaces_typed_error(hook):
    url = "https://openexchangerates.org/api/historical/2025-06-01.json"
    responses.add(
        responses.GET, url, status=429,
        json={"message": "not_allowed", "description": "monthly quota exceeded"},
    )
    with patch.object(OpenExchangeRatesHook, "get_connection", return_value=_fake_conn()):
        with pytest.raises(QuotaExceededError):
            hook.get_historical(date(2025, 6, 1))


def test_http_required(hook):
    bad_conn = SimpleNamespace(host="http://insecure.example", extra_dejson={"app_id": "x"})
    with patch.object(OpenExchangeRatesHook, "get_connection", return_value=bad_conn):
        with pytest.raises(OpenExchangeRatesAPIError):
            hook.get_historical(date(2025, 6, 1))


def test_missing_app_id(hook):
    bad_conn = SimpleNamespace(host="https://openexchangerates.org", extra_dejson={})
    with patch.object(OpenExchangeRatesHook, "get_connection", return_value=bad_conn):
        with pytest.raises(OpenExchangeRatesAPIError):
            hook.get_historical(date(2025, 6, 1))
