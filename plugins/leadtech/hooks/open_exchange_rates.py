"""HTTP client for the Open Exchange Rates API.

Thin wrapper around `requests` with retry + exponential backoff. Resolves the
`app_id` from an Airflow Connection so the operator never sees the secret.
"""
from __future__ import annotations

import logging
from datetime import date
from typing import Any

import requests
from airflow.hooks.base import BaseHook
from tenacity import (
    RetryCallState,
    retry,
    retry_if_exception,
    stop_after_attempt,
    wait_exponential,
)

log = logging.getLogger(__name__)


class QuotaExceededError(RuntimeError):
    """Raised when the monthly free-tier quota is exhausted (HTTP 429)."""


class OpenExchangeRatesAPIError(RuntimeError):
    """Raised on non-retryable API failures (4xx other than 429)."""


def _is_retryable(exc: BaseException) -> bool:
    if isinstance(exc, (requests.ConnectionError, requests.Timeout)):
        return True
    if isinstance(exc, requests.HTTPError) and exc.response is not None:
        status = exc.response.status_code
        # Retry on 429 (rate limit) and 5xx; everything else 4xx is a bug.
        return status == 429 or 500 <= status < 600
    return False


def _log_retry(state: RetryCallState) -> None:
    log.warning(
        "OXR request retry attempt=%s wait=%.1fs exc=%r",
        state.attempt_number,
        state.next_action.sleep if state.next_action else 0.0,
        state.outcome.exception() if state.outcome else None,
    )


class OpenExchangeRatesHook(BaseHook):
    """Minimal client for openexchangerates.org.

    The connection must be of type HTTP with:
        host:  https://openexchangerates.org
        extra: {"app_id": "..."}
    """

    conn_name_attr = "http_conn_id"
    default_conn_name = "open_exchange_rates"
    conn_type = "http"
    hook_name = "Open Exchange Rates"

    def __init__(
        self,
        http_conn_id: str = default_conn_name,
        timeout: float = 30.0,
    ) -> None:
        super().__init__()
        self.http_conn_id = http_conn_id
        self.timeout = timeout
        self._session: requests.Session | None = None
        self._app_id: str | None = None
        self._base_url: str | None = None

    # ------------------------------------------------------------------ setup
    def _ensure_session(self) -> None:
        if self._session is not None:
            return
        conn = self.get_connection(self.http_conn_id)
        extras = conn.extra_dejson or {}
        app_id = extras.get("app_id")
        if not app_id:
            raise OpenExchangeRatesAPIError(
                f"Connection {self.http_conn_id!r} is missing extras.app_id"
            )
        host = (conn.host or "").rstrip("/") or "https://openexchangerates.org"
        if not host.startswith("https://"):
            raise OpenExchangeRatesAPIError("OXR requires HTTPS; got: " + host)
        self._app_id = app_id
        self._base_url = host
        self._session = requests.Session()

    # -------------------------------------------------------------- public API
    def get_historical(self, rate_date: date) -> dict[str, Any]:
        """Fetch the historical rates JSON for a single UTC date.

        Raises:
            OpenExchangeRatesAPIError: on non-retryable 4xx.
            QuotaExceededError: if the API reports the quota is exhausted.
            requests.HTTPError: on persistent 5xx after retries.
        """
        self._ensure_session()
        assert self._session and self._base_url and self._app_id
        url = f"{self._base_url}/api/historical/{rate_date.isoformat()}.json"
        params = {"app_id": self._app_id}
        log.info("GET %s", url)
        return self._request_with_retry(url, params)

    @retry(
        reraise=True,
        retry=retry_if_exception(_is_retryable),
        wait=wait_exponential(multiplier=1, min=1, max=30),
        stop=stop_after_attempt(5),
        before_sleep=_log_retry,
    )
    def _request_with_retry(self, url: str, params: dict[str, str]) -> dict[str, Any]:
        assert self._session is not None
        resp = self._session.get(url, params=params, timeout=self.timeout)
        # Translate auth/quota errors into typed exceptions before raising.
        if resp.status_code == 429:
            # Surface a typed error so callers can stop early; tenacity will
            # still retry HTTPError 429 a few times via _is_retryable.
            try:
                body = resp.json()
            except ValueError:
                body = {}
            msg = str(body.get("message", "")).lower().replace("_", " ")
            if msg.startswith("not allowed"):
                raise QuotaExceededError(body.get("description") or "OXR quota exhausted")
            resp.raise_for_status()
        if 400 <= resp.status_code < 500 and resp.status_code != 429:
            try:
                body = resp.json()
            except ValueError:
                body = {"raw": resp.text[:300]}
            raise OpenExchangeRatesAPIError(
                f"OXR {resp.status_code}: {body!r}"
            )
        resp.raise_for_status()
        return resp.json()
