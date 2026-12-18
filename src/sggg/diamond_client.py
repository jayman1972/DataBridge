"""
SGGG Diamond API client.
Authenticates with username/password, caches AuthKey (1hr expiry), and calls GetPortfolio, GetPortfolioTrades, etc.
Spec: Diamond API v2.03 - https://api.sgggfsi.com/api/v1/
"""

from __future__ import annotations

import os
import threading
import time
from datetime import date, datetime
from typing import Any
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

from sggg.nav_sheet_parse import (
    fund_aum_from_summary,
    normalize_valuation_date,
    parse_diamond_nav_unavailable,
)

try:
    import requests
    REQUESTS_AVAILABLE = True
except ImportError:
    REQUESTS_AVAILABLE = False
    requests = None

BASE_URL = "https://api.sgggfsi.com/api/v1"
AUTH_EXPIRY_BUFFER_SEC = 300  # Refresh AuthKey 5 min before expiry

# Successful GetNAVSheet responses only (fund_id + ValuationDate). Not used for errors / not-finalized.
_NAV_SHEET_SUCCESS_CACHE: dict[str, tuple[float, Any]] = {}


def _nav_sheet_success_cache_ttl_sec() -> int:
    return int(os.environ.get("SGGG_NAV_SHEET_CACHE_SEC", "1800"))


def _nav_sheet_cache_key(fund_id: str, valuation_date: str) -> str:
    return f"{fund_id}:{normalize_valuation_date(valuation_date)}"


def _prune_nav_sheet_success_cache() -> None:
    now = time.time()
    for key, (expiry, _) in list(_NAV_SHEET_SUCCESS_CACHE.items()):
        if now >= expiry:
            _NAV_SHEET_SUCCESS_CACHE.pop(key, None)


def get_nav_sheet_raw_cached(fund_id: str, valuation_date: str) -> Any | None:
    """Return cached GetNAVSheet JSON if still within TTL (default 30 minutes)."""
    _prune_nav_sheet_success_cache()
    key = _nav_sheet_cache_key(fund_id, valuation_date)
    row = _NAV_SHEET_SUCCESS_CACHE.get(key)
    if not row:
        return None
    expiry, raw = row
    if time.time() >= expiry:
        _NAV_SHEET_SUCCESS_CACHE.pop(key, None)
        return None
    return raw


def nav_sheet_summary_cacheable(summary: dict[str, Any]) -> bool:
    """Cache only when fund-level AUM is present (class NAVs alone break SGGG day change)."""
    return fund_aum_from_summary(summary) is not None


def set_nav_sheet_raw_cached(fund_id: str, valuation_date: str, raw: Any) -> None:
    key = _nav_sheet_cache_key(fund_id, valuation_date)
    _NAV_SHEET_SUCCESS_CACHE[key] = (
        time.time() + _nav_sheet_success_cache_ttl_sec(),
        raw,
    )


def should_skip_diamond_early_for_today(valuation_date: str) -> str | None:
    """
    Before the usual NAV release window, skip Diamond for today's valuation date.
    GetNAVSheet still takes ~60s+ to return 'not finalized' — this avoids that wait.
    Disable with SGGG_NAV_CHECKER_SKIP_EARLY_TODAY=0 or request force_diamond=true.
    """
    if os.environ.get("SGGG_NAV_CHECKER_SKIP_EARLY_TODAY", "1").strip().lower() in (
        "0",
        "false",
        "no",
    ):
        return None
    try:
        tz = ZoneInfo("America/Toronto")
    except ZoneInfoNotFoundError:
        tz = datetime.now().astimezone().tzinfo
    now = datetime.now(tz)
    val = date.fromisoformat(normalize_valuation_date(valuation_date))
    if val != now.date():
        return None
    if (now.hour, now.minute) >= (16, 30):
        return None
    return (
        f"NAV for {valuation_date} is usually not published until after 4:30pm Eastern. "
        "Diamond was not called (use force check to query SGGG anyway)."
    )


class DiamondNavUnavailableError(Exception):
    """NAV sheet not finalized for the requested valuation period."""

    def __init__(self, message: str, *, end_date: str):
        self.end_date = end_date
        self.user_message = message
        super().__init__(message)


class DiamondAPIClient:
    def __init__(
        self,
        username: str,
        password: str,
        base_url: str = BASE_URL,
    ):
        self.username = username
        self.password = password
        self.base_url = base_url.rstrip("/")
        self._auth_key: str | None = None
        self._auth_key_expires_at: float = 0
        self._auth_lock = threading.Lock()

    def _ensure_auth(self) -> str:
        now = time.time()
        if self._auth_key and now < self._auth_key_expires_at - AUTH_EXPIRY_BUFFER_SEC:
            return self._auth_key
        with self._auth_lock:
            now = time.time()
            if self._auth_key and now < self._auth_key_expires_at - AUTH_EXPIRY_BUFFER_SEC:
                return self._auth_key
            self._auth_key = self._login()
            self._auth_key_expires_at = now + 3600  # 1 hour
            return self._auth_key

    def _login(self) -> str:
        if not REQUESTS_AVAILABLE:
            raise ImportError("requests package required. pip install requests")
        url = f"{self.base_url}/login/"
        payload = {"Username": self.username, "Password": self.password}
        resp = requests.post(url, json=payload, timeout=30)
        try:
            resp.raise_for_status()
        except Exception as e:
            body = (resp.text or "").strip()
            snippet = body[:2000] + ("...(truncated)" if len(body) > 2000 else "")
            raise RuntimeError(f"Diamond login failed: HTTP {getattr(resp, 'status_code', '?')}: {snippet}") from e
        data = resp.json()
        auth_key = data.get("AuthKey") or data.get("Authkey")
        if not auth_key:
            raise ValueError("Login response missing AuthKey")
        return auth_key

    def _post(
        self,
        path: str,
        payload: dict[str, Any],
        accept_json: bool = True,
        *,
        auth_key: str | None = None,
    ) -> Any:
        auth = auth_key or self._ensure_auth()
        return _diamond_post(self.base_url, path, payload, auth, accept_json=accept_json)

    def get_portfolio(
        self,
        fund_id: str,
        valuation_date: str,
        reference_date: str | None = None,
        exclude_flat_positions: bool = False,
        exclude_not_priced_positions: bool = True,
    ) -> Any:
        """
        Get finalized portfolio data for a fund.
        valuation_date: yyyy-mm-dd
        reference_date: optional, yyyy-mm-dd (default: Jan 1 of valuation year)
        """
        payload = {
            "FundID": fund_id,
            "ValuationDate": valuation_date,
            "ExcludeFlatPositions": exclude_flat_positions,
            "ExcludeNotPricedPositions": exclude_not_priced_positions,
        }
        if reference_date:
            payload["ReferenceDate"] = reference_date
        return self._post("GetPortfolio/", payload)

    def get_portfolio_trades(
        self,
        fund_parent_id: str,
        start_date: str | None = None,
        end_date: str | None = None,
        date_type: str = "ValuationDate",
    ) -> Any:
        """
        Get portfolio trade details for a fund.
        start_date, end_date: yyyy-mm-dd (range cannot exceed 1 month)
        date_type: ValuationDate (V), SettlementDate (S), TradeDate (T), ProcessDate (P)
        """
        payload = {"FundParentID": fund_parent_id, "DateType": date_type}
        if start_date:
            payload["StartDate"] = start_date
        if end_date:
            payload["EndDate"] = end_date
        return self._post("GetPortfolioTrades/", payload)

    def get_nav_sheet(
        self,
        fund_id: str,
        valuation_date: str,
        *,
        auth_key: str | None = None,
        timeout_sec: int | None = None,
    ) -> Any:
        return fetch_nav_sheet(
            self.base_url,
            fund_id,
            valuation_date,
            auth_key=auth_key or self._ensure_auth(),
            timeout_sec=timeout_sec,
        )

    def get_fund_details(self, fund_id: str) -> Any:
        payload = {"FundID": fund_id}
        return self._post("GetFundDetails/", payload)


_cached_diamond_client: DiamondAPIClient | None = None
_cached_diamond_credentials: tuple[str, str] | None = None
_thread_local = threading.local()


def _get_http_session() -> requests.Session:
    """One Session per thread for HTTP keep-alive to api.sgggfsi.com."""
    sess = getattr(_thread_local, "session", None)
    if sess is None:
        sess = requests.Session()
        _thread_local.session = sess
    return sess


def _diamond_post(
    base_url: str,
    path: str,
    payload: dict[str, Any],
    auth_key: str,
    *,
    accept_json: bool = True,
    timeout_sec: int | None = None,
) -> Any:
    """Thread-safe Diamond POST (no client lock during HTTP)."""
    if not REQUESTS_AVAILABLE:
        raise ImportError("requests package required. pip install requests")
    url = f"{base_url.rstrip('/')}/{path.lstrip('/')}"
    headers = {
        "Authorization": f"AuthKey {auth_key}",
        "AuthKey": auth_key,
        "Content-Type": "application/json",
    }
    # GetNAVSheet can be slow; default 120s read (override with SGGG_DIAMOND_HTTP_TIMEOUT).
    if timeout_sec is None:
        timeout_sec = int(os.environ.get("SGGG_DIAMOND_HTTP_TIMEOUT", "120"))
    resp = _get_http_session().post(url, json=payload, headers=headers, timeout=timeout_sec)
    try:
        resp.raise_for_status()
    except Exception as e:
        body = (resp.text or "").strip()
        snippet = body[:2000] + ("...(truncated)" if len(body) > 2000 else "")
        raise RuntimeError(
            f"Diamond request failed: {path} HTTP {getattr(resp, 'status_code', '?')}: {snippet}"
        ) from e
    if accept_json:
        return resp.json()
    return resp.text


def fetch_nav_sheet(
    base_url: str,
    fund_id: str,
    valuation_date: str,
    *,
    auth_key: str,
    timeout_sec: int | None = None,
) -> Any:
    payload = {"FundID": fund_id, "ValuationDate": valuation_date}
    try:
        return _diamond_post(base_url, "GetNAVSheet/", payload, auth_key, timeout_sec=timeout_sec)
    except RuntimeError as exc:
        parsed = parse_diamond_nav_unavailable(exc, valuation_date)
        if parsed:
            raise DiamondNavUnavailableError(
                parsed["message"],
                end_date=parsed["end_date"],
            ) from exc
        raise


def get_diamond_client() -> DiamondAPIClient | None:
    """Return a process-wide Diamond client from env vars, or None if not configured."""
    global _cached_diamond_client, _cached_diamond_credentials
    username = os.environ.get("SGGG_DIAMOND_USERNAME", "").strip()
    password = os.environ.get("SGGG_DIAMOND_PASSWORD", "").strip()
    if not username or not password:
        return None
    creds = (username, password)
    if _cached_diamond_client is None or _cached_diamond_credentials != creds:
        _cached_diamond_client = DiamondAPIClient(username=username, password=password)
        _cached_diamond_credentials = creds
    return _cached_diamond_client
