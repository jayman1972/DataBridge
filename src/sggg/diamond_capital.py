"""Shared production close. Only verified parent-fund CAD NAVs can anchor sizing."""

from __future__ import annotations

import json
import math
import sqlite3
import threading
from contextlib import closing
from datetime import date, datetime, timedelta
from pathlib import Path
from typing import Any
from zoneinfo import ZoneInfo

import requests

from sggg.diamond_client import DiamondNavUnavailableError, get_diamond_client
from sggg.nav_sheet_parse import normalize_diamond_sheet_date

SOAR = "The Soar Fund"
PARENTS = {
    "EHP Alpha": "415a3530-3034-4536-4432-303030364337",
    "EHP Tact Growth Alt": "41010000-7f7a-0a65-d559-45484608db40",
    "EHP Select Alt": "41323030-3031-4144-3637-303030364338",
    "EHP Strat Inc Alt": "41010000-7f2a-d7e8-776f-45484608d91c",
    SOAR: "41010000-7f79-9c86-0bd2-45484608d9e1",
}
LOCKS = {name: threading.Lock() for name in PARENTS}
STORE = Path(__file__).resolve().parents[2] / ".cache" / "production-capital-v2.sqlite"
MAX_DRIFT = 0.05


def official_nav(client: Any, fund: str, day: date) -> float | None:
    parent = PARENTS[fund]
    try:
        response = client.get_nav_sheet(parent, day.isoformat(), timeout_sec=25)
    except DiamondNavUnavailableError:
        return None
    body = response.get("GetNAVSheetResponse") or {}
    if (
        str(body.get("FundParentID")).lower() != parent
        or body.get("FundCurrency") != "CAD"
    ):
        raise ValueError("Diamond returned an unexpected fund or currency")
    actual = normalize_diamond_sheet_date(body.get("ValuationDate"))
    if not actual:
        raise ValueError("Diamond valuation date is missing")
    if date.fromisoformat(actual) != day:
        # A weekly request can resolve to a later SOAR strike. Never use it.
        if fund == SOAR:
            return None
        raise ValueError("Diamond valuation date does not match the requested close")
    raw = body.get("NetAssetValue")
    if isinstance(raw, bool) or not raw:
        raise ValueError("Diamond parent NAV is missing")
    value = float(raw)
    if not math.isfinite(value) or value <= 0:
        raise ValueError("Diamond parent NAV is invalid")
    return value


def _resolve(
    cursor: Any,
    portfolio_id: int,
    fund: str,
    day: date,
    psc_nav: Any,
    client: Any,
    db: sqlite3.Connection | None = None,
) -> dict[str, Any]:
    if client is None:
        raise ValueError("Diamond connection is not configured")
    verified = {}
    if db is not None:
        for saved_day, raw in db.execute(
            "SELECT nav_date,evidence FROM closes WHERE fund=? AND nav_date BETWEEN ? AND ? ORDER BY observed_day",
            (fund, (day - timedelta(days=7)).isoformat(), day.isoformat()),
        ):
            record = json.loads(raw)
            if record["source"] == "diamond_nav_sheet":
                verified[saved_day] = record["nav_before_flows"]
            else:
                verified.setdefault(record["diamond_date"], record["diamond_nav"])
    offline = False
    for offset in range(8):
        candidate = day - timedelta(days=offset)
        # SOAR strikes weekly and at calendar month end. Also try Thursday
        # after an unavailable Friday (exchange holiday).
        if fund == SOAR:
            month_end = (candidate + timedelta(days=1)).month != candidate.month
            if (
                not month_end
                and candidate.weekday() != 4
                and not (candidate.weekday() == 3 and offset > 0)
            ):
                continue
        elif candidate.weekday() > 4:
            continue
        anchor = verified.get(candidate.isoformat())
        if not offline and (offset == 0 or anchor is None):
            try:
                anchor = official_nav(client, fund, candidate)
            except (requests.Timeout, requests.ConnectionError):
                # Only cached official NAVs qualify. Never chain PSC estimates.
                offline = True
        if anchor is None:
            continue
        if offset == 0:
            return {"source": "diamond_nav_sheet", "nav_before_flows": anchor}
        # PSC transfers on the anchor date affect the NEXT opening. Exclude
        # today's transfers here, since they enter sizing separately below.
        cursor.execute(
            "SELECT date_int,Transfers_In FROM psc_hist_group_portfolio_nav "
            "WHERE Portfolio_ID=? AND date_int>=? AND date_int<? ORDER BY date_int",
            (
                portfolio_id,
                int(candidate.strftime("%Y%m%d")),
                int(day.strftime("%Y%m%d")),
            ),
        )
        history = cursor.fetchall()
        dates = {int(row[0]) for row in history}
        if (
            not history
            or int(candidate.strftime("%Y%m%d")) not in dates
            or len(dates) != len(history)
            or any(row[1] is None for row in history)
        ):
            raise ValueError("Incomplete AlphaDesk transfer history for Diamond check")
        flows = math.fsum(float(row[1]) for row in history)
        reference = anchor + flows
        close = float(psc_nav or 0)
        if (
            not math.isfinite(reference)
            or reference <= 0
            or not math.isfinite(close)
            or abs(close - reference) > MAX_DRIFT * reference
        ):
            raise ValueError(
                f"{fund} AlphaDesk NAV failed the 5% Diamond check for {day}. Review before sizing."
            )
        return {
            "source": "alphadesk_checked",
            "nav_before_flows": close,
            "diamond_date": candidate.isoformat(),
            "diamond_nav": anchor,
            "intervening_transfers": flows,
        }
    raise ValueError(f"No verified Diamond NAV within seven days of {day} for {fund}")


def shared_close(
    cursor: Any, portfolio_id: int, fund: str, nav_date: str, psc_nav: Any
) -> dict[str, Any]:
    """One close per fund and prior session across bridge threads and restarts."""
    day = date.fromisoformat(nav_date)
    today = datetime.now(ZoneInfo("America/Toronto")).date()
    if day > today:
        raise ValueError("Future NAVs cannot be used for trade sizing")
    # A setup preview on valuation day must never freeze an early estimate
    # for the following morning. Isolate replays from that morning as well.
    with LOCKS[fund]:
        if day == today:
            return _resolve(
                cursor, portfolio_id, fund, day, psc_nav, get_diamond_client()
            )
        STORE.parent.mkdir(exist_ok=True)
        key = (fund, nav_date, today.isoformat())
        with closing(sqlite3.connect(STORE, timeout=10)) as db:
            db.execute(
                "CREATE TABLE IF NOT EXISTS closes (fund TEXT, nav_date TEXT, "
                "observed_day TEXT, evidence TEXT NOT NULL, PRIMARY KEY(fund,nav_date,observed_day))"
            )
            query = "SELECT evidence FROM closes WHERE fund=? AND nav_date=? AND observed_day=?"
            saved = db.execute(query, key).fetchone()
            if saved:
                return json.loads(saved[0])
            close = _resolve(
                cursor, portfolio_id, fund, day, psc_nav, get_diamond_client(), db
            )
            with db:
                db.execute(
                    "INSERT OR IGNORE INTO closes VALUES (?,?,?,?)",
                    (*key, json.dumps(close, allow_nan=False)),
                )
            return json.loads(db.execute(query, key).fetchone()[0])
