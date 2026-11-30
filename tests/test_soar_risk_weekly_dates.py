"""Weekly Friday/holiday NAV strike selection, independent of month-end sheets."""

from __future__ import annotations

import sys
import unittest
from datetime import date
from pathlib import Path
from unittest.mock import Mock, patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

from sggg.diamond_client import DiamondNavUnavailableError
from sggg.soar_risk_data import (
    DiamondValuationDateMismatch,
    _diamond_holdings,
    _valuation_dates_after_handoff,
    weekly_position_date,
)


class SoarWeeklyDateTests(unittest.TestCase):
    def test_weekend_month_end_portfolio_uses_friday_prices(self) -> None:
        for friday, month_end in (
            (date(2026, 10, 30), date(2026, 10, 31)),
            (date(2026, 5, 29), date(2026, 5, 31)),
        ):
            with self.subTest(month_end=month_end):
                client = Mock()
                client.get_portfolio.return_value = {
                    "GetPortfolioResponse": {
                        "ValuationDate": month_end.isoformat(),
                        "PortfolioRecordDetails": [{
                            "BaseMarketValue": 100.0,
                            "PricingTicker": "SPY US",
                            "QuoteDate": friday.isoformat(),
                            "SecurityName": "SPY",
                            "Quantity": 1,
                        }],
                    }
                }
                holdings = _diamond_holdings(client, friday, 1_000.0)
                self.assertEqual(holdings[0]["symbol"], "SPY.US")
                self.assertEqual(holdings[0]["weight"], 0.1)
                client.get_portfolio.assert_called_once_with(
                    "41010000-7f79-9c86-0bd2-45484608d9e1", friday.isoformat()
                )

    def test_weekend_month_end_does_not_allow_stale_prices_or_other_report_dates(self) -> None:
        client = Mock()
        client.get_portfolio.return_value = {
            "GetPortfolioResponse": {
                "ValuationDate": "2026-10-31",
                "PortfolioRecordDetails": [{
                    "BaseMarketValue": 100.0,
                    "PricingTicker": "SPY US",
                    "QuoteDate": "2026-10-29",
                    "SecurityName": "SPY",
                    "Quantity": 1,
                }],
            }
        }
        with self.assertRaisesRegex(ValueError, "date does not match"):
            _diamond_holdings(client, date(2026, 10, 29), 1_000.0)
        with self.assertRaisesRegex(ValueError, "Stale Diamond price"):
            _diamond_holdings(client, date(2026, 10, 30), 1_000.0)

        client.get_portfolio.return_value["GetPortfolioResponse"]["ValuationDate"] = "2026-11-07"
        with self.assertRaisesRegex(ValueError, "date does not match"):
            _diamond_holdings(client, date(2026, 11, 6), 1_000.0)

    def test_normal_friday_wins_over_midweek_month_end(self) -> None:
        friday = date(2026, 10, 2)
        with patch("sggg.soar_risk_data._class_b_nav", return_value=({}, {})) as nav:
            self.assertEqual(weekly_position_date(object(), friday), friday)
            self.assertEqual(nav.call_count, 1)

    def test_friday_holiday_uses_last_exact_weekly_strike(self) -> None:
        friday = date(2026, 4, 3)  # Good Friday; SOAR struck on Thursday.

        def nav(_client: object, day: date, *, require_class_b: bool = True) -> tuple[dict, dict]:
            self.assertFalse(require_class_b)
            if day == friday:
                raise DiamondValuationDateMismatch("Diamond returned 2026-04-10")
            if day == date(2026, 4, 2):
                return {}, {}
            self.fail(f"Unexpected NAV lookup: {day}")

        with patch("sggg.soar_risk_data._class_b_nav", side_effect=nav):
            self.assertEqual(weekly_position_date(object(), friday), date(2026, 4, 2))

    def test_unfinalized_friday_waits_instead_of_using_midweek_strike(self) -> None:
        friday = date(2026, 10, 30)
        pending = DiamondNavUnavailableError("not finalized", end_date="2026-10-31")
        bbg = Mock()
        bbg.get_historical_data.return_value = [
            {"date": "2026-10-29", "PX_LAST": 1.0},
            {"date": "2026-10-30", "PX_LAST": 1.0},
        ]
        with patch("sggg.soar_risk_data._class_b_nav", side_effect=pending) as nav:
            with self.assertRaisesRegex(DiamondNavUnavailableError, "not finalized"):
                weekly_position_date(object(), friday, bbg)
            self.assertEqual(nav.call_count, 1)

    def test_unfinalized_holiday_friday_uses_thursday_strike(self) -> None:
        friday = date(2026, 4, 3)
        pending = DiamondNavUnavailableError("not finalized", end_date="2026-04-10")
        bbg = Mock()
        bbg.get_historical_data.return_value = [{"date": "2026-04-02", "PX_LAST": 1.0}]

        def nav(_client: object, day: date, *, require_class_b: bool = True) -> tuple[dict, dict]:
            self.assertFalse(require_class_b)
            if day == friday:
                raise pending
            self.assertEqual(day, date(2026, 4, 2))
            return {}, {}

        with patch("sggg.soar_risk_data._class_b_nav", side_effect=nav):
            self.assertEqual(weekly_position_date(object(), friday, bbg), date(2026, 4, 2))

    def test_intervening_month_end_affects_return_chain_not_report_date(self) -> None:
        def nav(_client: object, day: date) -> tuple[dict, dict]:
            self.assertEqual(day, date(2026, 10, 31))
            return {}, {}

        with (
            patch("sggg.soar_risk_data.weekly_position_date", side_effect=lambda _c, d, _b: d),
            patch("sggg.soar_risk_data._class_b_nav", side_effect=nav),
        ):
            self.assertEqual(
                _valuation_dates_after_handoff(object(), object(), date(2026, 11, 6)),
                [date(2026, 10, 30), date(2026, 10, 31), date(2026, 11, 6)],
            )

    def test_no_extra_month_end_strike_is_not_required(self) -> None:
        with (
            patch("sggg.soar_risk_data.weekly_position_date", side_effect=lambda _c, d, _b: d),
            patch(
                "sggg.soar_risk_data._class_b_nav",
                side_effect=DiamondValuationDateMismatch("Diamond returned 2026-10-30"),
            ),
        ):
            self.assertEqual(
                _valuation_dates_after_handoff(object(), object(), date(2026, 11, 6)),
                [date(2026, 10, 30), date(2026, 11, 6)],
            )


if __name__ == "__main__":
    unittest.main()
