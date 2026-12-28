"""Missing inputs leave dependent report metrics blank without hiding good data."""

from __future__ import annotations

import sys
import unittest
from contextlib import ExitStack
from datetime import date, datetime
from pathlib import Path
from unittest.mock import Mock, patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

from sggg import soar_risk_data as data
from sggg import soar_risk_pdf as renderer

AS_OF = date(2026, 11, 27)


class SoarRiskMissingDataTests(unittest.TestCase):
    def collect(self, *, missing_nav=False, missing_beta=False, missing_volume=False,
                missing_history=False, zero_short_interest=False, si_float=None):
        diamond = Mock()
        diamond.get_portfolio.return_value = {"GetPortfolioResponse": {
            "ValuationDate": AS_OF.isoformat(),
            "PortfolioRecordDetails": [
                {"PricingTicker": "SPY US", "QuoteDate": AS_OF.isoformat(),
                 "SecurityName": "SPY", "Quantity": 100, "BaseMarketValue": 150_000},
                {"PricingTicker": "SMH US", "QuoteDate": AS_OF.isoformat(),
                 "SecurityName": "SMH", "Quantity": -20, "BaseMarketValue": -50_000},
            ],
        }}
        bbg = Mock()

        def reference(*, tickers, fields, **_kwargs):
            if "BETA_RAW_OVERRIDABLE" in fields:
                return {ticker: {"BETA_RAW_OVERRIDABLE": 1.2}
                        for ticker in tickers if not (missing_beta and ticker.startswith("SMH"))}
            self.assertEqual(set(fields), {"SHORT_INT_RATIO", "SI_PERCENT_EQUITY_FLOAT"})
            self.assertEqual(tickers, ["SMH US Equity"])
            return {"SMH US Equity": {"SHORT_INT_RATIO": 0 if zero_short_interest else 0.99,
                                      "SI_PERCENT_EQUITY_FLOAT": si_float}}

        bbg.get_reference_data.side_effect = reference
        bbg.get_historical_data.return_value = [
            {"date": AS_OF.isoformat(), "PX_VOLUME": 100_000} for _ in range(19 if missing_volume else 20)
        ]
        nav_summary = {"net_asset_value_native": 100_000,
                       "classes": [{"class_id": "950B", "nav_currency": "CAD", "navpu": 12.5}]}
        with ExitStack() as stack:
            stack.enter_context(patch.object(data, "_class_b_nav", return_value=(nav_summary, {}),
                                            side_effect=ValueError("Missing NAV sheet") if missing_nav else None))
            stack.enter_context(patch.object(data, "_performance", return_value=[
                {"label": "Last Week", "fund": 0.01, "tsx": 0.02, "spx": 0.03}]))
            stack.enter_context(patch.object(data, "_psc_daily_returns", return_value={AS_OF: 0.01}))
            stack.enter_context(patch.object(data, "_psc_weekly_trades", return_value=[]))
            stack.enter_context(patch.object(data, "_read_model_csv", return_value={}))
            stack.enter_context(patch.object(data, "_production_model_returns", return_value={}))
            stack.enter_context(patch.object(data, "merge_model_returns", return_value={}))
            stack.enter_context(patch.object(data, "growth_series", return_value=([], [], []),
                side_effect=ValueError("Model history is incomplete") if missing_history else None))
            stack.enter_context(patch.object(data, "historical_var_95", return_value=(0.02, 252),
                side_effect=ValueError("Insufficient VaR history") if missing_history else None))
            stack.enter_context(patch.object(data, "_scenarios", return_value=[{"label": "Test", "return": 0.1}]))
            stack.enter_context(patch.object(data.LOGGER, "warning"))
            return data.collect_soar_risk_report(
                as_of=AS_OF, diamond=diamond, bbg=bbg, supabase_client=object(),
                psc_connection=object(), generated_at=datetime(2026, 11, 30),
            )

    def test_missing_smh_float_preserves_days_to_cover_and_other_metrics(self):
        report = self.collect()
        short = report["short_interest"][0]
        self.assertEqual(short["short_interest_days"], 0.99)
        self.assertIsNone(short["short_interest_float"])
        self.assertEqual(report["exposure"], {"long": 1.5, "short": -0.5, "net": 1.0, "gross": 2.0})
        self.assertEqual(report["var_95_1d"], 0.02)
        self.assertEqual(report["liquidity"]["short"]["liquid"], 1)
        self.assertEqual(len(report["warnings"]), 1)
        self.assertIn("Missing or invalid SMH US Equity short interest % float", report["warnings"][0])

    def test_market_short_interest_is_the_workbook_bloomberg_value_independent_of_fund_weight(self):
        report = self.collect(si_float=48.67)
        short = report["short_interest_float"][0]
        self.assertEqual(short["short_interest_float"], 48.67)
        self.assertEqual(short["weight"], -0.5)
        self.assertEqual(report["warnings"], [])

    def test_zero_is_a_valid_observation(self):
        report = self.collect(zero_short_interest=True, si_float=0)
        self.assertEqual(report["short_interest"][0]["short_interest_days"], 0)
        self.assertEqual(report["short_interest_float"][0]["short_interest_float"], 0)
        self.assertFalse(any("short interest days" in warning for warning in report["warnings"]))

    def test_short_interest_uses_latest_known_value_and_records_date_only_in_warnings(self):
        bbg = Mock()
        bbg.get_historical_data.return_value = [
            {"date": "2026-11-30", "SI_PERCENT_EQUITY_FLOAT": 99},
            {"date": "2026-11-25", "SI_PERCENT_EQUITY_FLOAT": None},
            {"date": "2026-11-20", "SI_PERCENT_EQUITY_FLOAT": 2.5},
            {"date": "2026-11-13", "SI_PERCENT_EQUITY_FLOAT": 1.5},
        ]
        warnings = []
        value, day = data._market_value_with_history(
            bbg, "SMH US Equity", "SI_PERCENT_EQUITY_FLOAT", None, AS_OF, "short interest % float", warnings)
        self.assertEqual((value, day), (2.5, "2026-11-20"))
        self.assertIn("using last known value 2.5 from 2026-11-20", warnings[0])

    def test_volume_uses_prior_valid_observations_instead_of_zero_filling(self):
        bbg = Mock()
        bbg.get_reference_data.return_value = {"SPY US Equity": {"BETA_RAW_OVERRIDABLE": 1.2}}
        bbg.get_historical_data.return_value = [
            {"date": f"2026-11-{day:02d}", "PX_VOLUME": day * 1000} for day in range(1, 26)
        ] + [{"date": "2026-11-27", "PX_VOLUME": None}]
        holdings = [{"ticker": "SPY US Equity", "base_market_value": 100_000}]
        warnings = []
        data._enrich_holdings(bbg, holdings, AS_OF, warnings)
        self.assertEqual(holdings[0]["adv20"], sum(range(6, 26)) * 1000 / 20)
        self.assertEqual(holdings[0]["adv20_date"], "2026-11-25")
        self.assertIn("through 2026-11-25", warnings[0])

    def test_missing_beta_and_volume_do_not_become_zero_risk_or_illiquid(self):
        report = self.collect(missing_beta=True, missing_volume=True)
        self.assertEqual(report["beta"]["long"], 1.2)
        self.assertIsNone(report["beta"]["short"])
        self.assertIsNone(report["beta"]["adjusted_net"])
        self.assertEqual(report["liquidity"]["long"]["names"], 1)
        self.assertIsNone(report["liquidity"]["long"]["liquid"])
        self.assertIsNone(report["liquidity"]["short"]["pct_notional"])
        self.assertEqual(report["exposure"]["gross"], 2.0)

    def test_missing_nav_leaves_weights_blank_but_preserves_positions(self):
        report = self.collect(missing_nav=True)
        self.assertIsNone(report["fund_nav"])
        self.assertIsNone(report["class_b_navpu"])
        self.assertEqual(len(report["holdings"]), 2)
        self.assertTrue(all(row["weight"] is None for row in report["holdings"]))
        self.assertTrue(all(value is None for value in report["exposure"].values()))

    def test_insufficient_history_leaves_var_and_chart_blank(self):
        report = self.collect(missing_history=True)
        self.assertIsNone(report["var_95_1d"])
        self.assertEqual(report["chart"]["actual_growth"], [])
        self.assertTrue(any("VaR" in warning for warning in report["warnings"]))
        self.assertTrue(any("Model history" in warning for warning in report["warnings"]))
        self.assertEqual(report["performance"][0]["fund"], 0.01)

    def test_tlt_uses_long_treasury_index_only_for_pre_inception_scenario(self):
        bbg = Mock()

        def history(*, ticker, start_date, end_date, **_kwargs):
            if start_date == "2001-09-05":
                self.assertEqual(ticker, "LT11TRUU Index")
                return [{"date": start_date, "PX_LAST": 229.76}, {"date": end_date, "PX_LAST": 231.40}]
            self.assertEqual(ticker, "TLT US Equity")
            return [{"date": start_date, "PX_LAST": 100}, {"date": end_date, "PX_LAST": 110}]

        bbg.get_historical_data.side_effect = history
        warnings = []
        rows = data._scenarios(bbg, [{"ticker": "TLT US Equity", "weight": -0.25}], warnings)
        self.assertEqual(warnings, [])
        self.assertAlmostEqual(rows[-1]["return"], -0.25 * (231.40 / 229.76 - 1))
        for row in rows[:-1]:
            self.assertAlmostEqual(row["return"], -0.025)

    def test_scenario_requires_all_positions_instead_of_partial_pnl(self):
        bbg = Mock()

        def history(*, ticker, start_date, end_date, **_kwargs):
            if ticker == "SOXX US Equity":
                return []
            return [{"date": start_date, "PX_LAST": 100}, {"date": end_date, "PX_LAST": 110}]

        bbg.get_historical_data.side_effect = history
        warnings = []
        with self.assertLogs(data.LOGGER, level="WARNING"):
            scenarios = data._scenarios(bbg, [
                {"ticker": "SPY US Equity", "weight": 1.5},
                {"ticker": "SMH US Equity", "weight": -0.5},
            ], warnings)
        self.assertTrue(all(row["return"] is None for row in scenarios))
        self.assertEqual(len(warnings), len(scenarios))
        self.assertTrue(all("SMH" in warning and "no history" in warning for warning in warnings))

    def test_pdf_stays_three_pages_and_does_not_render_operator_warnings(self):
        report = self.collect(missing_beta=True, missing_volume=True, missing_history=True)
        report["warnings"].append("UNIQUE_OPERATOR_WARNING_NOT_FOR_PDF")
        with patch.object(renderer, "_text", wraps=renderer._text) as text:
            pdf = renderer.build_soar_risk_pdf(report)
        self.assertTrue(pdf.startswith(b"%PDF-"))
        self.assertIn(b"/Count 3", pdf)
        displayed = " ".join(str(call.args[3]) for call in text.call_args_list)
        self.assertIn(
            "EHP confirms that all trades proposed/directed by Goodman Wealth Partners "
            "were executed, and no trades for the Fund were executed without pre-approval "
            "from the PM of Goodman Wealth Partners.",
            displayed,
        )
        self.assertNotIn("UNIQUE_OPERATOR_WARNING_NOT_FOR_PDF", displayed)
        self.assertNotIn("Missing", displayed)
        self.assertNotIn("None", displayed)
        self.assertIn("1.0%", displayed)
        self.assertEqual(renderer._number_text(None, ".1f"), "")
        self.assertEqual(renderer._number_text(0, ".1f"), "0.0")


if __name__ == "__main__":
    unittest.main()
