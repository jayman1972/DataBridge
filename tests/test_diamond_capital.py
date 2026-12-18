"""Offline sizing checks. No calls to Diamond, PSC or order endpoints."""

import tempfile
import unittest
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from unittest.mock import Mock, patch

from flask import Flask

from sggg import diamond_capital as dc
from sggg.fund_capital import (
    FUNDS,
    apply_capital_basis,
    read_fund_capital,
    register_fund_capital_routes,
)

ALPHA = "EHP Alpha"


def sheet(nav, day="2026-12-04", fund=ALPHA, **fields):
    return {
        "GetNAVSheetResponse": {
            "FundParentID": dc.PARENTS[fund].upper(),
            "FundCurrency": "CAD",
            "ValuationDate": day,
            "NetAssetValue": nav,
            **fields,
        }
    }


def read(fund=ALPHA, day="2026-12-04", psc=40294611.614, transfers=0, history=()):
    cursor = Mock()
    cursor.fetchall.side_effect = [[(2900,)], [(psc, transfers)], history]
    return read_fund_capital(cursor, fund, day, diamond=True)


class TestDiamondCapital(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.enterContext(patch.object(dc, "STORE", Path(tmp.name) / "test.sqlite"))
        self.api = self.enterContext(
            patch.object(dc, "get_diamond_client")
        ).return_value

    def test_parent_identity_and_cad_for_daily_diamond_funds(self):
        self.assertEqual(set(dc.PARENTS), FUNDS - {dc.SOAR})
        self.assertEqual(len(set(dc.PARENTS.values())), 4)
        for fund in dc.PARENTS:
            self.api.get_nav_sheet.return_value = sheet(1000, fund=fund)
            self.assertEqual(read(fund, transfers=-200)["nav_after_flows"], 800)
            self.api.get_nav_sheet.assert_called_with(
                dc.PARENTS[fund], "2026-12-04", timeout_sec=15
            )

    def test_outage_checks_recent_official_evidence_first(self):
        self.api.get_nav_sheet.return_value = sheet(1000)
        read()
        self.api.get_nav_sheet.side_effect = dc.requests.Timeout()
        row = read(day="2026-12-07", psc=975, history=[(20261204, 0)])
        self.assertEqual(row["diamond_nav"], 1000)
        with self.assertRaises(ValueError):
            read(day="2026-12-14", psc=975, history=[])

    def test_oil_demand_regressions(self):
        for day, bad, nav, flow, px, fx, expected in [
            (
                "2026-12-04",
                40294611.614,
                19499098.29,
                -46205.8673,
                138.58,
                1.4232,
                4900,
            ),
            ("2026-12-17", 24052900.7769, 18982793.14, 0, 136.02, 1.4441, 4800),
        ]:
            self.api.get_nav_sheet.return_value = sheet(nav, day)
            capital = read(day=day, psc=bad, transfers=flow)
            self.assertEqual(capital["source"], "diamond_nav_sheet")
            payload = {
                "fund": ALPHA,
                "nav_date": day,
                "fund_nav": bad,
                "positions": [{"quantity": -4800, "exposure": -946690}],
            }
            result = apply_capital_basis(payload, capital)
            self.assertEqual(result["positions"][0]["quantity"], -4800)
            self.assertAlmostEqual(
                result["positions"][0]["exposure_pct_nav"], -94669000 / (nav + flow)
            )
            self.assertEqual(
                int(result["fund_nav"] * 0.05 / px / fx / 100) * 100, expected
            )
            with self.assertRaises(ValueError):
                apply_capital_basis(result, capital)

    def test_shared_close_across_drafts_and_live_transfers(self):
        self.api.get_nav_sheet.return_value = sheet(34675727.49)
        with ThreadPoolExecutor(5) as pool:
            results = list(pool.map(lambda _: read(transfers=-15016797.55), range(7)))
        self.assertTrue(all(row == results[0] for row in results))
        self.assertAlmostEqual(results[0]["nav_after_flows"], 19658929.94)
        self.assertEqual(read(transfers=0)["nav_after_flows"], 34675727.49)
        self.api.get_nav_sheet.assert_called_once()

    def test_fail_closed(self):
        for invalid in [
            sheet(100, fund="EHP Select Alt"),
            sheet(100, FundCurrency="USD"),
            sheet(100, day="2026-12-07"),
            sheet(None),
            sheet(float("nan")),
            sheet(-2),
        ]:
            self.api.get_nav_sheet.return_value = invalid
            with self.assertRaises(ValueError):
                read()
        with self.assertRaises(ValueError):
            read(transfers=None)

    def test_checked_fallback_excludes_target_day_transfers(self):
        self.api.get_nav_sheet.return_value = sheet(1000, "2026-12-03")
        read(day="2026-12-03")
        self.api.get_nav_sheet.side_effect = dc.DiamondNavUnavailableError(
            "Missing", end_date="2026-12-04"
        )
        result = read(psc=805, transfers=-50, history=[(20261203, -200)])
        self.assertEqual(result["source"], "alphadesk_checked")
        self.assertEqual(result["intervening_transfers"], -200)
        self.assertEqual(result["nav_after_flows"], 755)

    def test_soar_daily_including_friday_and_month_end(self):
        with patch.object(
            dc, "get_diamond_client", side_effect=AssertionError("No Diamond for SOAR")
        ):
            for day in ["2026-11-30", "2026-12-04", "2026-12-07"]:
                row = read(dc.SOAR, day, 1500, -75)
                self.assertEqual(row["nav_after_flows"], 1425)
                self.assertEqual(row["source"], "alphadesk_daily")
                self.assertEqual(row, read(dc.SOAR, day, 1800, -75))
                self.assertNotIn("diamond_date", row)
            for bad in [0, None, float("nan"), -100]:
                with self.assertRaises(ValueError):
                    read(dc.SOAR, "2026-12-08", bad)

    def test_cold_outage_for_all_four_funds(self):
        for fund, failure in zip(
            dc.PARENTS,
            [
                RuntimeError("503"),
                dc.requests.Timeout(),
                dc.requests.ConnectionError(),
                dc.DiamondNavUnavailableError("missing", end_date="2026-12-04"),
            ],
            strict=True,
        ):
            self.api.get_nav_sheet.side_effect = failure
            row = read(fund, psc=820, transfers=-10, history=[(20261203, 1000, -200)])
            self.assertEqual(row["source"], "alphadesk_prior_checked")
            self.assertEqual(row["prior_date"], "2026-12-03")
            self.assertEqual(row["nav_after_flows"], 810)

    def test_missing_credentials_and_invalid_prior_values(self):
        dc.get_diamond_client.return_value = None
        for psc, history in [
            (40294611.61, [(20261203, 19780819.89, 0)]),
            (24052900.78, [(20261203, 18442269.69, -50000)]),
            (1000, [(20261203, 1000, None)]),
            (1000, [(20261203, 1000, 0)] * 2),
            (1000, [(20261125, 1000, 0)]),
            (1000, []),
        ]:
            with self.assertRaises(ValueError):
                read(psc=psc, history=history)
        self.assertEqual(
            read(psc=985, history=[(20261203, 1000, 0)])["nav_after_flows"], 985
        )

    def test_routes_opt_in_together(self):
        app = Flask(__name__)
        register_fund_capital_routes(app, service_key="test")
        app.add_url_rule(
            "/sggg/portfolio",
            "portfolio",
            lambda: {
                "fund": ALPHA,
                "nav_date": "2026-12-04",
                "fund_nav": 1,
                "positions": [],
            },
        )
        self.api.get_nav_sheet.return_value = sheet(1000)
        client = app.test_client()
        with patch(
            "sggg.fund_capital.fetch_fund_capital", return_value=read()
        ) as fetch:
            for path in ["fund-capital", "portfolio"]:
                url = f"/sggg/{path}?fund=EHP%20Alpha&date=2026-12-04&profile=production_snapshot&capital_version=2"
                response = client.get(url, headers={"Authorization": "Bearer test"})
                self.assertEqual(response.json["fund_nav"], 1000)
                fetch.assert_called_with(ALPHA, "2026-12-04", diamond=True)
        self.assertEqual(client.get("/sggg/portfolio").json["fund_nav"], 1)
