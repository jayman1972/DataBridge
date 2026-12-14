# SOAR weekly risk report

`data_bridge_runtime.py` serves the independent three-page SOAR PDF at
`POST /sggg/risk-reports/soar`. The route requires the bridge service key and is
intended to be called by the authenticated Fund Admin Edge Function. A request
body contains `as_of` (the week-ending Friday, `YYYY-MM-DD`) and optionally
`save_to_disk: true`. A Friday holiday resolves to that week's last exact
Diamond NAV strike; a separate month-end strike does not make an extra report.
Without the save flag, the default response is the PDF. `response_format: "json"`
returns `pdf_base64`, the position date, filename, and a separate `warnings`
list for the on-screen missing-data dialog. With the save flag, the PDF is saved to
`\\ehp04\workgroups\James Park\EHP Funds\Risk\Reports - Internal` (override
with `SOAR_RISK_REPORTS_DIR`) and the response confirms the filename. Existing
reports are never replaced silently.

The bridge process starts a weekly worker at launch. Starting Monday at 10:00
Toronto time, it checks every five minutes for the preceding week's report
and continues through Friday if generation or saving fails. It does nothing on
weekends. It can run only while the signed-in DataBridge tray process and its
Diamond, PSC, Bloomberg, Supabase, and network-share connections are available.
Missing short-interest snapshot fields use the latest valid Bloomberg
observation on or before the position date, searching up to one year back.
Volume averages use the most recent 20 positive, valid observations within
45 calendar days. Carry-forwards and their dates are disclosed only in the
dialog/log, not in the PDF. No future observations or zero-filled gaps are used.
When no prior observation is available, affected metrics stay blank and
dependent calculations are not computed from partial inputs. Available data is
retained. Warnings are returned to the operator and logged for automatic saves;
they are never printed in the PDF. Invalid report dates, access failures, print
overflow, and save failures still return errors. The next week's worker targets
the new Friday.

To generate a review copy without saving to the official directory:

```powershell
python scripts/run_soar_risk_report.py --date 2026-10-23 --output C:\Temp\soar-review.pdf
```

Use `--save` only after reviewing the source date and output. The generator
does not execute the Excel workbook. Its sources and calculation rules are:

- Fund NAV, Class B (950B) NAV per unit, period performance, and ETF positions:
  Diamond SOAR parent `41010000-7f79-9c86-0bd2-45484608d9e1`.
- Weekly filled trades: PSC account `BNS-SOAR LS`, booked to strategy `SOAR`
  only. Other strategies (including Risk Arbitrage), blank strategy labels,
  cash and CAD/USD spot and forward entries are excluded from the table.
- Realized daily return and one-day 95% historical VaR: PSC daily P&L divided
  by prior NAV plus transfers, using the empirical fifth percentile of a full
  trailing year with at least 240 daily observations. The old manually entered
  VaR is not carried forward.
- ETF beta, 20-day volume, short interest, benchmark prices, and historic ETF
  scenario prices: Bloomberg. As in the original SOAR workbook, short holdings
  are ranked by market days to cover (`SHORT_INT_RATIO`) and market short
  interest as a percentage of float (`SI_PERCENT_EQUITY_FLOAT`, already in
  percentage points). SOAR's own weight is shown separately. For scenarios
  entirely before TLT's July 26, 2002 inception, both endpoints use Bloomberg's
  U.S. Treasury 20+ Year Total Return index (`LT11TRUU Index`) as a proxy.
  Scenario P&L applies each historic ETF or proxy move to
  the current signed portfolio weight; it is an estimate, not a forecast.
- Model-vs-actual chart: the legacy SOAR TXT through 2026-10-16, the
  user-supplied 2026-10-19 through 2026-10-23 bridge CSV, then the production
  `SOAR Fund (Production Backtest)` reference-portfolio schedule. A missing
  current model observation leaves the affected chart blank and is reported in
  the on-screen dialog.

The 2026-10-23 report is the audited handoff for the Class B since-inception
annualized series. Subsequent finalized Diamond valuation-period returns are
chained from it. The original PDF's trade-execution confirmation is retained
as a legacy statement in the layout; generating this report does not itself
verify trade approvals. Report operators remain responsible for that
attestation before distribution.

Diamond can return a later valuation period than the requested Friday or
delay finalizing it. An unfinalized Friday is treated as a holiday only when
Bloomberg's nearby TSX closes confirm the Canadian market was shut that day;
otherwise the Friday NAV-dependent values stay blank with a missing-data warning.
The report uses Friday's exact NAV strike or
the latest exact strike earlier that week when Friday had no strike. When a
Saturday or Sunday is the calendar month-end, Diamond may label a portfolio
requested for Friday with that weekend month-end date. The report accepts that
label only for the immediately preceding Friday and only when every nonzero
position is priced on the Friday NAV date. A Thursday request, another future
portfolio date, or stale position prices leaves the affected position section
blank with a warning. Month-end delays should
be monitored in the bridge log.
