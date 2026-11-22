# Telegram paper trading V1 (opt in)

This is an experimental, paper-only observer. It uses the existing four AMT +
absorption setups without changing strict strategy decisions. Its live profile
is labeled `LIVE_PAPER_RESEARCH / APPROXIMATE_PROFILE / UNVERIFIED_EDGE` because
observed cumulative-volume increments are allocated to packet LTP and gaps stay
unallocated. A generated plan is not an entry, fill, or validated edge.

## Data and decision path

The supported live path is the single unified Dhan collector through local IPC
to `niftyflow-local.service`. The terminal's existing Trade, Event, AMT and
Strategy engines produce a separate research plan. A bounded in-process queue
hands it to the paper worker. The worker verifies dated futures identity and
tick metadata, journals the original plan, evaluates the first later futures
BBO with the existing slippage policy, and evaluates one dated NIFTY CALL or
PUT with the existing option-chain and option Full quote policy. The worker
records a Telegram outbox intent in the same SQLite transaction as the plan
update before any send. Network and SQLite operations are outside market-data
callbacks. No broker order API is used.

Volume gaps and counter decreases do not become assigned volume. Strict/live
AMT and the existing strict strategy retain their previous behavior. The
research engine cannot use replay data. All research alerts say
`PROFILE_INCOMPLETE` and the ₹10,000 option limit is a conservative full-premium
exposure cap against a ₹50,000 reference account, not a validated trade risk.
Options remain blocked when chain, dated metadata, source lineage or a fresh
executable-side quote is unavailable. A later fresh quote can produce one
linked options-ready alert while the structural opportunity remains active.
No option premium SL/TP, automatic fill, exit, or realized P&L is inferred.

The existing 15:15 IST option-plan deadline is retained. Entry quality uses
the first valid futures BBO strictly after the plan and within 2.5 seconds.
The extra deterioration/spread/reward research screens are disabled. The
structural-opportunity key uses session, dated futures ID, direction, setup,
defended reference and a five-point experimental level bucket; breakout plans
also include the acceptance timestamp. This deduplicates alerts, while every
original plan remains in the journal. The worker cannot prove the outcome of
an unobserved quote gap; it marks the opportunity's path uncertain.
An opportunity marked `COMPLETED` or `INVALIDATED` reflects an observed
futures price-path touch, not an option fill or realized trade result.

Telegram sends are at most once per stable futures and options-ready intent.
Timeout or crash during sending is marked `UNCERTAIN`; Telegram cannot provide
exactly-once delivery. Stable opportunity and plan IDs are printed for manual
duplicate recognition. HTTP 429 has at most three attempts. Credentials stay
in the protected terminal environment; the example file has placeholders.

## Dry run and current deployment boundary

From the checked-out source directory with its installed Python dependencies:

```sh
python tools/paper_trading_preflight.py synthetic
python -m pytest -q tests/telegram_paper_test.py tests/replay_trade_quality_test.py
python -m compileall -q backend collectors tools
```

The synthetic command prints separate LONG/CE and SHORT/PE messages, writes a
temporary SQLite journal, records manual prices, verifies restart recovery,
then removes the temporary database. It uses no broker or Telegram network.

As verified on 22 November, Oracle's active units are
`dhan-unified-collector.service` and `niftyflow-local.service`. The installed
terminal serves only 127.0.0.1:8090 with paper research and Telegram alerts
enabled. Telegram TEST delivery was acknowledged. The optional collector chain
and Full flags were activated separately on the unchanged unified collector.
Actual option Full cadence and quote quality remain pending until the next
eligible live session; enabled flags and a synthetic conversion do not certify
market-data readiness.

For the paper-only Oracle activation, the existing unified collector can opt in
with `MANUAL_OPTIONS_IPC_ENABLED=1` and `MANUAL_OPTIONS_FULL_ENABLED=1` while the
terminal retains `NIFTYFLOW_FEED_SOURCE=local`,
`NIFTYFLOW_LIVE_PAPER_RESEARCH=1`, `NIFTYFLOW_PAPER_ALERTS_ENABLED=1`, and
`NIFTYFLOW_PAPER_ENV_LABEL=PAPER`. Chain HTTP receipt time ages IV and Greeks;
only a selected-option Full packet's collector receive time ages bid/ask. The
option subscription has its own generation; futures and spot share the terminal
reset generation; all must retain the same IPC epoch. The collector shortlist is
bounded to 16 option Full subscriptions. One-lot, dated metadata, quote-age,
spread, quantity and full-premium limits remain unchanged. A missing option
quote or IV never prevents the futures-only research alert.

`tools/ops/option_pipeline_validation.py` is a one-shot market-session check.
The Oracle timer runs it at 10:00 IST on 23 November 2026. It reads `/health`,
`/api/manual-options/context`, systemd states and the paper SQLite journal, then
writes a timestamped JSON report under the existing NIFTY report directory. It
queues one durable `OPTION_PIPELINE_READINESS:<date>` notice for the existing
Telegram worker. The notice reports fresh futures, depth, spot, chain, option
Full and IV evidence separately. `INPUTS_PRESENT_ACTUAL_PLAN_PENDING` means
inputs exist; it does not claim a qualifying strategy signal or option fill.
The one-shot timer does not open a Dhan socket or create a trade plan. Disable
the timer with `sudo systemctl disable --now niftyflow-option-validation.timer`.
To roll back option streaming, remove only its systemd collector drop-in and
restart `dhan-unified-collector.service`; retain the terminal release, protected
credentials, market data and paper journal. Restore the saved prior collector
unit/drop-in if the activation fails core-feed checks.
The 23 November trading calendar is checked before activation. The
[NSE F&O holiday circular](https://nsearchives.nseindia.com/content/circulars/FAOP71777.pdf)
lists 24 November, not 23 November, as a holiday, but the
live session still requires the local calendar and fresh feed check.

## Operator sequence after a separately approved deployment

These commands are for the *reviewed installed checkout* after the owner
approves its rollout. They do not replace the running collector or start a
second Dhan socket. Run Python from the installed terminal venv and take
`NIFTY_DATA_ROOT` and `NSE_HOLIDAY_FILE` from the existing protected service
configuration; do not print token or environment contents.

1. Inspect the installed unit and identify its checkout/venv without reading
   secrets:

   ```sh
   systemctl show niftyflow-local.service -p ActiveState -p WorkingDirectory -p ExecStart --no-pager
   systemctl is-active dhan-unified-collector.service niftyflow-local.service
   ```

2. Run the credential-free preflight in that checkout. The observed unit uses
   `.venv-terminal/bin/python`; verify it exists after the approved rollout:

   ```sh
   cd "$(systemctl show -P WorkingDirectory niftyflow-local.service)"
   test -x .venv-terminal/bin/python
   .venv-terminal/bin/python tools/paper_trading_preflight.py synthetic
   ```

   The installed unit currently names `/etc/niftyflow-deploy/terminal.env` as
   its protected terminal configuration and also loads its staged
   `deploy-runtime.env`. In a restricted operator shell after approval, load
   those files without echoing their contents before using the CLI below:

   ```sh
   set +x
   set -a
   . /etc/niftyflow-deploy/terminal.env
   . ./deploy-runtime.env
   set +a
   ```

   The existing collector calendar was found at
   `/home/ubuntu/trading-bot/dhan-pipeline/nse_holidays.json`; verify the
   protected collector setting still points there before the session.

3. In the protected terminal environment, set
   `NIFTYFLOW_LIVE_PAPER_RESEARCH=1`. Set
   `NIFTYFLOW_PAPER_ALERTS_ENABLED=1` only with the intended bot token/chat ID
   under `NIFTYFLOW_PAPER_BOT_TOKEN` and `NIFTYFLOW_PAPER_CHAT_ID`. Keep
   `NIFTYFLOW_PAPER_ENV_LABEL=PAPER`; the optional
   `NIFTYFLOW_PAPER_ALERT_TYPES` list defaults to
   `READINESS,FUTURES,OPTIONS_READY,FEED_OUTAGE,FEED_RECOVERY,EOD,TEST`. Keep
   `NIFTYFLOW_FEED_SOURCE=local`. The default is disabled. After configuration
   review and rollout approval, restart **only** the terminal:

   ```sh
   sudo systemctl restart niftyflow-local.service
   sudo systemctl is-active niftyflow-local.service
   ```

4. During 09:15–15:15 IST, check real readiness using the existing calendar
   and data-root paths from protected configuration. This must return a GO
   result before treating alerts as operational:

   ```sh
   .venv-terminal/bin/python tools/paper_trading_preflight.py runtime \
     --url http://127.0.0.1:8090 \
     --calendar /home/ubuntu/trading-bot/dhan-pipeline/nse_holidays.json \
     --db "$NIFTY_DATA_ROOT/telegram_paper/paper.sqlite3"
   .venv-terminal/bin/python -m backend.telegram_paper \
     --db "$NIFTY_DATA_ROOT/telegram_paper/paper.sqlite3" readiness
   ```

   The runtime check requires fresh futures Full, depth and spot, a ready IPC
   subscriber, the paper worker, Telegram configuration, a writable journal,
   and fresh option-chain/Full quote rows. `GO_FUTURES_ONLY_OPTIONS_BLOCKED`
   identifies the restricted futures-only state. A weekend or holiday returns
   `NO_GO_DATA_NOT_READY`. Before enough completed bars establish an auction
   regime, the system also remains `NO_GO_DATA_NOT_READY`; do not mistake an
   early `UNKNOWN` auction for an eligible signal.

5. A real channel test is **explicit** and should occur only after the channel
   and credentials are verified. Without `--send`, it only prints a dry-run
   message. The real test has a stable `TEST:<date>` outbox ID and contains no
   historical trade:

   ```sh
   .venv-terminal/bin/python -m backend.telegram_paper \
     --db "$NIFTY_DATA_ROOT/telegram_paper/paper.sqlite3" test-notification
   .venv-terminal/bin/python -m backend.telegram_paper \
     --db "$NIFTY_DATA_ROOT/telegram_paper/paper.sqlite3" test-notification --send
   ```

   Rerun the runtime check in step 4 after `--send` reports `DELIVERED`;
   `NO_GO_NOTIFICATION_NOT_READY` is expected until that acknowledgement is
   stored in the journal for the current day.

6. Inspect the local journal summary, record a manual option entry and exit
   with **observed, manually declared** premium and the plan ID from the
   alert, then export the day:

   ```sh
   .venv-terminal/bin/python -m backend.telegram_paper \
     --db "$NIFTY_DATA_ROOT/telegram_paper/paper.sqlite3" summary 2026-11-23
   .venv-terminal/bin/python -m backend.telegram_paper \
     --db "$NIFTY_DATA_ROOT/telegram_paper/paper.sqlite3" entry 'PLAN_ID' --premium 101 --quantity 50
   .venv-terminal/bin/python -m backend.telegram_paper \
     --db "$NIFTY_DATA_ROOT/telegram_paper/paper.sqlite3" exit 'PLAN_ID' --premium 105 --reason MANUAL
   .venv-terminal/bin/python -m backend.telegram_paper \
     --db "$NIFTY_DATA_ROOT/telegram_paper/paper.sqlite3" export 2026-11-23 \
     --output "$NIFTY_DATA_ROOT/telegram_paper/2026-11-23.csv"
   ```

   The journal records declaration-based gross premium P&L only after both
   manual prices are supplied. Costs are unavailable unless a reviewed tariff
   is supplied separately. No automatically observed barrier is a paper fill.
   Use `skip PLAN_ID`, `cancel PLAN_ID`, or `unknown PLAN_ID --notes 'reason'`
   through the same module and `--db` argument to distinguish owner decisions
   and an open paper entry with an unknown outcome.
   At 15:30 IST the worker enqueues a compact end-of-day summary.

7. To disable alerts, set `NIFTYFLOW_PAPER_ALERTS_ENABLED=0` in the protected
   terminal environment and restart only `niftyflow-local.service` after the
   normal configuration review. To disable the paper worker as well, set
   `NIFTYFLOW_LIVE_PAPER_RESEARCH=0` and restart the same terminal. Existing
   journal rows remain intact.

## Automatic option-premium scenarios (source only; deployment pending)

The automatic one-lot CALL/PUT conversion keeps its dated-contract, Full quote,
chain-model, top-quantity, spread, receive-time lineage, and ₹10,000 conservative
full-premium exposure gates. An otherwise valid option entry is recorded as
`PAPER_PLAN_READY`. Its separate `premium_estimate_status` is
`OPTION_PLAN_READY_WITH_ESTIMATES` when current spot, futures, source generation,
and observed IV support pricing, or `OPTION_PLAN_READY_ESTIMATES_UNAVAILABLE`
with exact reasons when scenario inputs are missing. Invalid option quotes remain
`OPTION_CONVERSION_BLOCKED` in the worker. A missing IV is never replaced with a
default, and it never becomes a zero premium level.
Futures and spot share the terminal reset generation and IPC epoch. The option
Full subscription has its own numeric generation; its quote is tied to the
same IPC epoch and must pass the collector's option-generation boundary check.
Those two numeric generation domains are not compared with one another.

The shared `QUOTE_ANCHORED_BS_CHANGE_V1` model anchors liquidation to the
observed option **bid**, adds the Black–Scholes change implied by the original
futures SL/TP level, maps futures movement to spot using the *currently observed*
spot/futures basis, and subtracts the existing two-tick exit slippage. The
planned entry uses the observed ask plus the existing one-tick adverse entry
slippage. The base premium uses unchanged basis and IV. The displayed low/high
are the extrema of ±5 NIFTY-point basis and ±0.03 absolute-IV scenarios. They
are hypotheses, not confidence bounds or guaranteed executable quotes; future
IV and basis may move beyond them.

The primary estimate assumes 15 minutes, explicitly clipped to the remaining
15:15 IST paper deadline or option expiry. Immediate, 5-, 15-, and 30-minute
scenarios are stored separately; impossible horizons say `HORIZON_UNAVAILABLE`.
The dated option is modeled to expire at 15:30 IST on its recorded expiry date;
the earlier paper deadline governs this workflow. Observed IV values above 1
are interpreted as percentages and values at or below 1 as decimals, matching
the existing manual scenario model.
Each SL/TP estimate retains its base and stressed premiums, timestamped source
inputs, model version, and holding assumption in the original durable
`option_json`. The modeled stop-path loss uses the stressed-low SL liquidation;
conservative TP reward uses the stressed-low TP liquidation. A zero stop-path
loss makes modeled R:R unavailable. Full-premium exposure remains a separate
conservative sizing limit. Net R is unavailable unless a dated reviewed options
cost policy was loaded. TP2 is informational: the one-lot baseline still exits
fully at TP1.

If a first valid option quote lacks IV, its entry-premium plan remains frozen.
A later quote with sufficient model evidence can add one linked
`OPTIONS_READY` update while the opportunity is active. The later estimate
stores that first option quote plan as `initial_option_plan` and carries its own
calculation timestamp; it does not retroactively claim the estimate existed at
the first notification. Manual paper P&L still uses only owner-declared entry
and exit premiums. Telegram trade alerts remain disabled in the installed
Oracle revision until a separately approved deployment of this newer code.

## Replay timing

The optional replay quality sidecar is `all_136_plan_quality_decisions_v1_1.csv`.
Its entry-quality decision becomes visible only at the first later futures
quote time, or after the 2.5-second no-quote deadline. It exposes no outcome,
fill or retrospective R fields through the as-of API. Existing V1.13 replay
caches and frozen original plans are unchanged. The legacy audit CSV is kept
separately. Historical replay never passes the live-paper journal guard and
cannot generate retroactive Telegram alerts.

## Synthetic message examples (never sent)

```
NIFTYFLOW PAPER PLAN - NOT ENTERED - LONG
LIVE_PAPER_RESEARCH / APPROXIMATE_PROFILE / UNVERIFIED_EDGE
Setup VALUE_EDGE_REJECTION; BALANCED; SELL absorption at VAL 22400
Futures synthetic dated contract: Entry 22410; SL 22399; TP1 22450; TP2 22500
First later futures ask with adverse slippage: 22410.3; spread 0.4; revised R:R 3.43
CALL synthetic dated contract, strike 22400, 1 lot of 50
Option bid/ask 100/100.5; planned premium 100.55; full exposure ₹5027.50
PAPER ONLY - NO BROKER ORDER PLACED

NIFTYFLOW PAPER PLAN - NOT ENTERED - SHORT
LIVE_PAPER_RESEARCH / APPROXIMATE_PROFILE / UNVERIFIED_EDGE
Setup VALUE_EDGE_REJECTION; BALANCED; BUY absorption at VAH 22500
Futures synthetic dated contract: Entry 22490; SL 22501; TP1 22450; TP2 22400
First later futures bid with adverse slippage: 22489.7; spread 0.4; revised R:R 3.43
PUT synthetic dated contract, strike 22500, 1 lot of 50
Option bid/ask 100/100.5; planned premium 100.55; full exposure ₹5027.50
PAPER ONLY - NO BROKER ORDER PLACED

FUTURES PAPER SETUP DETECTED - OPTIONS NOT READY
LONG futures Entry 22410; SL 22399; TP1 22450
CALL OPTION_CONVERSION_BLOCKED: OPTION_CHAIN_UNAVAILABLE_AT_SIGNAL_TIME
PAPER ONLY - NO BROKER ORDER PLACED

NIFTYFLOW PAPER EOD - 2026-11-23
Opportunities 1; alerts 1; options ready 1; blocked 0
Manual entries 1; closed 1; skipped 0; cancelled 0; unknown/open 0
Declared gross paper P&L (manual premium 101 to 105, quantity 50): ₹200
Costs unavailable. PAPER ONLY - NO BROKER ORDER PLACED
```

The numerical examples are deterministic fixtures, not exchange observations
or recorded paper fills. The EOD P&L exists only because the fixture explicitly
declared both manual option premiums.
