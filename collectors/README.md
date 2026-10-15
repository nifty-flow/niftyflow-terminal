# NIFTYFlow collectors

The feature branch now includes an **opt-in candidate implementation**, not an
approved production replacement. `UNIFIED_EQUITIES_ENABLED=1` extends the existing
market socket; `UNIFIED_IPC_ENABLED=1` publishes local events. Both default off.
SDK 2.2.0 client contracts match the supplied production manifest and are tested
with mocked sockets. Preserve absolute data/config/lock paths when running from
a new checkout. Never import collector modules during offline checks because
their baseline module initialization loads environment configuration.

Use [candidate deployment](../docs/UNIFIED_MARKET_DATA_DEPLOYMENT.md),
[rollback](../docs/UNIFIED_MARKET_DATA_ROLLBACK.md),
[protocol](../docs/UNIFIED_MARKET_DATA_PROTOCOL.md), and
[verification](../docs/UNIFIED_MARKET_DATA_VERIFICATION.md).
The original standalone constituents collector remains unchanged for rollback.

This directory contains development baselines for the proposed **unified Dhan market-data infrastructure**. The scripts are not yet an approved replacement for the currently running VPS collector.

## Baseline scripts

- `dhan_depth_collector.py` — canonical production baseline. Handles PIN/TOTP authentication and token recovery; NIFTY futures 200-level depth; futures Full and spot Ticker on a combined market-feed socket; option-chain REST; Parquet files; depth integrity; Telegram health alerts; session scheduling; and single-instance protection.
- `dhan_nifty_constituents_collector.py` — reference implementation for resolving 50 NSE equity security IDs, collecting Quote packets, preserving previous-close values and storing constituency Parquet files. Currently uses a manually configured token and independent socket.

Keep original scripts unchanged in the baseline commit, then implement on a feature branch. Never modify the running service or its source as part of local development.

## Required end state

The main collector owns **two** upstream data sockets, if supported by the installed Dhan SDK: one 200-level depth socket and one combined futures Full + spot Ticker + 50 equity Quote socket. Option-chain REST stays separate. Local IPC publishes normalized events to NIFTYFlow without opening additional Dhan connections. Parquet writing must continue independently if NIFTYFlow is offline.

Preserve exact fields, types and directory layout of current depth/futures/spot/options/constituents datasets. Do not modify signal logic, replay semantics, DOM interpretation, or any actual brokerage execution.

## Credentials and file hygiene

Never commit `.env`, `.env.constituents`, access tokens, Dhan PIN, TOTP secret, Telegram tokens or generated market data. Use placeholder-only `.env.example` files; review staged changes for secrets before push. The primary collector remains the sole authentication owner following cutover.

## References

Read `../AGENTS.md`, `../docs/NIFTYFlow_Master_Roadmap_and_Architecture.md` and `../docs/UNIFIED_MARKET_DATA_DESIGN.md` before editing. Complete offline regression and controlled market-session validation before changing systemd service ownership. Keep a documented rollback path.
