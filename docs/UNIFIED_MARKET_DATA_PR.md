> Current hardening acceptance: [UNIFIED_HARDENING_ACCEPTANCE.md](UNIFIED_HARDENING_ACCEPTANCE.md). Its regression matrix, isolated workflow, rollback and NO-GO gates supersede conflicting statements below. Earlier test counts and AMT/Linux limitations below describe the pre-hardening candidate, not current verification.

# Draft PR: Unify Dhan acquisition with versioned local terminal distribution

Overlapping Dhan market-data consumers can contend for connections and rate
limits. This candidate adds opt-in 50-equity Quote subscriptions to the existing
Futures Full/Spot Ticker socket and distributes normalized observations locally
so the terminal can run without SDK imports, credentials or broker sockets.
The original depth socket and option REST collector remain the acquisition owner.

Production SDK 2.2.0 source hashes/signatures match the supplied manifest. Actual
SDK mocked-socket tests establish client encoding/dispatch; live Dhan acceptance
is still unverified. Bounded IPC fan-out detects loss, disconnects slow consumers,
and requires fresh paired book/futures/spot bootstrap before engine ingestion.
Analytical engine files and replay rules are unchanged. Baseline synthetic Parquet
goldens protect schemas, paths, values and immutable parts.

Validation: 180 Python tests passed, one real Unix-socket integration skipped on
this Windows build; explicit smoke test, seven JS scripts, compilation and
dependency checks passed. See [verification](UNIFIED_MARKET_DATA_VERIFICATION.md)
for commands, benchmark scope, change manifest and limitations.

Review the new candidate lock, config/systemd templates and
[deployment](UNIFIED_MARKET_DATA_DEPLOYMENT.md)/[rollback](UNIFIED_MARKET_DATA_ROLLBACK.md)
procedures. Both collector flags default off; local mode is explicit and has no
direct broker fallback. Preserve original absolute data/config/lock paths.

Do not merge/deploy as production-ready: require Linux socket/permission tests,
operator rollback rehearsal, explicit approved live smoke test and a full next
market session with exactly two upstream sockets and complete stream coverage.
No production services, credentials, data or broker orders were accessed.
