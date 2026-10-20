# Repository layout

Application version: see root `VERSION`. Use [CURRENT_STATUS](CURRENT_STATUS.md) for the dated implementation/installation checkpoint and [GitHub Issues](https://github.com/hashimm10/niftyflow-terminal/issues) for the assigned task. Folder locations do not establish deployment or research readiness.

| Folder | Contents |
|---|---|
| backend/ | Live and replay application and analytical engines |
| frontend/ | Browser assets |
| collectors/ | Unified acquisition, normalization, local IPC and writers |
| tools/ops/ | Existing deployment controller, packaging and Linux acceptance |
| deploy/unified/ | Unified role unit/configuration examples (not live settings) |
| tests/ | Python regression/smoke checks and JavaScript chart checks |
| tools/research/ | Phase 9 inventory/validation and Phase 2.1 comparison |
| tools/replay/ | Replay entrypoints and cache reports/probes |
| tools/benchmarks/ | Synthetic timing and historical replay profiling |
| docs/phases/phaseN/ | Phase guides, manifests, and phase release notes |
| docs/releases/ | Earlier version release notes |

`AGENTS.md`, `README.md`, `VERSION`, requirements files and launchers remain at root. The root single-service systemd example is legacy; unified examples are under `deploy/unified/`. The [master architecture](NIFTYFlow_Master_Roadmap_and_Architecture.md) remains the design reference.

## Commands

Choose checks relevant to the assigned Issue; the examples below are a menu, not a first-session checklist. Use an isolated environment appropriate to the component; unified runtime/deployment dependencies are pinned in `requirements-unified-dev.txt` and `requirements-unified.lock`. Run Python tools and standalone tests as modules from the repository root. Root-level Python entrypoints have moved; replace old commands with the module equivalents below. Arguments and research output locations are unchanged. Project-relative cache and comparison paths remain anchored to the repository root.

~~~sh
python -m pytest -q
python -m tests.phase9_tests
python -m tools.research.phase9_inventory --help
python -m tools.research.phase9_validate --help
python -m tools.replay.replay_engine_v1 --help
python -m tools.replay.replay_ui_prepare --help
python -m tools.replay.phase10_4_3_cache_probe --help
python -m compileall -q backend tests tools
node tests/phase10_4_3_chart_test.js
~~~

The run_replay.sh launcher invokes the relocated replay module. Run other JavaScript checks with node tests/<filename>.js. Historical phase documents retain their release-time scope; references and commands were adjusted to the new locations.

## Data and runtime artifacts

Historical Parquet files stay outside this repository. Supply --data-root explicitly for research or use the existing NIFTY_DATA_ROOT setting for replay preparation. Do not copy broker credentials, datasets, SQLite caches, or research outputs into source control. Put new generated research reports under reports/generated/ or another ignored output directory.

Historical workstation reference (not reverified): `D:/Projects/Trading/truedata/data/dhan/nifty`; October 9, 12, 13 and 14 recordings were listed for qualification. Supply the actual available data root explicitly. No recording is certified research-quality merely by its date or file presence.

## Deployment

See [Oracle VPS deployment](DEPLOYMENT.md) for the committed-source deploy.sh workflow, pinned dependencies, dry run, protected runtime data, and rollback.
