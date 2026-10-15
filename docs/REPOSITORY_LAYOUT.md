# Repository layout

Application version: see root VERSION. This reorganization changes development paths only; analytical engines, thresholds, API schemas, and replay cache formats are unchanged.

| Folder | Contents |
|---|---|
| backend/ | Live and replay application and analytical engines |
| frontend/ | Browser assets |
| tests/ | Python regression/smoke checks and JavaScript chart checks |
| tools/research/ | Phase 9 inventory/validation and Phase 2.1 comparison |
| tools/replay/ | Replay entrypoints and cache reports/probes |
| tools/benchmarks/ | Synthetic timing and historical replay profiling |
| docs/phases/phaseN/ | Phase guides, manifests, and phase release notes |
| docs/releases/ | Earlier version release notes |

AGENTS.md, README.md, VERSION, requirements files, launchers, and the systemd example remain at root. The master architecture retains its existing docs path.

## Commands

Run Python tools and standalone tests as modules from the repository root. Root-level Python entrypoints have moved; replace old commands with the module equivalents below. Arguments and research output locations are unchanged. Project-relative cache and comparison paths remain anchored to the repository root.

~~~sh
python -m pip install -r requirements-dev.txt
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

Local archive reference: D:/Projects/Trading/truedata/data/dhan/nifty. New October 9, 12, 13, and 14 recordings must be inventoried and certified before strategy conclusions.

## Deployment

See [Oracle VPS deployment](DEPLOYMENT.md) for the committed-source deploy.sh workflow, pinned dependencies, dry run, protected runtime data, and rollback.
