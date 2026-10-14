# Repository organization — 15 October 2026

Source baseline: v0.15.4.3. No application release version change.

Moved 90 root files: 30 regression/smoke checks to tests/, nine offline tools to tools/research/, tools/replay/, and tools/benchmarks/, and 51 documents to docs/phases/phaseN/ and docs/releases/.

Updated Python package imports, JavaScript frontend imports, project-root resolution, run_replay.sh, and documentation commands. Invoke Python tools with python -m from the repository root. Historical release scope and reported results are unchanged.

Added pytest discovery, requirements-dev.txt, a repository layout guide, current README navigation, and ignore rules for default research outputs. No analytical-engine, threshold, API-schema, or cache-format changes. Root Python script paths are replaced by package module commands; see ../REPOSITORY_LAYOUT.md.

## Verification

- python -m pytest -q: 145 passed in 4.65s.
- python -m tests.smoke_test: PASS; offline normalization and engine integration only.
- python -m compileall -q backend tests tools: exit 0, no output.
- Six JavaScript commands: node tests/phase10_analyst_ui_test.js; node tests/phase10_1_chart_test.js; node tests/phase10_2_chart_test.js; node tests/phase10_3_chart_test.js; node tests/phase10_3_1_chart_test.js; node tests/phase10_4_3_chart_test.js. All PASS.
- All nine relocated tools invoked with --help: PASS.
- git diff --check: no whitespace errors.

Commands used the .venv/Scripts/python.exe interpreter. bash -n run_replay.sh also passed.

Verification used Windows, Python 3.14.8, and an ignored local virtual environment. Historical replay/performance studies are separate from this refactor.
