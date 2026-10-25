# Absorption Reclaim Offline Feasibility V1

24 October 2026. Refs Issue #8; source-quality dependency Issue #5.

## Result and scope

**The fixed pilot is now measured:** 69 observed absorption emissions, 56 inside
admission, one LONG episode, zero excursions and zero confirmations. The episode
was cancelled and source-excluded; no historical Entry/SL/TP geometry was generated.
See [measured pilot and current validation](ABSORPTION_RECLAIM_PILOT_2026-09-29.md).
The environment blocks and NOT MEASURED results below record earlier attempts,
superseded by that continuation. No edge, fills or profitability is established.

Only the standalone observer, its tests and this report are proposed. No
production Event/Feature/AMT/Execution/Major/Setup/Signal/PaperPlan behavior,
configuration, API, schema, cache or deployment changes are made.

## Frozen research rules

- SELL absorption within five points of developing VAL becomes a LONG episode;
  BUY absorption near developing VAH becomes a SHORT episode. Freeze the latest
  causal boundary at actual finalized availability A. Require complete event
  evidence, fresh open-anchored AMT and source/quote safety.
- Latest fresh futures price already available at A, or a subsequent observed
  price, must be strictly beyond the frozen boundary against the proposed side.
  Preserve its original quote order and the order it became episode evidence.
- The **first completed close after that excursion** is decisive. LONG requires
  close above frozen VAL; SHORT requires close below frozen VAH. A failing close
  rejects permanently. Do not search subsequent bars for a better close.
- Record nominal bar end B and actual publication C: A < B <= C, excursion before
  B, C <= A+120s. Process a just-ended bar before considering the boundary-opening
  quote as a new excursion. A same-callback newly emitted event cannot use that
  already-ended bar. No unfinished or missing bars may bridge confirmation.
- One pending episode per side/session. Eligible same-side events link to the
  earliest episode without changing boundary or expiry. Opposite sides remain
  distinct; connected overlapping 120s response windows share a cluster ID.
- Source/identity failure cancels; an observed depth/futures freshness gap also
  prevents new arming for the following 32s evidence lookback. Missing terminal
  confirmation is explicit. All observed absorption emissions, including those
  outside admission, are retained. End-of-stream cleanup emissions are counted
  separately and cannot become decision-time evidence.
- Major proximity and classified-flow direction are supporting/contradicting
  annotations. Incomplete/stale/malformed major context is UNKNOWN, never absence.
  Production Setup/Signal snapshots are copied at A and termination; confirmation
  copies all available original checks/reasons. No engine is reevaluated or gated.

## Research geometry and qualification

At C use ask for LONG/bid for SHORT. Structural SL is the minimum low/maximum high
of completed bars from the A-containing bar through confirmation, buffered by
0.10 analytical points. It is not a pre-A invalidation rule. With documented tick
q, round entry adversely and stop outward. Reject nonpositive risk; there is no
V1 risk cap or new R:R eligibility cutoff.

Use causal developing VAL/VPOC/VAH, available IB, and known opposing major near
edges. Retain provenance; round toward entry, front-run one q, deduplicate and
select the nearest two. Too-close objectives cannot qualify a farther-target
plan. Missing major lists explicitly make the objective pool incomplete. Prior
session levels are omitted because this observer does not supply independent
contract attribution. Missing q leaves unrounded references/candidate objectives;
no default exchange tick or lot is invented.

An explicit tick plus reference is ASSUMPTION_QUALIFIED only with sufficient
objectives and a complete current-session pool. CONTRACT_QUALIFIED_RESEARCH_GEOMETRY
requires an original same-time, same-side, same-instrument PROVISIONAL_PLAN from
the unchanged integration. Its existing verified-contract tick may be reused;
the detached episode prices remain research geometry, never a PaperPlan. No
PAPER_SIGNAL, VERIFIED metadata, fills, fees or position lifecycle are fabricated.

Retrospective common_union masks qualify the 32s lookback (or earlier start of the
A-containing bar) through termination/outcome. They never affect causal episode
selection. Local source QUALIFIED is distinct from cumulative AMT certification,
which remains UNKNOWN without independent evidence. Fully qualified opportunity
counts therefore remain zero by construction in this version; qualified-hours
frequency is unavailable, rather than calculated from uncertified exposure.

At 30s and 120s after C, retain first actual endpoint (at most 10s late), signed LTP
displacement, observed MFE/MAE and gross-risk normalization. Excursions stop at the
nominal horizon, not a late endpoint. Missing/invalid intervals are censored.
Observed stop/target touches retain original order and are not fills; unobserved
crossings remain unknown. Outcomes never modify frozen opportunities.

V1 differs: it evaluates its current developing boundary, two-bar pattern and all
production liquidity/flow/risk/duplicate/cooldown gates. This hypothesis freezes
A's boundary, requires an A-or-later excursion, uses a decisive first close and
120s expiry, and measures production agreement independently.

## Earlier fixed pilot attempt (historical, superseded)

Fixed date 2026-09-29; replay from 09:15; admit [09:20,10:00); confirmations through
10:02; retain quotes through 10:04. No alternative dates/windows were selected.

The runner accepted the retained full-day source-quality report and matched the
selected replay file size/mtime inventory to its retained manifest. It then
failed at the existing replay reader's initial dependency import:
`backend.replay_engine.ParquetUnavailable: Replay requires pandas + pyarrow`.
Available Python is 3.13.7; installed NumPy/PyArrow extensions target CPython 3.14.
The normal 3.14 executable and WSL are inaccessible. Attempted package installation
failed with WinError 10013 (network access forbidden). No data repair, replay
substitution, input masking or cache rebuild was performed.

| Funnel / measurements | Pilot result |
|---|---|
| Absorption events / located episodes / excursions | NOT MEASURED |
| Confirmations / rejected episodes / source qualification | NOT MEASURED |
| Research geometry / unchanged V1 disagreement | NOT MEASURED |
| Post-confirmation responses / MFE / MAE | NOT MEASURED |

The partial attempt manifest remains private at
`reports/generated/absorption-reclaim-v1-20260929/manifest.json`; never overwrite it.
A later run must use a fresh output directory. Raw/source paths and research rows
are not committed.

Reproduction after restoring a compatible environment:

```powershell
python -m tools.research.absorption_reclaim --data-root <existing-nifty-root> --quality-report reports/generated/issue8-exhaustion-census-20261023/census-final/2026-09-29/quality-policy.json --quality-manifest reports/generated/issue8-exhaustion-census-20261023/census-final/2026-09-29/manifest.json --output-dir reports/generated/absorption-reclaim-v1-20260929-retry1
```

No tick assumption is supplied by default. Preserve the existing source archives,
quality reports and partial attempt. No full-day rerun is needed.

## Earlier validation (before Python 3.14 access was restored)

Python checks used the accessible `C:/Program Files/pgAdmin 4/python/python.exe`
(3.13.7), adding `.` and `.venv-unified/Lib/site-packages` to sys.path to reuse pure
pytest/tzdata packages. No installed environment was modified.

```python
import sys, runpy
sys.path[:0] = ['.', '.venv-unified/Lib/site-packages']
sys.argv = ['pytest', '-q', '-p', 'no:cacheprovider',
    '--basetemp=tmp/absorption-pytest-20261024-3',
    'tests/absorption_reclaim_test.py', 'tests/event_availability_test.py',
    'tests/phase5_execution_context_test.py', 'tests/phase7_setup_engine_test.py',
    'tests/phase8_signal_engine_test.py', 'tests/paper_plan_test.py',
    'tests/exhaustion_reversal_test.py']
runpy.run_module('pytest', run_name='__main__')
```

**172 passed, 2 subtests passed in 0.63s** (26 new observer tests). An earlier run
had one fixture setup error from an inaccessible default pytest temp directory;
the successful run used a fresh workspace temp directory as shown.

Backend compileall and observer compilation passed using that interpreter.
All nine existing `tests/*test.js` suites passed with Node. Full Python suite and
historical receive-order/Parquet suites were not run in the incompatible runtime.
The real synthetic ReplayEngine adapter parity test confirms identical unchanged
Setup/Signal health and Feature snapshots with and without the observer.

## Next action

Review the measured pilot and its source-quality exclusions in a Draft PR.
Further sessions, threshold changes and production integration require separate
scope. Keep the change Draft until review. No merge/deploy.

## Runtime unblock diagnosis — 24 October 2026 follow-up

Before further changes, independent byte-for-byte copies of the original patch
and all three proposed files were created under
`backups/absorption-reclaim-20261024-180324/`; all four SHA-256 comparisons passed.
The original `tmp/absorption-reclaim-v1.patch` remains unchanged.

The machine Python launcher (`py -0p`) and machine registry both identify one
registered Python 3.14 installation:
`C:/Users/OMEN/AppData/Local/Programs/Python/Python314/python.exe`.
`.venv-unified/pyvenv.cfg` binds that exact base installation; its accessible
launcher reports file version 3.14.8. NumPy 2.5.3, pandas 2.3.3 and PyArrow 22.0.0
all have `cp314-cp314-win_amd64` wheel tags. Thus no ABI mismatch was demonstrated
inside the intended environment, although its imports cannot be executed here.

The current process identity is `LAPTOP-9O98ODTQ/CodexSandboxOffline`. `Get-Item`
and `Get-Acl` for the base executable return `UnauthorizedAccessException:
Access is denied`. Starting `.venv-unified/Scripts/python.exe` reproduces:
`did not find executable at ...Python314/python.exe: Access is denied`.
The launcher can be accessed; its base interpreter cannot. This is an access
boundary, not evidence that Python is absent or that dependencies need replacing.
The specific denying interpreter ACL entry cannot be identified because reading
that ACL is itself denied. Alternative standard system-wide Python314 locations
were absent; no other registered 3.14 executable was found.

The accessible pgAdmin interpreter is CPython 3.13.7. Its extension suffixes are
`.cp313-win_amd64.pyd` and `.pyd`; importing the existing cp314 NumPy extensions
reproduces an ImportError. It cannot execute this historical replay. No Python
installation, virtual environment, dependency or ACL was changed in this task.

GitHub main remains `c88666d6220e1bb602d67902d0f4404e0b97f5ea`; local HEAD remains
`9d876152fea11489f968b1a1a8620f639402312f`. `.git` has explicit write-deny ACL entries
in this sandbox. Connector publishing previously required approval while this
session policy is `never`; blocked branch/push actions were not retried.

The prerequisite for a compatible pilot/test run remains access to the existing
3.14 environment from the normal repository-owner session or an approved runtime
configuration. Do not reinstall dependencies as the first remedy. The pilot was
not rerun with a known incompatible interpreter, and its funnel remains
**NOT MEASURED**. Earlier blocked artifacts remain preserved.

Follow-up verification reran the same seven focused files with the accessible
3.13 interpreter and pure pytest/tzdata path: **172 passed, 2 subtests passed in
0.59s**; backend compileall passed. Its fresh pytest base directory was
`tmp/absorption-runtime-check-20261024-1807`. These are not compatible-environment
Parquet tests; those remain blocked. Observer and test file hashes still match
the independent backup. Manual owner-session commands were syntax-checked only,
not executed by the agent.
