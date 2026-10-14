"""Isolated synthetic replay hot-path timing and eager/fast archive parity.

No Dhan network, no Parquet data and no production-cache writes.
Full real-data benchmark: phase10_4_1_profile.py (separate benchmark directory).
"""
from __future__ import annotations

import argparse
import json
import statistics
import time
from pathlib import Path

from backend.replay_engine import ReplayEngineV1
from phase10_4_2_test import replay_records


def run(count: int, iterations: int) -> dict:
    rows = replay_records(count)
    elapsed: dict[str, list[float]] = {"eager":[], "deferred":[]}
    signatures: dict[str, dict] = {}
    for repeat in range(iterations):
        for name,fast in (("eager",False),("deferred",True)) if repeat%2==0 else (("deferred",True),("eager",False)):
            engine=ReplayEngineV1(retain_zone_update_records=False,fast_zone_archive=fast,profile_stages=True)
            start=time.perf_counter()
            result=engine.run(iter(rows))
            elapsed[name].append(time.perf_counter()-start)
            sig={"stats":result["stats"],"events":result["events"],
                 "liquidity_zone_engine":result["liquidity_zone_engine"],
                 "major_liquidity_engine":result["major_liquidity_engine"],
                 "zones":result["zones"],"zone_archive":engine.zone_archive}
            if name in signatures and signatures[name]!=sig:
                raise AssertionError(f"Nondeterministic results: {name}")
            signatures[name]=sig
    if signatures["eager"]!=signatures["deferred"]:
        raise AssertionError("Eager/deferred archive changed replay results")
    med={k:round(statistics.median(v),3) for k,v in elapsed.items()}
    return {"synthetic_depth_books":count,"repeats":iterations,
            "eager_seconds":elapsed["eager"],"deferred_seconds":elapsed["deferred"],
            "median_seconds":med,
            "speedup_ratio":round(statistics.median(elapsed["eager"])/max(.00001,statistics.median(elapsed["deferred"])),3),
            "parity":"PASS", "zone_count":len(signatures["eager"]["zone_archive"]),
            "note":"Synthetic replay-only measurement; does not predict real-data end-to-end speed."}


def main():
    ap=argparse.ArgumentParser()
    ap.add_argument("--records",type=int,default=300)
    ap.add_argument("--iterations",type=int,default=3)
    ap.add_argument("--json",type=Path)
    ns=ap.parse_args()
    if not 10 <= ns.records <= 10000 or not 1 <= ns.iterations <= 30:
        ap.error('records must be 10..10000, iterations 1..30')
    data=run(ns.records,ns.iterations)
    print(json.dumps(data,indent=2,default=str))
    if ns.json:
        ns.json.parent.mkdir(parents=True,exist_ok=True)
        ns.json.write_text(json.dumps(data,indent=2,default=str)+"\n",encoding='utf-8')


if __name__=='__main__': main()
