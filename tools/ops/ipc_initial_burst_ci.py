"""One fixed CI diagnostic matrix. Not an acceptance replacement or retry loop."""
import hashlib
import json
import os
from pathlib import Path
import platform
import subprocess
import sys
import time

ROOT = Path(__file__).resolve().parents[2]
OUT = ROOT / 'diagnostic-results'
BASE = '6a40fc3e5382a08d62a422e44bdba7a91863cec9'
MATRIX = [('01-baseline', 'baseline'), ('02-trace', 'trace'),
          ('03-baseline', 'baseline'), ('04-trace', 'trace')]
FILES = ['collectors/local_ipc.py', 'backend/local_adapter.py',
         'tools/ops/unified_ipc_load_verify.py', 'tests/depth_callback_test.py',
         'tests/unified_reliability_test.py', 'requirements-unified.lock',
         'requirements-unified-dev.txt', 'tools/ops/ipc_initial_burst_diagnostic.py',
         'tests/ipc_initial_burst_diagnostic_test.py', 'tools/ops/ipc_initial_burst_ci.py',
         '.github/workflows/unified-offline.yml']


def digest(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


def main():
    OUT.mkdir(exist_ok=False)
    plan = dict(base=BASE, head=subprocess.check_output(['git','rev-parse','HEAD'],text=True).strip(),
                utc_ns=time.time_ns(), python=sys.version, platform=platform.platform(),
                affinity=sorted(os.sched_getaffinity(0)), matrix=MATRIX, retries=0,
                hashes={f:digest(ROOT/f) for f in FILES},
                environment={k:os.environ.get(k) for k in ['ImageOS','ImageVersion','RUNNER_OS','RUNNER_ARCH','GITHUB_RUN_ID','GITHUB_RUN_ATTEMPT']})
    (OUT/'PLAN.json').write_text(json.dumps(plan,indent=2)+'\n')
    results=[]
    try:
        for name,mode in MATRIX:
            command=[sys.executable,str(ROOT/'tools/ops/ipc_initial_burst_diagnostic.py'),
                     '--mode',mode,'--output',str(OUT/name)]
            try:
                run=subprocess.run(command,cwd=ROOT,capture_output=True,text=True,timeout=90)
                (OUT/(name+'.log')).write_text(run.stdout+run.stderr)
                result=json.loads((OUT/name/'result.json').read_text()) if (OUT/name/'result.json').exists() else {'status':'HARNESS_FAILURE'}
                status=result['status'] if run.returncode==0 else 'HARNESS_FAILURE'
            except subprocess.TimeoutExpired as exc:
                (OUT/(name+'.log')).write_text('TIMEOUT; no retry\n'+str(exc))
                status='TIMEOUT'
            results.append(dict(name=name,status=status,command=command))
            print(json.dumps(results[-1]),flush=True)
        assert all(digest(ROOT/f)==h for f,h in plan['hashes'].items()), 'Source changed during matrix'
    finally:
        (OUT/'MATRIX.json').write_text(json.dumps(results,indent=2)+'\n')
        hashes={str(p.relative_to(OUT)):digest(p) for p in sorted(OUT.rglob('*')) if p.is_file()}
        (OUT/'SHA256.json').write_text(json.dumps(hashes,indent=2)+'\n')
    assert len(results)==4 and all(r['status']=='PASS' for r in results), 'Diagnostic failure preserved; no retry'


if __name__=='__main__':
    main()
