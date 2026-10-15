"""Synthetic master benchmark; no instrument downloads, credentials or archives."""
import ast
import json
import platform
import subprocess
import time
import pandas as pd
from collectors.unified_market import SYMBOLS, resolve_equities


def master(derivatives):
    cash=min(derivatives//10,5000)
    symbols=['DERIVATIVE']*derivatives+['OTHER'+str(i) for i in range(cash)]+SYMBOLS
    return pd.DataFrame(dict(SECURITY_ID=range(1,len(symbols)+1),EXCH_ID=['NSE']*len(symbols),
        SEGMENT=['D']*derivatives+['E']*(cash+50),SERIES=['']*derivatives+['EQ']*(cash+50),TRADING_SYMBOL=symbols))


def main():
    baseline_source=subprocess.check_output(['git','show','e734806:collectors/unified_market.py']).decode('utf-8')
    node=next(n for n in ast.parse(baseline_source).body if isinstance(n,ast.FunctionDef) and n.name=='resolve_equities')
    namespace={'SYMBOLS':SYMBOLS}
    exec(compile(ast.Module(body=[node],type_ignores=[]),'<trusted baseline resolver>','exec'),namespace)
    small=master(5000); large=master(200000)
    measurements={}
    for name,fn,data in (('baseline_e734806',namespace['resolve_equities'],small),('optimized_same_window',resolve_equities,small),
                         ('optimized_large_master',resolve_equities,large)):
        started=time.perf_counter(); mapping=fn(data); elapsed=time.perf_counter()-started
        measurements[name]={'rows':len(data),'seconds':elapsed,'resolved':len(mapping)}
        if name=='baseline_e734806': expected=mapping
        elif name=='optimized_same_window': assert mapping == expected
    print(json.dumps(dict(platform=platform.platform(),processor=platform.processor(),python=platform.python_version(),
                          pandas=pd.__version__,measurements=measurements,scope='Synthetic instrument master; no network or market data'),indent=2))


if __name__ == '__main__': main()
