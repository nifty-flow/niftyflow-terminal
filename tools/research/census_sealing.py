"""Report-only sealed metadata validator and atomic JSON publication."""
import json, os, tempfile

KEYS=set('result earliest attempts source_records ledger_evidence summary admission_counts response_magnitudes census creation_order stages stage_ids id epoch identity generations start_ns birth_ns end_ns side direction decision qualification reasons tests second_order confirmation_ns confirmation_order dependence_cluster responses status reason observed_ns ns kind ordinal reference source_generation checks admission backing row masks contract locations path start stop sha256 receipt boundary generation segment valid at_ns attempt_count decisions qualifications response_availability exclusions evidence_exclusions qualified_evidence_windows input_counts zone_births persistence_and_books strong_eligible two_tests observed_confirmed observed_failed qualified_120 cross_stream_ties error completed identity original_order source_admission_loss depth_integrity freshness gap_recovery state_lineage delivery_continuity'.split())
COUNTERS={'admission_counts','decisions','qualifications','exclusions','evidence_exclusions'}
FORBIDDEN=set('price ltp open high low close payload bar boundary_price reference_price signed_change mfe mae return returns pnl profit magnitude response_magnitude path_min path_max'.split())

def validate(value):
 def walk(x,path=()):
  if path==('census','input_counts'):
   if not isinstance(x,dict) or not set(x)<= {'bid','ask','price'}:raise ValueError('INPUT_COUNT_SCHEMA')
   if any(type(v) is not int or v<0 for v in x.values()):raise ValueError('INPUT_COUNT_TYPE')
   return
  if isinstance(x,dict):
   counter=bool(path) and (path[-1] in COUNTERS or len(path)>=2 and path[-2]=='response_availability')
   for k,v in x.items():
    if k.lower() in FORBIDDEN:raise ValueError('PROHIBITED_FIELD')
    if counter:
     if type(v) is not int or v<0:raise ValueError('COUNTER_TYPE')
    elif k not in KEYS and not (k in ('30','120','300') and path and path[-1] in ('responses','response_availability')):raise ValueError('UNKNOWN_FIELD')
    walk(v,path+(k,))
  elif isinstance(x,list):
   for i,v in enumerate(x):walk(v,path+(i,))
  elif type(x) not in (str,int,bool,type(None)):raise ValueError('UNAPPROVED_VALUE_TYPE')
 walk(value)
 json.dumps(value,allow_nan=False)

def atomic_dump(path,value):
 if path.exists():raise FileExistsError(path)
 data=(json.dumps(value,indent=2,allow_nan=False)+'\n').encode()
 fd,tmp=tempfile.mkstemp(prefix=path.name+'.',suffix='.tmp',dir=path.parent)
 try:
  with os.fdopen(fd,'wb') as f:f.write(data);f.flush();os.fsync(f.fileno())
  os.rename(tmp,path) # Windows refuses overwrite; destination is new.
 finally:
  if os.path.exists(tmp):os.unlink(tmp)
