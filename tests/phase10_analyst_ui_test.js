'use strict';
const assert=require('node:assert/strict');
const {normalizeEvent,normalizeBar,visibleBars,mergeCandle,normalizeLevels,qualityLabel,normalizeAmtSample,AnalystChart}=require('../frontend/analyst-ui.js');
const base=1791795000000;
const p=22400.5;
const finalized={engine_event_id:9,classification:'ABSORPTION_CANDIDATE',anchor_timestamp_ms:base,finalized_timestamp_ms:base+2000,event_price:p,direction:'BUY'};
let e=normalizeEvent(finalized);
assert.equal(e.ts,base+2000,'Event must display at finalization, never at trigger/anchor');
assert.equal(e.price,p);
assert.equal(normalizeEvent({...finalized,finalized_timestamp_ms:undefined,ts:undefined}),null,'Do not assume anchor is known');
assert.equal(normalizeEvent({type:'event',classification:'CONTINUATION_CANDIDATE',ts:base+2000,price:{one_second_ticks:2}}),null,'Object-valued legacy price must be rejected');
assert.equal(normalizeEvent({type:'event',event_id:11,classification:'EXHAUSTION_CANDIDATE',ts:base+2000,price:22401}).price,22401);
const candle={start_ts_ms:base,open:p,high:p+3,low:p-3,close:p+1,closed:true};
let map=new Map();
mergeCandle(map,candle,60000,base+61000);
assert.equal(visibleBars([...map.values()],base+59000,60000).length,0,'No candle until next packet closes it');
assert.equal(visibleBars([...map.values()],base+61000,60000).length,1);
mergeCandle(map,{...candle,closed:false,close:p+5},60000,base+62000);
assert.equal(map.get(base).close,p+1,'Incomplete observation cannot rewind a completed candle');
assert.equal(normalizeBar({start_ts_ms:base,open:p,high:p,low:p,close:p,closed:false},60000).closed,false);
assert.equal(normalizeLevels([{price:22400,bid:20,ask:0},{price:22401,bid:0,ask:15}]).length,2);
assert.equal(qualityLabel({context_status:{execution_1m:'STALE'}}),'EXECUTION STALE');
assert.equal(qualityLabel({data_quality:{quality_flags:['VERY_WIDE_SPREAD']}}),'VERY_WIDE_SPREAD');
const approximate=normalizeAmtSample({session_date:'2026-11-20',session_coverage:'PARTIAL',
  profile_quality:'REPLAY_APPROXIMATE_PARTIAL',vah:25500,val:25300,vpoc:25400,
  unallocated_volume:3575},base+2000);
assert.equal(approximate.profile_quality,'REPLAY_APPROXIMATE_PARTIAL');
assert.equal(approximate.unallocated_volume,3575);
assert.equal(normalizeAmtSample({session_date:'2026-11-20',profile_quality:'UNAVAILABLE'},base+2000),null);
// Replay mode must exclude future events and close-unknown candles under backward seeking.
const stub=Object.create(AnalystChart.prototype);
stub.mode='replay';stub.clock=base+1000;stub.interval=60000;stub.eventFilter='ALL';
stub.events=new Map([[e.id,e]]);stub.closedBars={60000:map,300000:new Map()};stub.currentBars={60000:null,300000:null};
assert.equal(stub.visibleEvents().length,0,'Future finalized bubble visible during past seek');
assert.equal(stub.visibleCandles().length,0,'Future candle visible during past seek');
stub.clock=base+62000;
assert.equal(stub.visibleEvents().length,1);
assert.equal(stub.visibleCandles().length,1);
const quality=Object.create(AnalystChart.prototype);
quality.mode='replay';quality.clock=base+1000;quality.renderContext=()=>{};
quality.setReplayQuality([{plan_id:'EARLY',signal_ts_ms:base},{plan_id:'FUTURE',signal_ts_ms:base+2000}],true);
assert.equal(quality.researchQuality.size,1,'Replay quality must exclude future decisions');
assert.ok(quality.researchQuality.has('EARLY'));
quality.setReplayQuality([],false);
assert.equal(quality.researchQuality.size,0,'Strict/off mode must clear research decisions');
const replayHtml=require('fs').readFileSync(require('path').join(__dirname,'../frontend/replay.html'),'utf8');
assert.ok(replayHtml.indexOf('const $=id=>document.getElementById(id)')<replayHtml.indexOf("$('qualityMode').addEventListener"),
  'Replay quality control must bind after the DOM lookup helper is initialized');
console.log('Phase 10 analyst JS: PASS (event timing, numeric price, replay causality, OHLC, quality)');
