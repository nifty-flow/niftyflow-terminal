'use strict';
const assert = require('node:assert/strict');
const {
  AnalystChart,sanitizeChartPreferences,liquidityGapStatus,
  liquidityGapBridges,coalesceLiquidityHistory,EVENT_FAMILY_HELP,PREF_KEY
} = require('../frontend/analyst-ui.js');
const T=1791863400000;
const z=(id='a',side='BID',state='STRONG')=>({id,side,low:22500,high:22500.25,score:84,displayed_qty:2000,state});
assert.match(PREF_KEY,/niftyflow/);
assert.match(EVENT_FAMILY_HELP.MIXED_OR_CONFLICTING,/Mixed/);
assert.match(EVENT_FAMILY_HELP.ABSORPTION_CANDIDATE,/not a confirmed reversal/);
assert.equal(sanitizeChartPreferences({version:0}),null,'Old preferences ignored');
assert.equal(sanitizeChartPreferences({version:1,heatmapIntensity:0}).heatmapIntensity,0,
  'Zero intensity must remain a valid visible-off setting');
assert.equal(sanitizeChartPreferences({version:1,heatmapIntensity:200}).heatmapIntensity,100);
assert.equal(sanitizeChartPreferences({version:1,heatmapIntensity:-100}).heatmapIntensity,0);
assert.deepEqual(sanitizeChartPreferences({version:1,show:{heatmap:false,unknown:false}}).show,
  {heatmap:false},'Unexpected user-supplied preference keys must be ignored');
const saved=sanitizeChartPreferences({version:1,windowMs:1620000,
  densityByInterval:{60000:42,300000:12,secret:99},
  familyVisible:{ABSORPTION_CANDIDATE:false,MIXED_OR_CONFLICTING:true},
  directionFilter:'SELL',liquiditySmoothing:'LIGHT'});
assert.equal(saved.windowMs,1620000,'Custom zoom should survive reload');
assert.deepEqual(saved.densityByInterval,{'60000':42,'300000':12},'Distinct 1M/5M density presets');
assert.equal(saved.familyVisible.MIXED_OR_CONFLICTING,true);
assert.equal(saved.liquiditySmoothing,'LIGHT');
assert.equal(sanitizeChartPreferences({version:1,liquiditySmoothing:'FORCE_CONTINUOUS'}).liquiditySmoothing,undefined);
// Ranked-zone omission must never claim order execution or confirmed removal.
const missing=[
  {ts:T,regions:[z()],sample_limited:true},
  {ts:T+2500,regions:[z()],sample_limited:true},
  {ts:T+5000,regions:[],sample_limited:true},
  {ts:T+7500,regions:[z()],sample_limited:true},
];
const spans=coalesceLiquidityHistory(missing,T,T+7500,'resting');
assert.equal(spans.length,2);
assert.equal(spans[0].endReason,'RANKED_OMISSION');
assert.equal(spans[0].end,T+2500);
assert.equal(spans[1].start,T+7500,'Do not back-paint unseen interval');
const breaks=liquidityGapBridges(spans);
assert.equal(breaks.length,1);
assert.equal(breaks[0].reason,'NOT_IN_SAMPLED_VIEW');
assert.equal(breaks[0].gapMs,5000);
assert.equal(breaks[0].canSmooth,true,'Display-only dashed bridge is allowed');
assert.equal(liquidityGapBridges(spans,2000)[0].canSmooth,false,
  'Do not bridge intervals larger than the chosen threshold');
const vanished=[
  {ts:T,regions:[z()],sample_limited:true},
  {ts:T+2500,regions:[z()],sample_limited:true},
  {ts:T+5000,regions:[],terminal:[{id:'a',side:'BID',state:'REMOVED'}],sample_limited:true},
  {ts:T+7500,regions:[z()],sample_limited:true},
];
const terminated=coalesceLiquidityHistory(vanished,T,T+7500,'resting');
assert.equal(terminated[0].endReason,'LIFECYCLE_ENDED');
assert.equal(terminated[0].terminalState,'REMOVED');
assert.equal(liquidityGapStatus(terminated[0],terminated[1]),'EXPLICIT_LIFECYCLE_END');
assert.equal(liquidityGapBridges(terminated)[0].canSmooth,false,
  'NEVER bridge an explicitly ended zone lifecycle');
assert.equal(coalesceLiquidityHistory(vanished,T,T+2500,'resting')[0].endReason,
  'OPEN_OR_LAST_OBSERVED','Replay seek cannot reveal future REMOVED state');
const stub=Object.create(AnalystChart.prototype);
stub.mode='live';stub.restingHistory=[];stub.lastRestingCapture=0;stub.lastRankedCapture=0;stub.requestDraw=()=>{};
assert.equal(stub.onZoneSnapshot({ts:T,zones:[{zone_id:99,side:'BID',price:22500,
  current_qty:2100,state:'STRONG',score:81}]}),true);
assert.equal(stub.onZoneSnapshot({ts:T+3000,zones:[{zone_id:99,side:'BID',price:22500,
  current_qty:0,state:'REMOVED',score:81}]}),true);
assert.deepEqual(stub.restingHistory[1].terminal,[{id:'99',side:'BID',state:'REMOVED'}]);
assert.equal(stub.visibleRestingSpans(T,T+3000)[0].endReason,'LIFECYCLE_ENDED');
assert.equal(stub.visibleRestingSpans(T,T)[0].endReason,'OPEN_OR_LAST_OBSERVED');
console.log('Phase 10.3.1 JS tests PASS — preferences, 1M/5M density, visual gaps, explicit terminal evidence, replay causality');
