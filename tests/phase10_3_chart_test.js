'use strict';
const assert = require('node:assert/strict');
const {
  AnalystChart,coalesceLiquidityHistory,liquidityVisualTier,liquidityOpacity,
  eventLiquidityContext,setupObservation,priceToRangeDistance,candleBodyWidth,
  bubbleRadius,strengthFraction,priceResponse
} = require('../frontend/analyst-ui.js');
const T=1791863400000;
const zone=(id='a',side='BID',low=22500,high=22500.25,score=80,qty=3000,state='STRONG')=>
  ({id,side,low,high,score,displayed_qty:qty,replenishment_cycles:9,state});
const history=[
  {ts:T,regions:[zone()]},
  {ts:T+2500,regions:[zone()]},
  {ts:T+5000,regions:[zone()]},
  {ts:T+7500,regions:[]},
  {ts:T+10000,regions:[zone()]},
  {ts:T+12500,regions:[zone()]},
  {ts:T+23000,regions:[zone()]},
];
const coalesced=coalesceLiquidityHistory(history,T,T+27000,'resting');
assert.equal(coalesced.length,3,'disappearance and >8.5s gap terminate the band');
assert.deepEqual(coalesced.map(x=>x.observed_ms),[5000,2500,0]);
assert.equal(coalesced[0].start,T,'Never paint earlier than first observation');
assert.equal(coalesced[0].end,T+5000,'Never extend into a missing observation');
assert.ok(coalesced.every(x=>x.kind==='resting'));
assert.equal(coalesceLiquidityHistory(history,T,T+2500,'resting')[0].end,T+2500,'Replay seek cannot include future zone length');
assert.equal(liquidityVisualTier({...zone(),kind:'major'}),'MAJOR');
assert.equal(liquidityVisualTier({...zone(),kind:'resting',state:'STRONG'}),'STRONG');
assert.equal(liquidityVisualTier({...zone(),kind:'resting',state:'DEVELOPING'}),'DEVELOPING');
const low=liquidityOpacity({...zone('l','BID',22500,22500.2,45,100,'DEVELOPING'),kind:'resting'},5000);
const high=liquidityOpacity({...zone('h','BID',22500,22500.2,82,3000,'STRONG'),kind:'resting'},5000);
const major=liquidityOpacity({...zone('m','BID',22500,22500.2,85,5000,'MAJOR_CANDIDATE'),kind:'major'},5000);
assert.ok(low<high && high<major,'strength/quantity/tier map to brightness');
assert.equal(priceToRangeDistance(22500.10,22500,22500.25),0);
assert.equal(priceToRangeDistance(22504,22500,22501),3);
const E={ts:T+6000,price:22501,classification:'ABSORPTION_CANDIDATE',direction:'SELL'};
const majors=[{ts:T+2000,regions:[{...zone('m1','BID',22500,22500.5,79,4500),kind:'major'}]},
  {ts:T+7000,regions:[zone('future','BID',22501,22502,99,9000)]}];
const rests=[{ts:T+4500,regions:[zone('r1','ASK',22501,22502,98,5000)]}];
let match=eventLiquidityContext(E,majors,rests);
assert.equal(match.id,'m1','SELL absorption should select historic BID, not ASK or later snapshots');
assert.equal(match.observed_ts,T+2000);
assert.equal(eventLiquidityContext({...E,ts:T+300000},majors,rests),null,'Old snapshots are not treated as currently present');
assert.equal(eventLiquidityContext({...E,direction:'BUY'},majors,rests)?.id,'r1','BUY absorption matches ASK-side liquidity');
assert.equal(eventLiquidityContext({...E,price:22700},majors,rests),null,'Distant region not incorrectly claimed as supporting event');
assert.equal(eventLiquidityContext({...E,ts:T+1000},majors,rests),null,'Future zone snapshots are hidden');
const setup={status:'WATCH',timestamp_ms:T+62000,trigger_confirmed_at_ms:T+60000,
  setup:{pattern:'REENTRY_ABOVE_DEVELOPING_VAL',trigger_level:22500,confirmed_at_ms:T+60000,
  risk_context:{invalidation_level:22490}},blocking_reasons:['QUOTE_QUALITY']};
assert.equal(setupObservation(setup,T+62000).status,'WATCH');
assert.equal(setupObservation({...setup,status:'NO_SETUP'},T+62000),null);
assert.equal(setupObservation({...setup,trigger_confirmed_at_ms:T+65000},T+62000),null,
  'Do not draw unconfirmed future trigger');
assert.ok(candleBodyWidth(300000,1200000,800)<100,'5M candles remain narrower than slot');
const a={classification:'ABSORPTION_CANDIDATE',direction:'SELL',absorption_score:14};
assert.ok(bubbleRadius(a)>bubbleRadius({...a,absorption_score:4}));
assert.ok(strengthFraction(a)>0.9);
const later=[{closed:true,start_ts_ms:T+60000,end_ts_ms:T+120000,available_ts_ms:T+120800,
  open:22500,high:22505,low:22498,close:22503,largest_gap_ms:1400}];
assert.equal(priceResponse({...E,ts:T+6000},later,T+120000).status,'AWAITING_LATER_1M_CLOSE');
assert.equal(priceResponse({...E,ts:T+6000},later,T+121000).status,'FAVORABLE_PRICE_RESPONSE');
// Replay chart source integration without DOM or websocket.
const stub=Object.create(AnalystChart.prototype);
stub.mode='live';stub.lastRestingCapture=0;stub.lastRankedCapture=0;stub.restingHistory=[];stub.requestDraw=()=>{};
assert.equal(stub.onZoneSnapshot({ts:T,zones:[{zone_id:12,side:'BID',price:22500,score:84,
  state:'STRONG',current_qty:1600,replenishment_cycles:3}]}),true);
assert.equal(stub.restingHistory[0].regions[0].displayed_qty,1600);
assert.equal(stub.onZoneSnapshot({ts:T,zones:[]}),false,'Same timestamp does not extend band');
assert.equal(stub.onZoneSnapshot({ts:T+6000,zones:[]}),true);
assert.equal(stub.visibleRestingSpans(T,T+6000)[0].end,T,
  'Absent from later ranked response terminates *sampled* visibility');
stub.lastRestingCapture=0;stub.lastRankedCapture=T+6000;
stub.captureResting({data_quality:{source_status:{book:'FRESH'}},
  nearest_bid_zone:{zone_id:'fallback',side:'BID',price:22500,state:'STRONG'}},T+7000);
assert.equal(stub.restingHistory.length,2,'Nearest-only fallback must not create false disappearances during ranked sampling');
console.log('Phase 10.3 JS tests PASS — observed lifetimes, source gaps, tier brightness, event side/causality, replay, no orders');
