'use strict';
const assert=require('node:assert/strict');
// Updated regression for real per-family score maxima (A=15, E/C=10) introduced in Phase 10.2.
// The original Phase 10.1 fixture used incompatible out-of-range 0–100 scores.
const {AnalystChart,normalizeBar,mergeCandle,visibleBars,clusterEvents,eventScore,sideColor,bubbleRadius,candleBodyWidth,stabilizeDomain}=require('../frontend/analyst-ui.js');
const t=1791863400000;
const mk=(id,cls,side,ts,price,score)=>({id:String(id),classification:cls,direction:side,ts,price,absorption_score:cls==='ABSORPTION_CANDIDATE'?score:99,exhaustion_score:cls==='EXHAUSTION_CANDIDATE'?score:99,continuation_score:cls==='CONTINUATION_CANDIDATE'?score:99});
const A='ABSORPTION_CANDIDATE',E='EXHAUSTION_CANDIDATE',C='CONTINUATION_CANDIDATE';
assert.equal(eventScore(mk(1,E,'SELL',t,22500,7)),7,'Must use class-specific score');
assert.equal(eventScore(mk(1,C,'SELL',t,22500,6)),6);
assert.equal(sideColor(mk(1,A,'SELL',t,22500,70)),'#ff657b');
assert.equal(sideColor(mk(1,A,'BUY',t,22500,70)),'#26dca2');
assert.ok(bubbleRadius(mk(1,A,'BUY',t,22500,14))>bubbleRadius(mk(2,A,'BUY',t,22500,5)));
const evs=[
  mk(1,A,'SELL',t,22500,6),mk(2,A,'SELL',t+2500,22500.5,13),
  mk(3,A,'SELL',t+8000,22501.5,8),mk(4,A,'BUY',t+3000,22500,10),
  mk(5,E,'SELL',t+5000,22500,9),mk(6,A,'SELL',t+70000,22500,14),
  mk(7,A,'SELL',t+5000,22535,5),
];
const grouped=clusterEvents(evs);const sellA=grouped.filter(g=>g.classification===A&&g.dir==='SELL');
assert.equal(grouped.length,5,'Do not merge opposite direction, different class, distant price or time');
assert.equal(sellA.find(g=>g.events.length===3).leader.id,'2','Strongest A becomes group leader');
assert.equal(sellA.find(g=>g.events.length===3).endTs,t+8000,'Cluster marker timestamp is last observed event');
assert.equal(sellA.find(g=>g.events.length===3).strength,13,'Do not sum scores to fake confidence');
assert.ok(candleBodyWidth(300000,1200000,960)>candleBodyWidth(60000,1200000,960)*1.2,'5M bodies should remain prominent');
assert.ok(candleBodyWidth(300000,1200000,960)<100,'Do not fill entire time slot');
const map=new Map();
mergeCandle(map,{start_ts_ms:t,open:22500,high:22530,low:22495,close:22520,closed:true,closed_at_ms:t+300200},300000,t+300200);
mergeCandle(map,{start_ts_ms:t,open:22500,high:22530,low:22495,close:22520,closed:true},300000,t+352000);
assert.equal(map.get(t).available_ts_ms,t+300200,'Repeated 5M updates must not rewrite original availability');
assert.equal(visibleBars([...map.values()],t+300100,300000).length,0);
assert.equal(visibleBars([...map.values()],t+300201,300000).length,1);
const old={min:22480,max:22540};
assert.deepEqual(stabilizeDomain(old,{min:22479,max:22541},22505),old,'Price scale should not jump on small packet changes');
assert.notDeepEqual(stabilizeDomain(old,{min:22580,max:22620},22600),old,'Price scale should follow genuinely large movement');
const stub=Object.create(AnalystChart.prototype);
stub.interval=300000;stub.windowMs=1200000;stub.clock=t+91000;stub.follow=true;
const view=stub.viewEnd();
assert.ok(view>=t+150000,'5M developing candle center must fit within view');
assert.equal(view-(t+91000),150000+stub.windowMs*.035,'Follow scrolls smoothly, without 5M boundary snapping');
// Major and resting bands must not back-paint earlier price history.
stub.majorHistory=[];stub.restingHistory=[];stub.lastMajorCapture=0;stub.lastRestingCapture=0;
stub.captureMajor({available:true,status:'AVAILABLE',regions:[{region_id:10,side:'ASK',major_candidate:true,lower_price:22560,upper_price:22561,weighted_zone_score:80}]},t+12000);
assert.equal(stub.visibleMajorSpans(t-120000,t+11000).length,0,'No earlier major zone before observation');
assert.ok(stub.visibleMajorSpans(t-120000,t+16000).length>0,'Seen region appears only after observed timestamp');
stub.captureResting({data_quality:{source_status:{book:'STALE'}},nearest_bid_zone:{price:22500,state:'STRONG',side:'BID'}},t+17000);
assert.equal(stub.visibleRestingSpans(t,t+20000).length,0,'Stale book cannot add resting band');
stub.captureResting({data_quality:{source_status:{book:'FRESH'}},nearest_bid_zone:{zone_id:4,price:22500,state:'STRONG',side:'BID'}},t+22000);
assert.ok(stub.visibleRestingSpans(t,t+25000).length>0);
console.log('Phase 10.1 contract test (updated for Phase 10.2/10.3 family score maxima) PASS: class score/size, bid/ask semantics, clustering, 5M no flicker, narrow candles, stable price scale, causal amber regions');
