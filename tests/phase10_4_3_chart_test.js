'use strict';
const assert=require('node:assert/strict');
const {AnalystChart,bandIsPriceVisible}=require('../frontend/analyst-ui.js');
const T=1791863400000;
const zone=(id,price,side='BID')=>({zone_id:id,price,side,state:'STRONG',score:82,current_qty:3000});
const sample=(ts,id,price)=>({ts,futures:22500,zones:[zone(id,price)],
  major_liquidity:null,setup_v1:null,levels:[{price,bid:3000,ask:0} ]});
const chart=Object.create(AnalystChart.prototype);
chart.mode='replay';chart.replaySamples=new Map();chart.clock=T+15000;
chart.majorHistory=[];chart.restingHistory=[];chart.bookHistory=[];
chart.setupHistory=new Map();chart.lastMajorCapture=0;chart.lastRestingCapture=0;
chart.lastRankedCapture=0;chart.lastBookTs=0;chart.heatCache={key:null};
chart.requestDraw=()=>{};
chart.renderSelection=()=>{};chart.renderJournal=()=>{};
chart.renderContext=()=>{};chart.renderLevelReadout=()=>{};
chart.currentBars={60000:null,300000:null};chart.amtTrail=new Map();
chart.lastReplayFrameTs=undefined;chart.latestReplaySampleTs=-Infinity;
const rows=[sample(T,1,22410),sample(T+2500,1,22410),sample(T+5000,1,22410),
  sample(T+20000,2,22470),sample(T+22500,2,22470),sample(T+25000,2,22470)];
assert.equal(chart.ingestReplayHistory(rows),6);
assert.equal(chart.ingestReplayHistory(rows),0,'Duplicate loads must be idempotent');
assert.equal(chart.replaySamples.size,6);
// Future row is in memory but MUST remain invisible to older replay clocks.
assert.deepEqual(chart.visibleRestingSpans(T,T+10000).map(x=>x.id),['1']);
assert.deepEqual(chart.visibleRestingSpans(T,T+30000).map(x=>x.id),['1'],
  'Causal gate uses replay clock, not presence in prefetched cache');
chart.clock=T+30000;
assert.deepEqual(chart.visibleRestingSpans(T,T+30000).map(x=>x.id),['1','2']);
chart.clock=T+60000;
chart.marketState={futures:23000};
chart.ingestReplayHistory([sample(T+45000,3,22222)]);
assert.deepEqual(chart.visibleRestingSpans(T,T+60000).map(x=>x.id),['1','2','3'],
  'Old bands must remain anchored after the latest price moves');
assert.equal(bandIsPriceVisible({low:22409,high:22411},22400,22430),true);
assert.equal(bandIsPriceVisible({low:22409,high:22411},22500,22530),false);
// Ordinary playback frame cannot replace the complete recorded history with
// the server's rolling window (the exact Phase 10.4.2 regression).
chart.setReplayFrame({ts:T+65000,market_state:{futures:23050},book:{levels:[]},zones:[]},[]);
assert.equal(chart.replaySamples.has(T),true);
assert.deepEqual(chart.visibleRestingSpans(T,T+65000).map(x=>x.id),['1','2','3']);
// Replay seeking backwards hides future history without erasing it.
chart.setReplayFrame({ts:T+3000,market_state:{futures:22501},book:{levels:[]},zones:[]},[]);
assert.deepEqual(chart.visibleRestingSpans(T,T+10000).map(x=>x.id),['1']);
chart.setReplayFrame({ts:T+65000,market_state:{futures:23050},book:{levels:[]},zones:[]},[]);
assert.deepEqual(chart.visibleRestingSpans(T,T+65000).map(x=>x.id),['1','2','3']);
console.log('Phase 10.4.3 replay history retention / seek causality / price anchor: PASS');
