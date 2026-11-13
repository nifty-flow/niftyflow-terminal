'use strict';
const assert=require('node:assert/strict');
const fs=require('node:fs');
const vm=require('node:vm');
const {AnalystChart,liquidityGapBridges}=require('../frontend/analyst-ui.js');
const T=Date.parse('2026-10-22T09:15:00+05:30');
function chart(){
  const c=Object.create(AnalystChart.prototype);
  Object.assign(c,{mode:'live',clock:T,day:null,interval:60000,windowMs:90*60000,
    follow:false,manualEnd:T+90000,marketState:null,currentBars:{60000:null,300000:null},
    closedBars:{60000:new Map(),300000:new Map()},bookHistory:[],lastBookTs:0,
    majorHistory:[],restingHistory:[],lastMajorCapture:0,lastRestingCapture:0,lastRankedCapture:0,
    events:new Map(),setupHistory:new Map(),amtTrail:new Map(),lastAmtCapture:0,
    replaySamples:new Map(),heatCache:{key:null},stableDomain:null,lastDomainClock:null,
    followBtn:{classList:{toggle(){}},textContent:''}});
  for(const name of ['requestDraw','renderJournal','renderSelection','renderContext','renderLevelReadout'])c[name]=()=>{};
  return c;
}
const zone=(state='STRONG')=>({zone_id:1,side:'BID',state,score:80,current_qty:3000,price:22660});
const sample=(c,ts,state='STRONG')=>c.onZoneSnapshot({ts,mid:22670,zones:[zone(state)]});
const handlerSource=fs.readFileSync('frontend/index.html','utf8');
const handler=handlerSource.slice(handlerSource.indexOf('function handle(msg)'),handlerSource.indexOf('let legacyDomDrawScheduled'));
function reset(c){
  const state={events:[]};
  const ctx={state,analyst:c,document:{getElementById:()=>null},price:()=>'-'};
  for(const name of ['renderTrade','renderFeatureState','renderMajorLiquidity','renderSetupV1',
    'renderPaperSignalV1','renderEvents','renderDetail','renderZones','drawHeatmap'])ctx[name]=()=>{};
  vm.runInNewContext(handler+"\nhandle({type:'feed_reset',reason:'stream_stale'});",ctx);
}
const c=chart();
// Normal termination retains only the actual observed lifetime, not the period
// until the terminal packet and never an asserted exchange execution.
sample(c,T);sample(c,T+2500);sample(c,T+5000,'REMOVED');
c.clock=T+5000;
assert.equal(c.visibleRestingSpans(T,T+10000)[0].endReason,'LIFECYCLE_ENDED');
assert.equal(c.visibleRestingSpans(T,T+10000)[0].end,T+2500);
for(let i=0;i<17;i++)c.onBook({ts:T+i*1000,levels:[{price:22660,bid:100,ask:0}]});
c.clock=T+17000;
c.marketState={timestamp_ms:T+17000,futures:22670};
c.currentBars[60000]={close:22670,closed:false};
c.events.set('stale',{ts:T});c.selected='stale';c.setupHistory.set('stale',{});
const before=JSON.stringify({books:c.bookHistory,resting:c.restingHistory});
reset(c);
assert.equal(JSON.stringify({books:c.bookHistory,resting:c.restingHistory}),before,
  'An IPC reset must invalidate current state without deleting historical observations');
assert.equal(c.bookHistory.length,17);
assert.equal(c.follow,false,'A transport reset must not unpause the viewport');
assert.equal(c.manualEnd,T+90000);
assert.equal(c.marketState,null);
assert.equal(c.currentBars[60000],null);
assert.equal(c.events.size,1);
assert.equal(c.setupHistory.size,0);
assert.equal(c.selected,'stale');
console.log('Live historical observations survive IPC reset without current-state reuse: PASS');

// A short reset must split even an identical ID at the identical price. Backend
// IDs restart at 1 after IPC reset; a <8.5s interval is still a known data gap.
const g=chart();sample(g,T);sample(g,T+2500);g.clock=T+2500;
reset(g);
g.selected='new';g.events.set('new',{ts:T+3000,price:22660,classification:'ABSORPTION_CANDIDATE',direction:'SELL'});
assert.equal(g.selectedEventLiquidity(),null,'A new event cannot use liquidity from before a reset');
sample(g,T+3500);sample(g,T+6000);g.clock=T+6000;
let spans=g.visibleRestingSpans(T,T+7000);
assert.equal(spans.length,2);
assert.deepEqual(spans.map(s=>[s.start,s.end]),[[T,T+2500],[T+3500,T+6000]]);
assert.equal(spans[0].endReason,'TRANSPORT_GAP');
const bridge=liquidityGapBridges(spans)[0];
assert.equal(bridge.reason,'TRANSPORT_GAP');
assert.equal(bridge.canSmooth,false,'LIGHT smoothing must never bridge a reset');
assert.equal(g.selectedEventLiquidity(),null,'Future post-reset samples cannot support an earlier event');
g.events.get('new').ts=T+6000;
assert.equal(g.selectedEventLiquidity().observed_ts,T+6000);

const terminal=chart();sample(terminal,T);terminal.clock=T;
reset(terminal);sample(terminal,T+500,'REMOVED');terminal.clock=T+500;
spans=terminal.visibleRestingSpans(T,T+1000);
assert.equal(spans.length,1);
assert.equal(spans[0].endReason,'TRANSPORT_GAP');
assert.equal(spans[0].terminalState,null,'A new generation cannot terminate an old engine ID');

const {bookObservationEnd,bandIsPriceVisible}=require('../frontend/analyst-ui.js');
const old={ts:T,generation:0},fresh={ts:T+500,generation:1};
assert.equal(bookObservationEnd(old,{ts:T+1000,generation:0},T+10000,2000,1),T+1000,
  'Observed cells inside a completed generation retain their normal width');
assert.equal(bookObservationEnd(old,fresh,T+10000,2000,1),T);
assert.equal(bookObservationEnd(old,undefined,T+10000,2000,1),T,
  'The last old cell stops at its observation while disconnected');
assert.equal(bookObservationEnd(fresh,undefined,T+10000,2000,1),T+2500);
assert.equal(bookObservationEnd({ts:T},{ts:T+1000},T+500,2000),T+500,
  'Legacy/replay timestamp clipping is unchanged');
assert.equal(bandIsPriceVisible({low:22659.9,high:22660.1},22650,22680),true);
assert.equal(bandIsPriceVisible({low:22659.9,high:22660.1},22700,22750),false,
  'Viewport filtering remains explicit, not retention loss');

// VIEW PAUSED freezes the viewport, not source reception or retained history.
const pausedEnd=c.viewEnd();
c.onTrade({ts:T+18000,ltp:22670});
c.onBook({ts:T+18000,levels:[{price:22660,bid:100,ask:0}]});
assert.equal(c.bookHistory.length,18);
assert.equal(c.clock,T+18000);
assert.equal(c.viewEnd(),pausedEnd);
assert.equal(c.follow,false);

// Exercise the actual WebSocket close callback without opening a connection.
const ctx={state:{events:[]},analyst:c,document:{getElementById:()=>null},price:()=>'-',
  location:{protocol:'https:',host:'synthetic.invalid'},setDot(){},setTimeout(fn,ms){assert.equal(ms,1500);}};
let socket;
ctx.WebSocket=class {constructor(){socket=this;}};
for(const name of ['renderTrade','renderFeatureState','renderMajorLiquidity','renderSetupV1',
  'renderPaperSignalV1','renderEvents','renderDetail','renderZones','drawHeatmap'])ctx[name]=()=>{};
const connect=handlerSource.slice(handlerSource.indexOf('function connect()'),handlerSource.indexOf("document.querySelectorAll('.filter-btn')"));
const generation=c.liveGeneration;
vm.runInNewContext(handler+connect+'\nconnect();',ctx);
socket.onclose();
assert.equal(c.liveGeneration,generation+1);
assert.equal(c.bookHistory.length,18);
assert.equal(c.follow,false);

// Live retention remains bounded; no capacities have been raised.
const bounded=chart();
for(let i=0;i<5010;i++)bounded.onBook({ts:T+i*1000,levels:[{price:22660,bid:100,ask:0}]});
assert.equal(bounded.bookHistory.length,5000);
for(let i=0;i<3610;i++)sample(bounded,T+i*2500);
assert.equal(bounded.restingHistory.length,3600);

// Session rollover still clears the prior session; replay reset calls are inert.
c.onTrade({ts:T+24*60*60*1000,ltp:22670});
assert.equal(c.bookHistory.length,0);
assert.equal(c.restingHistory.length,0);
assert.equal(c.events.size,0);
const replay=chart();replay.mode='replay';sample(replay,T);replay.clock=T;
const retained=JSON.stringify(replay.restingHistory);
replay.resetLiveFeed();
assert.equal(JSON.stringify(replay.restingHistory),retained);
console.log('Live reset boundaries, ID reuse, no smoothing, paused reception, websocket gaps, bounds and replay isolation: PASS');

const major=chart();
const region={region_id:1,side:'BID',major_candidate:true,lower_price:22660,upper_price:22660.2,
  weighted_zone_score:80,displayed_qty:3000};
const majorSample=ts=>major.captureMajor({available:true,status:'AVAILABLE',regions:[region]},ts);
majorSample(T);majorSample(T+2500);major.clock=T+2500;
reset(major);majorSample(T+3500);majorSample(T+6000);major.clock=T+6000;
const majorSpans=major.visibleMajorSpans(T,T+10000);
assert.deepEqual(majorSpans.map(s=>[s.start,s.end]),[[T,T+2500],[T+3500,T+6000]]);
assert.equal(liquidityGapBridges(majorSpans)[0].canSmooth,false);
assert.equal(major.marketState,null);
console.log('Major-liquidity observed history remains separated across engine generations: PASS');
