'use strict';
const assert = require('node:assert/strict');
const fs = require('node:fs');
const vm = require('node:vm');
const {AnalystChart, normalizeEvent, visibleBars} = require('../frontend/analyst-ui.js');
const source = fs.readFileSync('frontend/index.html', 'utf8');
const handler = source.slice(source.indexOf('function selectEvent(id)'), source.indexOf('let legacyDomDrawScheduled'));
const ts = Date.parse('2026-11-13T13:00:00+05:30');
const original = {type:'event', event_id:1, display_history_id:'live:1', ts,
  classification:'ABSORPTION_CANDIDATE', direction:'SELL', price:25000, evidence:{absorption:7}};
const reused = {...original, display_history_id:'live:2', ts:ts+10000,
  classification:'CONTINUATION_CANDIDATE', evidence:{continuation:8}};
const state = {events:[], selectedEventId:null, filter:'ALL'};
const chart = Object.create(AnalystChart.prototype);
const selectedBox = {innerHTML:'',textContent:''};
const sideStatus = {textContent:''};
Object.assign(chart, {mode:'live', events:new Map(), setupHistory:new Map(),
  closedBars:{60000:new Map(),300000:new Map()}, currentBars:{60000:null,300000:null},
  amtTrail:new Map(), heatCache:{key:null}, lastDrawnMarkers:[],lastDrawnZones:[],lastDrawnGaps:[],
  bookHistory:[], majorHistory:[], restingHistory:[], liveGeneration:0,liveGenerationStartTs:null,
  mount:{querySelector:selector=>selector==='.nf-selected'?selectedBox:sideStatus}});
for(const name of ['renderJournal','requestDraw','renderContext','renderLevelReadout',
  'captureAmtSample','captureMajor','captureResting','captureSetup'])chart[name]=()=>{};
chart.selectedEventLiquidity=()=>null;
const context = {state, analyst:chart, document:{getElementById:()=>null}, price:()=>'-'};
for(const name of ['renderTrade','renderFeatureState','renderMajorLiquidity','renderSetupV1',
  'renderPaperSignalV1','renderEvents','renderDetail','renderZones','drawHeatmap'])context[name]=()=>{};
vm.runInNewContext(handler,context);
context.handle(original);
assert.equal(state.events.length,1);
assert.equal(chart.events.size,1);
context.handle({type:'feed_reset', reason:'stream_stale'});
assert.equal(state.events.length,1);
assert.equal(chart.events.size,1);
assert.equal(chart.marketState,null);
assert.equal(chart.setupHistory.size,0);
// The first complete post-reset bar would look favorable for the old SELL
// absorption event; its price response must remain unavailable across the gap.
context.handle({type:'market_state',timestamp_ms:ts+50000,execution_1m:{timestamp_ms:ts+50000}});
context.handle(reused);
const bar={start_ts_ms:ts+60000,open:25000,high:25005,low:24999,close:25005,
  closed:true,available_ts_ms:ts+120000,largest_gap_ms:1000};
context.handle({type:'market_state',timestamp_ms:ts+120000,
  execution_1m:{timestamp_ms:ts+120000,last_completed_bar:bar}});
assert.equal(state.events.length,2);
assert.equal(chart.events.size,2);
assert.equal(normalizeEvent(original).id,'live:1');
assert.equal(normalizeEvent(reused).id,'live:2');
context.selectEvent('live:1');
assert.equal(state.events.find(e=>context.eventHistoryKey(e)===state.selectedEventId).evidence.absorption,7);
chart.selected='live:1';chart.renderSelection();
assert.match(selectedBox.innerHTML,/UNAVAILABLE FEED CONTINUITY/);
assert.doesNotMatch(selectedBox.innerHTML,/Δ|FAVORABLE PRICE RESPONSE/);
const responseBars=visibleBars([...chart.closedBars[60000].values()],chart.clock,60000);
assert.equal(chart.eventPriceResponse(chart.events.get('live:1'),responseBars,chart.clock).status,
  'UNAVAILABLE_FEED_CONTINUITY');
assert.equal(chart.eventPriceResponse(chart.events.get('live:2'),responseBars,chart.clock).status,
  'ADVERSE_PRICE_RESPONSE','a same-generation event may use the later closed bar');
context.handle({type:'feed_reset',reason:'websocket_disconnect'});
const snapshotOnly={...reused,display_history_id:'live:3',event_id:2,ts:ts+57000};
context.handle({type:'event_snapshot',events:[original,reused,snapshotOnly,original]});
assert.deepEqual(Array.from(state.events, e=>e.display_history_id),['live:1','live:2','live:3']);
assert.equal(chart.events.size,3);
assert.equal(chart.events.get('live:1')._liveGeneration,0);
assert.equal(chart.events.get('live:2')._liveGeneration,1);
assert.equal(chart.events.get('live:3')._liveGeneration,null);
assert.equal(chart.eventPriceResponse(chart.events.get('live:2'),responseBars,chart.clock).status,
  'UNAVAILABLE_FEED_CONTINUITY','a reconnect is a continuity boundary');
assert.equal(chart.eventPriceResponse(chart.events.get('live:3'),responseBars,chart.clock).status,
  'UNAVAILABLE_FEED_CONTINUITY','snapshot-only events have no witnessed generation');
context.handle({type:'feed_reset',reason:'session'});
assert.equal(state.events.length,0);
assert.equal(chart.events.size,0);
console.log('Live finalized event reset, reconnect, selection, ID reuse and rollover: PASS');
