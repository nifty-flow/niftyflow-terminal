'use strict';
const assert = require('node:assert/strict');
const fs = require('node:fs');
const vm = require('node:vm');
const {AnalystChart, normalizeEvent} = require('../frontend/analyst-ui.js');
const source = fs.readFileSync('frontend/index.html', 'utf8');
const handler = source.slice(source.indexOf('function selectEvent(id)'), source.indexOf('let legacyDomDrawScheduled'));
const ts = Date.parse('2026-11-13T13:00:00+05:30');
const original = {type:'event', event_id:1, display_history_id:'live:1', ts,
  classification:'ABSORPTION_CANDIDATE', price:25000, evidence:{absorption:7}};
const reused = {...original, display_history_id:'live:2', ts:ts+10000,
  classification:'CONTINUATION_CANDIDATE', evidence:{continuation:8}};
const state = {events:[], selectedEventId:null, filter:'ALL'};
const chart = Object.create(AnalystChart.prototype);
Object.assign(chart, {mode:'live', events:new Map(), setupHistory:new Map(),
  closedBars:{60000:new Map(),300000:new Map()}, currentBars:{60000:null,300000:null},
  amtTrail:new Map(), heatCache:{key:null}, lastDrawnMarkers:[],lastDrawnZones:[],lastDrawnGaps:[]});
for(const name of ['renderJournal','renderSelection','requestDraw']) chart[name]=()=>{};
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
context.handle(reused);
assert.equal(state.events.length,2);
assert.equal(chart.events.size,2);
assert.equal(normalizeEvent(original).id,'live:1');
assert.equal(normalizeEvent(reused).id,'live:2');
context.selectEvent('live:1');
assert.equal(state.events.find(e=>context.eventHistoryKey(e)===state.selectedEventId).evidence.absorption,7);
context.handle({type:'feed_reset',reason:'websocket_disconnect'});
context.handle({type:'event_snapshot',events:[original,reused,original]});
assert.deepEqual(Array.from(state.events, e=>e.display_history_id),['live:1','live:2']);
assert.equal(chart.events.size,2);
context.handle({type:'feed_reset',reason:'session'});
assert.equal(state.events.length,0);
assert.equal(chart.events.size,0);
console.log('Live finalized event reset, reconnect, selection, ID reuse and rollover: PASS');
