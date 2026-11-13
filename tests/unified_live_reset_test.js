const assert = require('node:assert/strict');
const fs = require('node:fs');
const vm = require('node:vm');
const path = require('node:path');
const source = fs.readFileSync(path.join(__dirname, '../frontend/index.html'), 'utf8');
const handler = source.slice(source.indexOf('function handle(msg)'), source.indexOf('let legacyDomDrawScheduled'));
const stale = {ts: 1};
const state = Object.fromEntries(['orderbook','trade','marketState','spot','liquidityZones',
  'majorLiquidity','latestLtp','prevLtp','selectedEventId'].map(k => [k, stale]));
state.events = [stale]; state.filter = 'ALL';
let cleared = 0, rendered = 0;
const spot = {textContent: 'old'};
const context = {state, analyst: {resetLiveFeed: () => {cleared++;}},
  document: {getElementById: () => spot}, price: value => value === null ? '-' : String(value)};
for (const name of ['renderTrade','renderFeatureState','renderMajorLiquidity','renderSetupV1',
                   'renderPaperSignalV1','renderEvents','renderDetail','renderZones','drawHeatmap']) {
  context[name] = () => rendered++;
}
vm.runInNewContext(handler + "\nhandle({type:'feed_reset',reason:'gap'});", context);
assert.equal(cleared, 1); assert.equal(rendered, 9); assert.equal(spot.textContent, '-');
assert.equal(state.events.length, 1); assert.equal(state.filter, 'ALL');
for (const key of ['orderbook','trade','marketState','spot','liquidityZones','majorLiquidity',
                   'latestLtp','prevLtp']) assert.equal(state[key], null);
assert.equal(state.selectedEventId, stale);
vm.runInNewContext(handler + "\nhandle({type:'feed_reset',reason:'session'});", context);
assert.equal(state.events.length, 0);
assert.equal(state.selectedEventId, null);
console.log('Unified live feed reset: PASS stale live values cleared');
