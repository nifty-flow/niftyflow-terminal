'use strict';
const assert=require('node:assert/strict');
const fs=require('node:fs');
const vm=require('node:vm');
const {AnalystChart,PaperObservationHistory,paperObservationHtml}=require('../frontend/analyst-ui.js');
const T=Date.parse('2026-10-22T09:45:00+05:30');
const clone=x=>JSON.parse(JSON.stringify(x));
function observation(id='PAPER:one',ts=T,{status='PROVISIONAL_PLAN',cost=false,side='BUY'}={}){
  return {type:'paper_observation',schema_version:'NIFTYFlow-PaperObservation-V1',signal_id:id,timestamp_ms:ts,
    signal_context:{status:'PAPER_SIGNAL',signal_id:id,timestamp_ms:ts,paper_signal:{signal_id:id,
      observed_at_ms:ts,hypothetical_side:side,setup_family:'ROTATION',reference_futures_price:22680}},
    paper_plan:{signal_id:id,timestamp_ms:ts,status,reasons:status==='NO_PLAN'?['REVIEWED_EVIDENCE_UNAVAILABLE']:[],
      plan:status==='NO_PLAN'?null:{entry_reference:{price:'22680.10',fill:null},stop:{price:'22670.00'},
        targets:[{price:'22730.00',reward_to_risk:'4.99'},{price:'22755.00',reward_to_risk:'7.49'}],
        cost_model:cost?{status:'INDICATIVE',policy:{policy_id:'fictional-test-cost',review_reference:'synthetic-review'},
          tranches:[{reward_to_risk:'3.82'},{reward_to_risk:'6.05'}]}:
          {status:'COST_MODEL_UNAVAILABLE',reason:'COST_POLICY_NOT_REVIEWED',tranches:null}}}};
}

const original=observation(), saved=clone(original);
const history=new PaperObservationHistory();
history.ingest([original]);history.ingest([original,original]);
original.paper_plan.plan.entry_reference.price='99999';
assert.deepEqual(history.asOf(T),[saved]);
history.asOf(T)[0].paper_plan.plan.targets.length=0;
assert.deepEqual(history.asOf(T),[saved]);
assert.equal(history.asOf(T-1).length,0);
// Distinct signals in the same millisecond are not deduplicated by price/time.
history.ingest([observation('PAPER:two')]);assert.equal(history.asOf(T).length,2);
const malformed=observation('PAPER:bad');malformed.paper_plan.signal_id='wrong';
history.ingest([malformed]);assert.equal(history.asOf(T).length,2);

let html=paperObservationHtml([saved]);
for(const text of ['PROVISIONAL_PLAN','BUY','ROTATION','22/10/2026','09:45:00','IST',
  'Entry reference · not fill','22680.10','Structural SL · not order','22670.00',
  'TP1 · hypothetical','22730.00','TP2 · hypothetical','22755.00','TP1 gross R:R','4.99',
  'TP2 gross R:R','7.49','COST_MODEL_UNAVAILABLE','COST_POLICY_NOT_REVIEWED',
  'no active position','not an executed fill'])assert.ok(html.includes(text),text);
assert.ok(!html.includes('indicative net R:R'));
html=paperObservationHtml([observation('PAPER:net',T,{cost:true,side:'SELL'})]);
assert.ok(html.includes('SELL')&&html.includes('3.82')&&html.includes('6.05'));
assert.ok(html.includes('TP1 indicative net R:R')&&html.includes('no realized P&amp;L'));
const incomplete=observation('PAPER:incomplete',T,{cost:true});
incomplete.paper_plan.plan.cost_model.policy.review_reference=null;
incomplete.paper_plan.plan.targets[0].price=null;
assert.ok(!paperObservationHtml([incomplete]).includes('indicative net R:R'));
assert.ok(paperObservationHtml([incomplete]).includes('Unavailable'));
const rejected=observation('PAPER:no',T,{status:'NO_PLAN'});
html=paperObservationHtml([rejected]);
assert.ok(html.includes('NO_PLAN')&&html.includes('REVIEWED_EVIDENCE_UNAVAILABLE'));
assert.ok(!html.includes('22680')&&!html.includes('TP1 · hypothetical'));
const hostile=clone(rejected);hostile.signal_context.paper_signal.setup_family='<img src=x onerror=evil()>';
hostile.paper_plan.reasons=['<script>evil()</script>'];
html=paperObservationHtml([hostile]);
assert.ok(!html.includes('<script>')&&!html.includes('<img'));
assert.ok(html.includes('&lt;script&gt;'));

function chart(mode){
  const nodes=new Map();
  const c=Object.create(AnalystChart.prototype);
  Object.assign(c,{mode,clock:T,paperObservations:new PaperObservationHistory(),
    mount:{querySelector(selector){if(!nodes.has(selector))nodes.set(selector,{innerHTML:''});return nodes.get(selector);}},
    marketState:null,amtTrail:new Map([[T,{}]]),currentBars:{60000:null,300000:null},
    closedBars:{60000:new Map(),300000:new Map()},setupHistory:new Map(),
    replaySamples:new Map(),heatCache:{key:null},selected:null});
  for(const name of ['captureAmtSample','ingestReplayHistory','renderJournal','renderLevelReadout',
    'requestDraw','onEvents','seedAmtLevels','setFollow','renderSelection'])c[name]=()=>{};
  return c;
}
// Compile actual live handlers/card without starting an app or reading config.
const source=fs.readFileSync('frontend/index.html','utf8');
const handle=source.slice(source.indexOf('function handle(msg)'),source.indexOf('let legacyDomDrawScheduled'));
const render=source.slice(source.indexOf('function renderPaperSignalV1()'),source.indexOf('function renderMajorLiquidity()'));
const c=chart('live'), state={marketState:null}, elements={};
c.onMarketState=m=>{c.marketState=m;c.renderContext();};
const context={analyst:c,state,document:{getElementById(id){return elements[id]??=( {innerHTML:'',textContent:''});}},
  escapeHtml:x=>String(x),price:x=>String(x),timeOf:x=>String(x),fmt:x=>String(x)};
for(const name of ['renderFeatureState','renderMajorLiquidity','renderSetupV1'])context[name]=()=>{};
vm.runInNewContext(render+handle,context);
context.message=saved;vm.runInNewContext('handle(message)',context);
assert.ok(elements.signalGrid.innerHTML.includes('22680.10'));
// NO_TRADE is eligibility, not deletion of an immutable historical plan.
context.message={type:'market_state',signal_v1:{status:'NO_TRADE',blocking_reasons:['COOLDOWN']}};
vm.runInNewContext('handle(message)',context);
assert.ok(elements.signalGrid.innerHTML.includes('PROVISIONAL_PLAN'));
assert.ok(elements.signalNote.textContent.includes('Current eligibility: NO_TRADE'));
let assignments=0;
const unchanged={set innerHTML(value){assignments++;},get innerHTML(){return '';}};
c.presentPaperObservations(unchanged);c.presentPaperObservations(unchanged);
assert.equal(assignments,1); // unchanged ticks preserve disclosure state
context.message={type:'paper_observation_snapshot',observations:[saved,saved,rejected]};
vm.runInNewContext('handle(message);handle(message)',context);
assert.equal(c.paperObservations.items.size,2);
assert.equal((elements.signalGrid.innerHTML.match(/class="nf-paper-observation"/g)||[]).length,2);
// Browser clock skew does not erase a backend-delivered live observation.
c.onPaperObservations(observation('PAPER:clock',Date.now()+60000));
assert.ok(c.paperObservationHtml().includes('PAPER:clock'));

const replay=chart('replay');
replay.marketState={amt_absorption_v1:{regime:'BALANCED',plans:[
  {timestamp_ms:T,setup_type:'VALUE_EDGE_REJECTION',direction:'LONG',entry_reference_price:22410,
    stop_loss:22400,target_1:22450,target_2:22500,gross_reward_risk_1:4,
    explanation:'first observed plan',options_plan:{option_type:'CE',status:'NOT_EXECUTABLE',reasons:['OPTION_CHAIN_UNAVAILABLE_AT_SIGNAL_TIME']}},
  {timestamp_ms:T+60000,setup_type:'FAILED_AUCTION',direction:'SHORT',entry_reference_price:22510,
    stop_loss:22520,target_1:22450,target_2:null,gross_reward_risk_1:6,
    explanation:'second observed plan',options_plan:{option_type:'PE',status:'NOT_EXECUTABLE',reasons:['QUOTE_STALE_OR_UNTIMED']}}]}};
replay.renderContext();
const strategyHtml=replay.mount.querySelector('.nf-context-current').innerHTML;
for(const value of ['22410.00','22510.00','OPTION_CHAIN_UNAVAILABLE_AT_SIGNAL_TIME','QUOTE_STALE_OR_UNTIMED'])
  assert.ok(strategyHtml.includes(value),value);
const frame=(ts,rows=[])=>({ts,market_state:{signal_v1:{status:'NO_TRADE'}},paper_observations:rows});
replay.setReplayFrame(frame(T+2000,[saved,rejected]));
assert.equal(replay.paperObservations.items.size,2);
replay.setReplayFrame(frame(T-1,[]));assert.equal(replay.paperObservationHtml(),'');
// Earlier depth frame in the same millisecond must not gain a later signal.
replay.setReplayFrame(frame(T,[]));assert.equal(replay.paperObservationHtml(),'');
// Explicit timestamp seek can carry observations between depth frames.
replay.setReplayFrame(frame(T-1,[]),[],{paper_observations:[saved,saved,rejected],paper_observations_as_of_ms:T});
assert.equal(replay.paperObservations.items.size,2);
assert.ok(replay.paperObservationHtml().includes('NO_PLAN'));
replay.setReplayFrame(frame(T-1),[],{paper_observations:[saved],paper_observations_as_of_ms:T-1});
assert.equal(replay.paperObservationHtml(),'');
replay.setReplayFrame(frame(T+2000,[saved]));
replay.setReplayFrame(frame(T+2000));assert.equal(replay.paperObservationHtml(),''); // old cache: unavailable
replay.setReplayFrame(frame(T+2000,[saved]));
replay.setReplayLoaded({});assert.equal(replay.paperObservationHtml(),''); // new session

// Actual replay handler forwards top-level as-of lists, not just sampled frames.
const replaySource=fs.readFileSync('frontend/replay.html','utf8');
const replayHandler=replaySource.slice(replaySource.indexOf('function handleReplay(m)'),replaySource.indexOf('function renderAll()'));
const replayRender=replaySource.slice(replaySource.indexOf('function renderSignalReplay()'),replaySource.indexOf('function renderMajorReplay()'));
const S={seq:1,frames:[],frame:null}, replayElements={};
const rc={analyst:replay,S,$:id=>replayElements[id]??={textContent:'',innerHTML:''},
  queueHistoricalBackfill(){},persistSelection(){},lastPositionSave:Date.now(),
  renderAll(){rc.renderSignalReplay();},px:x=>String(x),esc:x=>String(x),tstr:x=>String(x)};
vm.runInNewContext(replayRender+replayHandler,rc);
rc.message={type:'replay_frame',frame:frame(T-1),window:[],paper_observations:[saved],paper_observations_as_of_ms:T};
vm.runInNewContext('handleReplay(message)',rc);
assert.ok(replayElements.signalReplayRows.innerHTML.includes('22680.10'));
rc.message={type:'replay_frame',frame:frame(T-1),window:[],paper_observations:[],paper_observations_as_of_ms:T-1};
vm.runInNewContext('handleReplay(message)',rc);
assert.ok(!replayElements.signalReplayRows.innerHTML.includes('22680.10'));
assert.ok(replayElements.signalReplayNote.textContent.includes('unavailable at this cursor'));
console.log('PaperPlan UI: PASS live/reconnect deduplication, references, costs, NO_PLAN, escaped evidence, replay ordering and backward seek');
