// Runs actual planner UI handlers against the local synthetic HTTP API.
// Minimal DOM harness avoids a browser dependency; it does not inspect layout.
'use strict';
const assert=require('node:assert/strict');
const fs=require('node:fs');
const vm=require('node:vm');
const base=process.env.MANUAL_OPTIONS_TEST_URL;
const savedRows=[];
const intervals=[];
const onlineHandlers={};
let historyUnavailable=false;
let repriceAtSave=false, lastPreview=null;
const demoNow=Date.parse('2026-11-19T10:00:00+05:30');
function response(data){return {ok:true,async json(){return data;}};}
async function fakeFetch(path,options={}){
  if(path==='/api/manual-options/context')return response({demo_available:true,demo_now_ms:demoNow,
    demo_contract:{underlying:'NIFTY',segment:2,security_id:'61471',expiry:'2026-11-26'},
    live_source:'UNAVAILABLE',live_chain_rows:0,live_quote_limitation:'No live quote'});
  if(path==='/api/manual-options/plans'){
    if(historyUnavailable)throw Error('network disconnected');
    return response({plans:savedRows});
  }
  if(path==='/api/manual-options/preview'){
    const body=JSON.parse(options.body),selected={symbol:'NIFTY-DEMO-CE',expiry:'2026-11-26',strike:24500,type:'CE',
      security_id:'900001',lot_size:50,tick_size:.05,metadata_ref:'SYNTHETIC',bid:148,ask:148.5,bid_qty:50,ask_qty:50,
      quote_ts_ms:demoNow,quote_age_ms:0,delta:.6,iv:14,entry_premium:148.55,lots:1,premium_per_lot:7427.5,
      full_premium_risk_per_lot:7427.5,scenarios:{sl:{low:120,high:135},tp1:{low:170,high:180}}};
    lastPreview={preview_token:'token',status:'PREVIEW_READY',source:'SYNTHETIC_DEMO_NEVER_LIVE',
      submission_ts_ms:demoNow,setup:body.setup,selected,alternatives:[{...selected,symbol:'ALTERNATIVE'}],
      candidates:[],reasons:[],assumptions:['fictional']};
    return response(lastPreview);
  }
  if(path==='/api/manual-options/save'){
    if(repriceAtSave){
      repriceAtSave=false;
      const refreshed={...lastPreview,preview_token:'fresh-token',selected:{...lastPreview.selected,ask:149,entry_premium:149.05}};
      return {ok:false,status:409,async json(){return {detail:{message:'Review refreshed PREVIEW_READY preview',refreshed_preview:refreshed}};}};
    }
    const row={plan_id:'a'.repeat(32),revision:1,status:'SAVED_PENDING',saved_at_ms:demoNow,demo:true,
      origin:'External manual setup — FYERS',submission_ts_ms:demoNow,
      setup:{direction:'LONG',futures_contract:{security_id:'61471',expiry:'2026-11-26'},
        external_contract:{symbol:'NIFTY-DEMO-FUT',expiry:'2026-11-26'},entry:24520,sl:24480,tp1:24580}};
    savedRows.push({original:row,events:[],state:'SAVED_PENDING'});return response(row);
  }
  if(path==='/api/manual-options/demo/observe'){
    savedRows[0].state='ENTRY_TRIGGER_OBSERVED';savedRows[0].events.push({kind:'ENTRY_TRIGGER_OBSERVED',
      evidence:{ts_ms:demoNow+1000,note:'Observation only'}});return response({plans:savedRows});
  }
  throw Error('Unexpected API path '+path);
}
const html=fs.readFileSync('frontend/index.html','utf8');
for(const id of ['manualOptionsPlanner','manualOptionsForm','manualSave','manualCancel','manualHistory','manualDemoAdvance'])
  assert(html.includes(`id="${id}"`));
assert(!fs.readFileSync('frontend/manual-options.js','utf8').includes('innerHTML'));

class Node {
  constructor(tag){this.tag=tag;this.children=[];this.listeners={};this.textContent='';this.value='';this.checked=false;this.hidden=false;this.disabled=false;}
  addEventListener(kind,fn){this.listeners[kind]=fn;}
  appendChild(child){this.children.push(child);return child;}
  replaceChildren(...children){this.children=children;}
  scrollIntoView(){}
  async fire(kind,event={}){return this.listeners[kind]?.({preventDefault(){},target:this,...event});}
}
const fields=['underlying','segment','security_id','futures_expiry','fyers_symbol','fyers_expiry','direction','entry','sl','tp1','tp2',
  'setup_at','valid_until','max_hold_minutes','max_rupee_risk','max_premium_allocation','max_lots',
  'expiry_policy','option_expiry','setup_name','source_zone','notes'];
function page(){
  const elements=Object.fromEntries(fields.map(x=>[x,new Node('input')]));
  Object.assign(elements,{underlying:Object.assign(elements.underlying,{value:'NIFTY'}),segment:Object.assign(elements.segment,{value:'2'}),
    direction:Object.assign(elements.direction,{value:'LONG'}),max_hold_minutes:Object.assign(elements.max_hold_minutes,{value:'15'}),
    max_rupee_risk:Object.assign(elements.max_rupee_risk,{value:'10000'}),max_premium_allocation:Object.assign(elements.max_premium_allocation,{value:'15000'}),
    max_lots:Object.assign(elements.max_lots,{value:'1'}),expiry_policy:Object.assign(elements.expiry_policy,{value:'NEAREST'})});
  const ids=['manualOptionsPlanner','manualOptionsNav','manualOptionsForm','manualOptionsStatus','manualOptionsMonitorStatus','manualOptionsCard','manualOptionsHistory','manualSave',
    'manualCancel','manualHistory','manualDemoLabel','manualDemo','manualDemoObserve','manualDemoPrice','manualDemoAdvance'];
  const nodes=Object.fromEntries(ids.map(id=>[id,new Node('div')]));
  nodes.manualDemoLabel.hidden=true;nodes.manualDemoObserve.hidden=true;nodes.manualSave.disabled=true;
  nodes.manualOptionsForm.elements={namedItem(name){return elements[name]||null;}};
  const document={getElementById(id){return nodes[id]||null;},createElement(tag){return new Node(tag);}};
  vm.runInNewContext(fs.readFileSync('frontend/manual-options.js','utf8'),
    {document,fetch:(path,opts)=>base?fetch(new URL(path,base),opts):fakeFetch(path,opts),Date,Intl,JSON,Object,String,Error,
      setInterval:(fn,ms)=>{assert.equal(ms,5000);intervals.push(fn);},
      window:{addEventListener:(kind,fn)=>{onlineHandlers[kind]=fn;}}});
  return {nodes,elements};
}
const wait=async(fn,label)=>{for(let i=0;i<100;i++){if(fn())return;await new Promise(r=>setTimeout(r,30));}throw Error('Timed out: '+label);};
async function main(){
  const first=page();
  await first.nodes.manualOptionsNav.fire('click');
  assert.equal(first.nodes.manualOptionsPlanner.open,true);
  await wait(()=>first.nodes.manualDemoLabel.hidden===false && first.nodes.manualDemo.listeners.change,'demo context');
  first.nodes.manualDemo.checked=true;
  await first.nodes.manualDemo.fire('change',{target:first.nodes.manualDemo});
  assert.match(first.nodes.manualOptionsStatus.textContent,/SYNTHETIC DEMO/);
  await first.nodes.manualOptionsForm.fire('submit');
  await wait(()=>first.nodes.manualOptionsStatus.textContent.startsWith('PREVIEW_READY'),'preview');
  assert.equal(first.nodes.manualSave.disabled,false);
  assert(first.nodes.manualOptionsCard.children.some(c=>c.children.some(x=>x.textContent.includes('Selected paper candidate'))));
  await first.nodes.manualSave.fire('click');
  await wait(()=>first.nodes.manualOptionsStatus.textContent.startsWith('SAVED_PENDING'),'save');
  first.nodes.manualDemoPrice.value='24520';
  await first.nodes.manualDemoAdvance.fire('click');
  await wait(()=>first.nodes.manualOptionsStatus.textContent.startsWith('Synthetic futures'),'observation');
  const second=page();
  await wait(()=>second.nodes.manualOptionsHistory.children.length>1,'reload history');
  const saved=second.nodes.manualOptionsHistory.children.find(c=>c.children?.some(x=>x.textContent?.includes('ENTRY_TRIGGER_OBSERVED')));
  assert(saved,'saved plan and observation must reappear after reload');
  assert.match(JSON.stringify(saved),/External manual setup/);
  if(!base){
    const savedButton=second.nodes.manualOptionsHistory.children.find(c=>c.tag==='article').children[0];
    await savedButton.fire('click');
    assert(JSON.stringify(second.nodes.manualOptionsCard).includes('Saved state:'));
    await second.nodes.manualOptionsForm.fire('submit');
    await wait(()=>second.nodes.manualOptionsStatus.textContent.startsWith('PREVIEW_READY'),'new preview');
    await intervals.at(-1)();
    await wait(()=>second.nodes.manualOptionsMonitorStatus.textContent.includes('current as of'),'preview refresh poll');
    assert(!JSON.stringify(second.nodes.manualOptionsCard).includes('Saved state:'),'poll must preserve new preview');
    savedRows[0].state='FUTURES_TP1_OBSERVED';
    savedRows[0].events.push({kind:'FUTURES_TP1_OBSERVED',evidence:{ts_ms:demoNow+2000,note:'Observation only'}});
    second.nodes.manualOptionsPlanner.open=true;
    await intervals.at(-1)();
    await wait(()=>JSON.stringify(second.nodes.manualOptionsHistory).includes('FUTURES_TP1_OBSERVED'),'automatic polling update');
    historyUnavailable=true;
    await intervals.at(-1)();
    await wait(()=>second.nodes.manualOptionsMonitorStatus.textContent.includes('STALE'),'stale monitoring');
    historyUnavailable=false;
    await onlineHandlers.online();
    await wait(()=>second.nodes.manualOptionsMonitorStatus.textContent.includes('current as of'),'reconnect refresh');
    const third=page();
    await wait(()=>third.nodes.manualDemo.listeners.change,'third context');
    third.nodes.manualDemo.checked=true;
    await third.nodes.manualDemo.fire('change',{target:third.nodes.manualDemo});
    await third.nodes.manualOptionsForm.fire('submit');
    await wait(()=>third.nodes.manualSave.disabled===false,'third preview');
    const count=savedRows.length;
    repriceAtSave=true;
    await third.nodes.manualSave.fire('click');
    assert.equal(savedRows.length,count,'changed terms must not save without renewed click');
    assert.equal(third.nodes.manualSave.disabled,false);
    assert.match(third.nodes.manualOptionsStatus.textContent,/Review refreshed/);
    await third.nodes.manualSave.fire('click');
    assert.equal(savedRows.length,count+1);
  }
  process.stdout.write('PASS synthetic UI handlers: preview → alternatives/risk → save → observation → reload\n');
}
main().catch(e=>{console.error(e);process.exitCode=1;});
