// Runs actual planner UI handlers against the local synthetic HTTP API.
// Minimal DOM harness avoids a browser dependency; it does not inspect layout.
'use strict';
const assert=require('node:assert/strict');
const fs=require('node:fs');
const vm=require('node:vm');
const base=process.env.MANUAL_OPTIONS_TEST_URL||'http://127.0.0.1:8877';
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
  const ids=['manualOptionsPlanner','manualOptionsNav','manualOptionsForm','manualOptionsStatus','manualOptionsCard','manualOptionsHistory','manualSave',
    'manualCancel','manualHistory','manualDemoLabel','manualDemo','manualDemoObserve','manualDemoPrice','manualDemoAdvance'];
  const nodes=Object.fromEntries(ids.map(id=>[id,new Node('div')]));
  nodes.manualDemoLabel.hidden=true;nodes.manualDemoObserve.hidden=true;nodes.manualSave.disabled=true;
  nodes.manualOptionsForm.elements={namedItem(name){return elements[name]||null;}};
  const document={getElementById(id){return nodes[id]||null;},createElement(tag){return new Node(tag);}};
  vm.runInNewContext(fs.readFileSync('frontend/manual-options.js','utf8'),
    {document,fetch:(path,opts)=>fetch(new URL(path,base),opts),Date,Intl,JSON,Object,String,Error});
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
  process.stdout.write('PASS synthetic UI handlers: preview → alternatives/risk → save → observation → reload\n');
}
main().catch(e=>{console.error(e);process.exitCode=1;});
