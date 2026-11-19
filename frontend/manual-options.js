/* Manual futures-to-options planner. External setups never enter native signals. */
(function(){
  'use strict';
  const form=document.getElementById('manualOptionsForm');
  if(!form)return;
  const panel=document.getElementById('manualOptionsPlanner');
  document.getElementById('manualOptionsNav')?.addEventListener('click',()=>{panel.open=true;});
  const status=document.getElementById('manualOptionsStatus');
  const monitorStatus=document.getElementById('manualOptionsMonitorStatus');
  const card=document.getElementById('manualOptionsCard');
  const history=document.getElementById('manualOptionsHistory');
  const saveButton=document.getElementById('manualSave');
  let token=null, selectedId=null, parentId=null, demoClock=null, demoSequence=0, lastMonitorAt=0, polling=false, cardView='preview';
  const el=(tag,value,cls)=>{const node=document.createElement(tag);if(value!=null)node.textContent=String(value);if(cls)node.className=cls;return node;};
  const line=(parent,value)=>parent.appendChild(el('p',value));
  const fmt=(v)=>v==null?'UNKNOWN':String(v);
  const ist=(ms)=>new Date(ms).toLocaleString('sv-SE',{timeZone:'Asia/Kolkata'}).replace(' ','T').slice(0,16);
  const iso=(value)=>value ? value+':00+05:30' : null;
  const formValue=(name)=>form.elements.namedItem(name).value;
  const setStatus=(message)=>{status.textContent=message;};
  async function api(path,method='GET',body){
    const response=await fetch(path,{method,headers:{'Content-Type':'application/json'},body:body===undefined?undefined:JSON.stringify(body),cache:'no-store'});
    const data=await response.json();
    if(!response.ok){
      const error=Error(typeof data.detail==='string'?data.detail:(data.detail?.message||`HTTP ${response.status}`));
      error.refreshedPreview=data.detail?.refreshed_preview;
      throw error;
    }
    return data;
  }
  function setup(){return {
    futures_contract:{underlying:formValue('underlying').trim().toUpperCase(),segment:formValue('segment').trim(),
      security_id:formValue('security_id').trim(),expiry:formValue('futures_expiry')},
    external_contract:{underlying:'NIFTY',instrument:'FUTIDX',symbol:formValue('fyers_symbol').trim(),expiry:formValue('fyers_expiry')},
    direction:formValue('direction'),entry:formValue('entry'),sl:formValue('sl'),tp1:formValue('tp1'),tp2:formValue('tp2')||null,
    setup_at:iso(formValue('setup_at')),valid_until:iso(formValue('valid_until')),
    max_hold_minutes:formValue('max_hold_minutes'),max_rupee_risk:formValue('max_rupee_risk'),
    max_premium_allocation:formValue('max_premium_allocation'),max_lots:formValue('max_lots'),
    expiry_policy:formValue('expiry_policy'),option_expiry:formValue('option_expiry')||null,
    setup_name:formValue('setup_name').trim(),source_zone:formValue('source_zone').trim(),notes:formValue('notes').trim(),
    parent_plan_id:parentId
  };}
  function renderCandidate(parent,c,title){
    const box=el('article');box.appendChild(el('h3',`${title}: ${fmt(c.symbol)} · ${fmt(c.expiry)} · ${fmt(c.strike)} ${fmt(c.type)}`));
    line(box,`Contract ${fmt(c.security_id)} · lot ${fmt(c.lot_size)} · tick ₹${fmt(c.tick_size)} · metadata ${fmt(c.metadata_ref)}`);
    line(box,`Bid ₹${fmt(c.bid)} / Ask ₹${fmt(c.ask)} · quote receive age ${fmt(c.quote_age_ms)} ms · collector receive time ${fmt(c.quote_ts_ms)} · source ${fmt(c.quote_source)} · generation ${fmt(c.source_generation)} · top quantity ${fmt(c.bid_qty)}/${fmt(c.ask_qty)}`);
    line(box,`Delta ${fmt(c.delta)} · IV ${fmt(c.iv)} · gamma ${fmt(c.gamma)} · theta ${fmt(c.theta)} · vega ${fmt(c.vega)} · OI ${fmt(c.oi)} · chain model received ${fmt(c.chain_ts_ms)}`);
    if(c.entry_premium!=null){
      line(box,`Indicative premium now ₹${c.entry_premium} (current ask plus adverse entry slippage). Premium at the future futures trigger is UNKNOWN; no option fill is implied.`);
      line(box,`${c.lots} lot(s) · premium allocation/lot ₹${c.premium_per_lot} (total ₹${c.premium_allocation_total}). Maximum full-premium exposure/lot ₹${c.full_premium_risk_per_lot} (total ₹${c.risk_budget_total}). Sizing uses full-premium risk, not estimated stop-path loss.`);
      line(box,`Estimated stop-path gross loss/lot ₹${c.stop_path_loss_per_lot_gross}; TP1 gross reward/lot ₹${c.tp1_reward_per_lot_gross}; TP2 gross reward/lot ${fmt(c.tp2_reward_per_lot_gross)}; gross TP1 R ${fmt(c.gross_r_tp1)}; net TP1 reward/R ${fmt(c.tp1_reward_per_lot_net)}/${fmt(c.net_r_tp1)}`);
      for(const [name,range] of Object.entries(c.scenarios||{}))line(box,`${name.toUpperCase()} estimated liquidation premium range ₹${range.low}–₹${range.high}; not a guaranteed exit`);
    }
    if(c.reasons?.length)line(box,`Rejected: ${c.reasons.join(', ')}`);
    parent.appendChild(box);
  }
  function renderPreview(row){
    card.replaceChildren();const box=el('article');
    box.appendChild(el('h3',`External manual setup — FYERS · ${row.status}`));
    line(box,`Submitted ${ist(row.submission_ts_ms)} IST · ${row.setup.direction} Dhan futures ${row.setup.futures_contract.security_id} exp ${row.setup.futures_contract.expiry} · user-entered FYERS ${row.setup.external_contract.symbol} exp ${row.setup.external_contract.expiry}`);
    line(box,`Futures entry ${row.setup.entry} · SL ${row.setup.sl} · TP1 ${row.setup.tp1} · TP2 ${fmt(row.setup.tp2)} · valid until ${row.setup.valid_until}`);
    line(box,`Data source: ${row.source}; market refs: ${JSON.stringify(row.market_refs||{})}`);
    if(row.reasons?.length)line(box,`Reasons: ${row.reasons.join(', ')}`);
    if(row.assumptions?.length)line(box,`Assumptions: ${row.assumptions.join('; ')}`);
    card.appendChild(box);
    if(row.selected)renderCandidate(card,row.selected,'Selected paper candidate');
    for(const c of row.alternatives||[])renderCandidate(card,c,'Eligible alternative');
    for(const c of (row.candidates||[]).filter(c=>c.reasons?.length).slice(0,5))renderCandidate(card,c,'Rejected alternative');
  }
  function renderHistory(rows){
    history.replaceChildren();history.appendChild(el('h3','Saved external plans'));
    if(!rows.length){line(history,'No saved plans.');return;}
    for(const item of rows.slice().reverse()){
      const row=item.original,box=el('article');
      const button=el('button',`${row.setup.setup_name||'Manual setup'} · ${item.state} · ${row.plan_id.slice(0,8)}`);
      button.type='button';button.addEventListener('click',()=>{selectedId=row.plan_id;cardView='saved';renderPreview(row);line(card,`Saved state: ${item.state}; events: ${item.events.length}. Entry observed is not an option purchase.`);});
      box.appendChild(button);
      const revise=el('button','Edit as new revision');revise.type='button';
      revise.addEventListener('click',()=>{
        parentId=row.plan_id;selectedId=row.plan_id;token=null;saveButton.disabled=true;
        for(const [name,value] of Object.entries({...row.setup,security_id:row.setup.futures_contract.security_id,
          futures_expiry:row.setup.futures_contract.expiry,underlying:row.setup.futures_contract.underlying,
          fyers_symbol:row.setup.external_contract.symbol,fyers_expiry:row.setup.external_contract.expiry,
          segment:row.setup.futures_contract.segment,setup_at:row.setup.setup_at.slice(0,16),valid_until:row.setup.valid_until.slice(0,16)})){
          const input=form.elements.namedItem(name);if(input&&value!=null)input.value=value;
        }
        document.getElementById('manualDemo').checked=Boolean(row.demo);
        setStatus(`Editing ${row.plan_id} as a new revision. Cancel the active original before saving. New preview required.`);
        form.scrollIntoView({block:'start'});
      });
      box.appendChild(revise);line(box,`Original ${ist(row.saved_at_ms)} IST · revision ${row.revision} · source ${row.origin} · ${row.demo?'SYNTHETIC DEMO':'live/manual'}`);
      for(const event of item.events)line(box,`${event.kind} · ${event.evidence.ts_ms?ist(event.evidence.ts_ms)+' IST':''} · ${event.evidence.reason||event.evidence.note||''}`);
      history.appendChild(box);
    }
    if(selectedId && cardView==='saved'){
      const selected=rows.find(item=>item.original.plan_id===selectedId);
      if(selected){renderPreview(selected.original);line(card,`Saved state: ${selected.state}; events: ${selected.events.length}. Entry observed is not an option purchase.`);}
    }
  }
  async function refreshHistory(){
    const data=await api('/api/manual-options/plans');renderHistory(data.plans||[]);
    lastMonitorAt=Date.now();monitorStatus.textContent=`Saved-plan monitoring current as of ${ist(lastMonitorAt)} IST · observations only, no fills`;
  }
  async function pollHistory(){
    if(polling)return;
    polling=true;
    try{await refreshHistory();}
    catch(error){monitorStatus.textContent=`Saved-plan monitoring STALE: ${error.message}. Reconnect and refresh before relying on lifecycle state.`;}
    finally{polling=false;}
  }
  form.addEventListener('input',()=>{token=null;saveButton.disabled=true;});
  form.addEventListener('submit',async(event)=>{
    event.preventDefault();token=null;saveButton.disabled=true;setStatus('Generating paper preview…');
    try{const row=await api('/api/manual-options/preview','POST',{setup:setup(),demo:document.getElementById('manualDemo').checked});
      token=row.preview_token;cardView='preview';renderPreview(row);saveButton.disabled=row.status!=='PREVIEW_READY';setStatus(`${row.status} · ${row.source}`);
    }catch(error){card.replaceChildren();setStatus(`Preview unavailable: ${error.message}`);}
  });
  saveButton.addEventListener('click',async()=>{
    if(!token)return;saveButton.disabled=true;setStatus('Saving immutable external plan…');
    try{const row=await api('/api/manual-options/save','POST',{preview_token:token});token=null;selectedId=row.plan_id;parentId=null;cardView='saved';
      setStatus(`SAVED_PENDING · ${row.plan_id} · no order or fill`);await refreshHistory();
      document.getElementById('manualDemoObserve').hidden=!row.demo;
    }catch(error){
      token=null;
      if(error.refreshedPreview){
        const fresh=error.refreshedPreview;
        token=fresh.preview_token;cardView='preview';renderPreview(fresh);
        saveButton.disabled=fresh.status!=='PREVIEW_READY';
        setStatus(`${error.message}. ${fresh.status==='PREVIEW_READY'?'Review it, then click Save & Monitor again.':'Resolve the blocking evidence and generate a new preview.'} No plan was saved.`);
      }else setStatus(`Save rejected; refresh preview required: ${error.message}`);
    }
  });
  document.getElementById('manualCancel').addEventListener('click',async()=>{
    if(!selectedId){setStatus('Select a saved plan to cancel.');return;}
    try{await api(`/api/manual-options/${selectedId}/cancel`,'POST',{});setStatus('CANCELLED · '+selectedId);await refreshHistory();}
    catch(error){setStatus(`Cancel failed: ${error.message}`);}
  });
  document.getElementById('manualHistory').addEventListener('click',pollHistory);
  document.getElementById('manualDemoAdvance').addEventListener('click',async()=>{
    if(!selectedId)return;demoSequence++;
    try{await api('/api/manual-options/demo/observe','POST',{futures_price:document.getElementById('manualDemoPrice').value,ts_ms:demoClock+demoSequence*1000});
      await refreshHistory();setStatus('Synthetic futures observation recorded; no option fill.');}
    catch(error){setStatus(`Synthetic observation rejected: ${error.message}`);}
  });
  api('/api/manual-options/context').then(context=>{
    setStatus(context.history_recovery_error?`Planner blocked: unresolved journal recovery ${context.history_recovery_error}`:
      `Live: ${context.live_source||'UNAVAILABLE'} · ${context.live_chain_rows} chain rows. ${context.live_quote_limitation}`);
    if(context.live_contract){form.elements.namedItem('security_id').value=context.live_contract.security_id||'';
      form.elements.namedItem('futures_expiry').value=context.live_contract.expiry||'';}
    if(context.demo_available){document.getElementById('manualDemoLabel').hidden=false;demoClock=context.demo_now_ms;
      document.getElementById('manualDemo').addEventListener('change',event=>{
        if(event.target.checked){form.elements.namedItem('security_id').value=context.demo_contract.security_id;
          form.elements.namedItem('futures_expiry').value=context.demo_contract.expiry;
          form.elements.namedItem('fyers_expiry').value=context.demo_contract.expiry;
          form.elements.namedItem('fyers_symbol').value='NIFTY-DEMO-FUT';
          form.elements.namedItem('entry').value='24520';form.elements.namedItem('sl').value='24480';form.elements.namedItem('tp1').value='24580';
          form.elements.namedItem('setup_at').value=ist(demoClock);form.elements.namedItem('valid_until').value=ist(demoClock+45*60000);
          setStatus('SYNTHETIC DEMO · fictional option quotes and contract; no live market connection');}
      });
    }
    if(!formValue('setup_at'))form.elements.namedItem('setup_at').value=ist(Date.now());
    if(!formValue('valid_until'))form.elements.namedItem('valid_until').value=ist(Date.now()+30*60000);
    return pollHistory();
  }).catch(error=>setStatus(`Planner context unavailable: ${error.message}`));
  setInterval(()=>{
    if(lastMonitorAt && Date.now()-lastMonitorAt>10000)
      monitorStatus.textContent='Saved-plan monitoring STALE: no recent successful update. Refresh before relying on lifecycle state.';
    if(panel.open)pollHistory();
  },5000);
  if(typeof window!=='undefined'){
    window.addEventListener('online',pollHistory);
    window.addEventListener('offline',()=>{monitorStatus.textContent='Saved-plan monitoring STALE: browser disconnected.';});
  }
})();
