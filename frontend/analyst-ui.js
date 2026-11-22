/* NIFTYFlow Phase 10: shared LIVE and REPLAY analyst chart.
 * Read-only. Never produces orders, signals, invented fills or inferred executions.
 * The canvas receives existing engine observations and renders on a bounded frame loop.
 */
(function (root, factory) {
  const api = factory();
  if (typeof module !== 'undefined' && module.exports) module.exports = api;
  if (root) root.NIFTYAnalyst = api;
})(typeof window !== 'undefined' ? window : null, function () {
  'use strict';
  const IST = { timeZone:'Asia/Kolkata', hour:'2-digit', minute:'2-digit', second:'2-digit', hour12:false };
  const TYPES = {
    ABSORPTION_CANDIDATE: { short:'A', name:'Absorption candidate', color:'#ff737c', css:'absorb' },
    EXHAUSTION_CANDIDATE: { short:'E', name:'Exhaustion candidate', color:'#f4b24e', css:'exhaust' },
    CONTINUATION_CANDIDATE: { short:'C', name:'Continuation candidate', color:'#6ea9ff', css:'cont' },
    MIXED_OR_CONFLICTING: { short:'M', name:'Mixed/conflicting', color:'#b993f1', css:'mix' },
  };
  const DAY_MS = 86400000;
  // Presentation only. Never reconstruct plans from later market-state fields.
  class PaperObservationHistory {
    constructor(){this.items=new Map();}
    ingest(rows,{replace=false,asOf=Infinity}={}){
      if(replace)this.items.clear();
      for(const row of Array.isArray(rows)?rows:[]){
        const signal=row?.signal_context, paper=signal?.paper_signal, plan=row?.paper_plan;
        if(row?.schema_version!=='NIFTYFlow-PaperObservation-V1' || row.type!=='paper_observation' ||
          typeof row.signal_id!=='string' || !row.signal_id || !Number.isSafeInteger(row.timestamp_ms) ||
          row.timestamp_ms<=0 || row.timestamp_ms>asOf || signal?.status!=='PAPER_SIGNAL' ||
          signal.signal_id!==row.signal_id || signal.timestamp_ms!==row.timestamp_ms ||
          paper?.signal_id!==row.signal_id || paper.observed_at_ms!==row.timestamp_ms ||
          plan?.signal_id!==row.signal_id || plan.timestamp_ms!==row.timestamp_ms)continue;
        if(!this.items.has(row.signal_id))this.items.set(row.signal_id,JSON.parse(JSON.stringify(row)));
      }
      while(this.items.size>256)this.items.delete(this.items.keys().next().value);
    }
    asOf(ts){return [...this.items.values()].filter(o=>o.timestamp_ms<=ts)
      .sort((a,b)=>b.timestamp_ms-a.timestamp_ms).map(o=>JSON.parse(JSON.stringify(o)));}
  }
  function paperNumber(value){
    if(value===null||value===undefined||typeof value==='boolean'||String(value).trim()==='')return null;
    const n=Number(value);return Number.isFinite(n)?n:null;
  }
  function paperObservationHtml(rows){
    if(!rows?.length)return '';
    const number=(v,price=false)=>{const n=paperNumber(v);return n===null||(price&&n<=0)?'Unavailable':n.toFixed(2);};
    return `<section class="nf-paper-list" aria-label="Recorded paper observations">${rows.map((o,i)=>{
      const p=o.signal_context.paper_signal, result=o.paper_plan, plan=result.plan;
      const provisional=result.status==='PROVISIONAL_PLAN' && plan;
      const time=new Date(o.timestamp_ms).toLocaleString('en-GB',{...IST,year:'numeric',month:'2-digit',day:'2-digit'});
      const fact=(label,value)=>`<div><span>${safeText(label)}</span><b>${safeText(value)}</b></div>`;
      const levels=provisional?[
        ['Entry reference · not fill',number(plan.entry_reference?.price,true)],
        ['Structural SL · not order',number(plan.stop?.price,true)],
        ...[0,1].flatMap(j=>[[`TP${j+1} · hypothetical`,number(plan.targets?.[j]?.price,true)],
          [`TP${j+1} gross R:R`,number(plan.targets?.[j]?.reward_to_risk)]])
      ]:[];
      const costs=provisional?plan.cost_model:null;
      const reviewed=costs?.status==='INDICATIVE' && costs.policy?.policy_id && costs.policy?.review_reference;
      if(reviewed){for(let j=0;j<2;j++)levels.push([`TP${j+1} indicative net R:R`,number(costs.tranches?.[j]?.reward_to_risk)]);}
      const reason=provisional?'':(result.reasons||[]).join(', ')||'Plan payload unavailable';
      const costNote=provisional?(reviewed?'Indicative reviewed-cost scenarios; no realized P&L.':
        `Net R:R unavailable · ${costs?.status||'COST_MODEL_UNAVAILABLE'}${costs?.reason?' · '+costs.reason:''}`):'';
      return `<details class="nf-paper-observation"${i===0?' open':''}><summary>${safeText(result.status)} · ${safeText(p.hypothetical_side||'Unavailable')} · ${safeText(time)} IST</summary>
        <div class="nf-paper-facts">${fact('Setup family',p.setup_family||'Unavailable')}${fact('Signal ID',o.signal_id)}${levels.map(([k,v])=>fact(k,v)).join('')}</div>
        ${reason?`<p class="nf-paper-rejection">${safeText(reason)}</p>`:''}
        ${costNote?`<p>${safeText(costNote)}</p>`:''}
        <p>Recorded paper observation; no active position. Entry is a planning reference, not an executed fill. SL and targets are hypothetical levels, not orders.</p>
      </details>`;
    }).join('')}</section>`;
  }
  const PREF_KEY = 'niftyflow.analyst.chart.preferences.v1';
  const WINDOW_CHOICES = [300000,600000,1200000,2400000,3600000];
  const DENSITY_CHOICES = [12,22,42];
  const EVENT_FAMILY_HELP = Object.freeze({
    ABSORPTION_CANDIDATE:'A — Absorption candidate: aggressive pressure may meet persistent/replenishing opposite-side resting liquidity; not a confirmed reversal.',
    EXHAUSTION_CANDIDATE:'E — Exhaustion candidate: aggressive pressure may be losing follow-through; not a confirmed reversal.',
    CONTINUATION_CANDIDATE:'C — Continuation candidate: price moves with classified aggressive-flow direction; not a trading signal.',
    MIXED_OR_CONFLICTING:'M — Mixed/conflicting: evidence supports competing interpretations; normally hidden to reduce chart clutter.'
  });
  // Preferences affect presentation only, never the event / liquidity engines.
  function sanitizeChartPreferences(raw){
    if(!raw || typeof raw!=='object' || Array.isArray(raw) || raw.version!==1)return null;
    const layers=['heatmap','candles','events','major','levels','zones','confirmation','setups'];
    const out={version:1};
    if([60000,300000].includes(raw.interval))out.interval=raw.interval;
    if(Number.isFinite(raw.windowMs)&&raw.windowMs>=120000&&raw.windowMs<=5400000)out.windowMs=Math.round(raw.windowMs);
    if(Number.isFinite(raw.heatmapIntensity))out.heatmapIntensity=clamp(raw.heatmapIntensity,0,100);
    if(raw.liquiditySmoothing==='OFF'||raw.liquiditySmoothing==='LIGHT')out.liquiditySmoothing=raw.liquiditySmoothing;
    if(Number.isFinite(raw.candleOpacity))out.candleOpacity=clamp(raw.candleOpacity,.25,1);
    if(['ALL','MEDIUM','HIGH'].includes(raw.strengthFilter))out.strengthFilter=raw.strengthFilter;
    if(['ALL','BUY','SELL'].includes(raw.directionFilter))out.directionFilter=raw.directionFilter;
    if(raw.densityByInterval && typeof raw.densityByInterval==='object'){
      out.densityByInterval={};
      for(const key of ['60000','300000'])if(DENSITY_CHOICES.includes(raw.densityByInterval[key]))out.densityByInterval[key]=raw.densityByInterval[key];
    }
    if(raw.show && typeof raw.show==='object'){
      out.show={};for(const key of layers)if(typeof raw.show[key]==='boolean')out.show[key]=raw.show[key];
    }
    if(raw.familyVisible && typeof raw.familyVisible==='object'){
      out.familyVisible={};for(const key of Object.keys(EVENT_FAMILY_HELP)){
        if(typeof raw.familyVisible[key]==='boolean')out.familyVisible[key]=raw.familyVisible[key];
      }
    }
    return out;
  }
  // Classified explicitly by what the SOURCE actually showed, not inferred
  // from a truncated, ranked UI snapshot. An end is never proof of execution.
  function liquidityGapStatus(previous,next){
    if(!previous||!next || previous.id!==next.id||previous.side!==next.side||previous.kind!==next.kind)return null;
    if((previous.generation||0)!==(next.generation||0))return 'TRANSPORT_GAP';
    if(previous.endReason==='LIFECYCLE_ENDED')return 'EXPLICIT_LIFECYCLE_END';
    return previous.endReason==='SAMPLING_GAP'?'UNSAMPLED':'NOT_IN_SAMPLED_VIEW';
  }
  function liquidityGapBridges(spans,maxGapMs=8500){
    const grouped=new Map(),out=[];
    for(const sp of spans||[]){
      const key=[sp.kind,sp.side,sp.id].join('|');
      if(!grouped.has(key))grouped.set(key,[]);
      grouped.get(key).push(sp);
    }
    for(const pieces of grouped.values()){
      pieces.sort((a,b)=>a.start-b.start);
      for(let i=1;i<pieces.length;i++){
        const a=pieces[i-1],b=pieces[i],gap=b.start-a.end,reason=liquidityGapStatus(a,b);
        if(!(gap>0 && reason))continue;
        const centerA=(a.low+a.high)/2,centerB=(b.low+b.high)/2;
        const priceClose=Math.abs(centerA-centerB)<=Math.max(.65,Math.abs(a.high-a.low),Math.abs(b.high-b.low));
        out.push({a,b,start:a.end,end:b.start,gapMs:gap,reason,
          canSmooth:!['EXPLICIT_LIFECYCLE_END','TRANSPORT_GAP'].includes(reason) && gap<=maxGapMs && priceClose});
      }
    }
    return out;
  }
  // Research scoring families have DIFFERENT maxima. Never interpret scores as % success.
  const MAX_SCORES = Object.freeze({ABSORPTION_CANDIDATE:15,EXHAUSTION_CANDIDATE:10,CONTINUATION_CANDIDATE:10});
  const AMT_KEYS = ['vwap','vah','val','vpoc','ib_high','ib_low'];
  const AMT_STYLES = Object.freeze({
    vwap:['VWAP','#ffcc6b'],vah:['VAH','#b7a3f4'],val:['VAL','#65d0d0'],
    vpoc:['VPOC','#ffa750'],ib_high:['IB H','#8dadd9'],ib_low:['IB L','#8dadd9']
  });
  const finite = x => x === null || x === undefined || x === '' ? null : Number.isFinite(Number(x)) ? Number(x) : null;
  const clamp = (n,a,b) => Math.min(b,Math.max(a,n));
  const formatPrice = v => finite(v) == null ? '—' : finite(v).toFixed(2);
  const timeText = ts => finite(ts) ? new Date(Number(ts)).toLocaleTimeString('en-IN',IST) : '—';
  const safeText = s => String(s??'').replace(/[&<>"']/g,c=>({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'}[c]));
  const barStart = (ts,minuteMs) => Math.floor(Number(ts)/minuteMs)*minuteMs;
  const normalizeEvent = e => {
    if (!e || !TYPES[e.classification]) return null;
    const ts=finite(e.finalized_timestamp_ms ?? e.ts ?? e.timestamp_ms);
    const price=finite(e.event_price ?? e.price);
    if (!ts || price===null) return null; // Must be finalized/available, never use anchor as confirmation.
    const id=String(e.display_history_id ?? e.engine_event_id ?? e.event_id ?? `${e.classification}:${ts}:${price}`);
    return {...e,id,ts,price};
  };
  function normalizeBar(b,interval,availableAt){
    if (!b) return null;
    const start=finite(b.start_ts_ms), open=finite(b.open), high=finite(b.high), low=finite(b.low), close=finite(b.close);
    if (start===null||open===null||high===null||low===null||close===null) return null;
    const av=finite(b.available_ts_ms ?? b.closed_at_ms ?? availableAt ?? b.end_ts_ms);
    return {start_ts_ms:start,end_ts_ms:start+interval,open,high,low,close,
      closed:b.closed===true,available_ts_ms:av,observations:finite(b.observations??b.packet_count),largest_gap_ms:finite(b.largest_gap_ms??b.largest_packet_gap_ms),
      generation:b.generation ?? null};
  }
  function visibleBars(bars,clock,interval){
    return (bars||[]).map(x=>normalizeBar(x,interval)).filter(b=>b&&b.closed&&b.available_ts_ms!==null&&b.available_ts_ms<=clock);
  }
  function mergeCandle(map,b,interval,availableAt){
    const next=normalizeBar(b,interval,availableAt);
    if(!next) return;
    const existing=map.get(next.start_ts_ms);
    if (!existing || (next.closed&&!existing.closed) ||
      (next.closed===existing.closed && (next.available_ts_ms||0)>=(existing.available_ts_ms||0))) {
      // A bar first becomes available when its closing packet is observed.
      // Later market-state snapshots must NEVER move that time into the future.
      if (existing?.closed && next.closed) next.available_ts_ms=Math.min(
        existing.available_ts_ms ?? Infinity,next.available_ts_ms ?? Infinity);
      map.set(next.start_ts_ms,next);
    }
    if(map.size>480){const keys=[...map.keys()].sort((a,b)=>a-b);for(const k of keys.slice(0,keys.length-480))map.delete(k);}
  }
  function normalizeLevels(levels){
    if(!Array.isArray(levels))return [];
    return levels.map(r=>({p:finite(r.price),b:Math.max(0,finite(r.bid??r.bid_qty)||0),a:Math.max(0,finite(r.ask??r.ask_qty)||0)})).filter(x=>x.p!==null&&(x.b>0||x.a>0)).slice(0,450);
  }
  // Direction is the classified *aggressor flow*, not a confirmed passive
  // absorber. E.g. SELL = selling pressure at bids; never claim sellers were
  // necessarily the passive absorber. Color is consistent across A/E/C families.
  function sideColor(e){
    const side=String(e?.direction||e?.flow_side||'').toUpperCase();
    return side==='BUY'?'#26dca2':side==='SELL'?'#ff657b':'#9aaeca';
  }
  function eventScore(e){
    const key={ABSORPTION_CANDIDATE:'absorption_score',EXHAUSTION_CANDIDATE:'exhaustion_score',CONTINUATION_CANDIDATE:'continuation_score'}[e.classification];
    const fallback={ABSORPTION_CANDIDATE:'absorption',EXHAUSTION_CANDIDATE:'exhaustion',CONTINUATION_CANDIDATE:'continuation'}[e.classification];
    return clamp(finite(e[key]??e.evidence?.[fallback])??0,0,100);
  }
  function strengthFraction(e){
    const max=MAX_SCORES[e?.classification];
    return max ? clamp(eventScore(e)/max,0,1) : 0;
  }
  function strengthBand(e){
    const fraction=strengthFraction(e);
    return fraction>=.78?'HIGH':fraction>=.53?'MEDIUM':'LOW';
  }
  function bubbleRadius(e){
    // Correct per-family maxima: max A=15, E/C=10, NOT all /100.
    return 9+24*Math.pow(strengthFraction(e),1.55);
  }
  function timeframeClusters(events,interval=60000,generationAware=false){
    if(interval!==300000)return clusterEvents(events,45000,2.0,generationAware);
    // 5M is a PRESENTATION aggregation, never a recomputation of event labels.
    // One leader per candle / class / aggressor. Show top two per 5M slot.
    const groups=new Map();
    for(const e of [...(events||[])].sort((a,b)=>a.ts-b.ts)){
      const dir=String(e.direction||e.flow_side||'UNKNOWN').toUpperCase();
      const bucket=barStart(e.ts,300000);
      const generation=generationAware && Number.isInteger(e._liveGeneration)?e._liveGeneration:null;
      const key=[bucket,e.classification,dir,
        generationAware?(generation===null?`unknown:${e.id}`:`generation:${generation}`):'replay'].join('|');
      let g=groups.get(key);
      if(!g){g={classification:e.classification,dir,startTs:e.ts,anchorPrice:e.price,
        endTs:e.ts,last:e,leader:e,events:[],price:e.price,bucket,generation};groups.set(key,g);}
      g.events.push(e);g.endTs=e.ts;g.last=e;
      if(strengthFraction(e)>strengthFraction(g.leader)||
        (strengthFraction(e)===strengthFraction(g.leader)&&e.ts>g.leader.ts))g.leader=e;
      g.price=g.leader.price;g.id=g.leader.id;g.strength=eventScore(g.leader);
      g.displayTs=bucket+150000;
    }
    const byBucket=new Map();
    for(const g of groups.values()){
      if(!byBucket.has(g.bucket))byBucket.set(g.bucket,[]);
      byBucket.get(g.bucket).push(g);
    }
    return [...byBucket.values()].flatMap(gs=>gs.sort((a,b)=>strengthFraction(b.leader)-strengthFraction(a.leader)).slice(0,2));
  }
  function dominantMarkerLayout(groups,positionOf){
    // Presentation-only decluttering. Strongest family-normalized evidence wins
    // when bubble discs overlap on-screen. All original events remain in journal.
    const ordered=[...(groups||[])].sort((a,b)=>strengthFraction(b.leader)-strengthFraction(a.leader));
    const chosen=[];
    for(const g of ordered){
      const pos=positionOf(g),radius=bubbleRadius(g.leader);
      if(!pos || !Number.isFinite(pos.x)||!Number.isFinite(pos.y))continue;
      const clash=chosen.find(m=>Math.hypot(m.x-pos.x,m.y-pos.y)<(m.radius+radius)*.87);
      if(clash){clash.suppressed+=1;continue;}
      chosen.push({g,x:pos.x,y:pos.y,radius,suppressed:0});
    }
    return chosen.sort((a,b)=>a.g.endTs-b.g.endTs);
  }
  function normalizeAmtSample(source,ts,kind='OBSERVED'){
    if(!source || !(finite(ts)>0))return null;
    const sample={ts:Number(ts),source:source.source||kind,
      session_date:source.session_date||null,session_coverage:source.session_coverage||'UNKNOWN',
      profile_quality:source.profile_quality||'UNKNOWN',unallocated_volume:finite(source.unallocated_volume)||0};
    for(const k of AMT_KEYS)sample[k]=finite(source[k]);
    if(source.ib_available===false){sample.ib_high=null;sample.ib_low=null;}
    const recordedIb=source.ib_available===true ||
      (source.ib_available==null&&source.source==='OBSERVED'&&!!source.session_date);
    return AMT_KEYS.slice(0,4).some(k=>sample[k]!==null) ||
      (recordedIb&&sample.ib_high!==null&&sample.ib_low!==null)?sample:null;
  }
  function amtSamplesToSegments(samples,key,start,end,maxGapMs=45000){
    // No future samples and NO back-paint of the current VAH/VAL/VWAP into history.
    const xs=(samples||[]).filter(p=>p && p.ts<=end && p.ts>=start && finite(p[key])!==null)
      .sort((a,b)=>a.ts-b.ts);
    const segments=[];let current=[];
    for(const p of xs){
      if(current.length){const prev=current[current.length-1];
        const bothCheckpoints=prev.source==='RECOVERED_5M_CLOSE'&&p.source==='RECOVERED_5M_CLOSE';
        const allowed=bothCheckpoints?360000:maxGapMs;
        if(p.ts-prev.ts>allowed || (p.session_date&&prev.session_date&&p.session_date!==prev.session_date)){
          segments.push(current);current=[];
        }
      }
      current.push(p);
    }
    if(current.length)segments.push(current);
    return segments;
  }
  function priceResponse(e,bars,clock,thresholdPoints=1.0,requiredGeneration=null){
    // Later CLOSED 1m bar, known at the current frame. Strictly no lookahead.
    if(!e||!Number.isFinite(e.ts))return {status:'UNAVAILABLE'};
    const minStart=Math.ceil(e.ts/60000)*60000;
    const future=(bars||[]).filter(b=>b.closed===true&&b.start_ts_ms>=minStart&&
      b.start_ts_ms<=minStart+120000&&finite(b.available_ts_ms)!==null&&
      b.available_ts_ms<=clock).sort((a,b)=>a.start_ts_ms-b.start_ts_ms);
    if(!future.length)return {status:'AWAITING_LATER_1M_CLOSE'};
    const bar=future[0];
    if(requiredGeneration!==null && bar.generation!==requiredGeneration)return {status:'UNAVAILABLE_FEED_CONTINUITY'};
    if(bar.largest_gap_ms!==null && bar.largest_gap_ms>30000)return {status:'UNRELIABLE_LATER_BAR_GAP'};
    const delta=Number(bar.close)-e.price;
    if(!Number.isFinite(delta))return {status:'NO_VALID_PRICE'};
    const dir=String(e.direction||'').toUpperCase();
    const expectsUp=e.classification==='CONTINUATION_CANDIDATE'?dir==='BUY':dir==='SELL';
    const directional=delta*(expectsUp?1:-1);
    return {status:directional>=thresholdPoints?'FAVORABLE_PRICE_RESPONSE':directional<=-thresholdPoints?'ADVERSE_PRICE_RESPONSE':'MIXED_OR_FLAT',
      delta,pointsInHypothesisDirection:directional,barTs:bar.start_ts_ms,barClose:Number(bar.close),barAvailableTs:bar.available_ts_ms,
      expectedDirection:expectsUp?'UP':'DOWN',thresholdPoints};
  }
  function clusterEvents(events,windowMs=45000,priceTolerance=2.0,generationAware=false){
    // One display marker per nearby *same-class AND same-aggressor* cluster.
    // Never merge opposing pressure, even when markers overlap on screen.
    // Representative strength is the max constituent score, not a score sum.
    const groups=[];
    for(const e of [...(events||[])].sort((a,b)=>a.ts-b.ts)){
      const dir=String(e.direction||e.flow_side||'UNKNOWN').toUpperCase();
      const generation=generationAware && Number.isInteger(e._liveGeneration)?e._liveGeneration:null;
      let g=null;
      for(let i=groups.length-1;i>=0;i--){
        const c=groups[i];
        if(e.ts-c.startTs>windowMs)break;
        if((!generationAware || (generation!==null && c.generation===generation)) &&
           c.classification===e.classification&&c.dir===dir&&
           Math.abs(c.anchorPrice-e.price)<=priceTolerance){g=c;break;}
      }
      if(!g){g={classification:e.classification,dir,startTs:e.ts,anchorPrice:e.price,
        endTs:e.ts,last:e,leader:e,events:[],price:e.price,generation};groups.push(g);}
      g.events.push(e);g.endTs=e.ts;g.last=e;
      if(eventScore(e)>eventScore(g.leader))g.leader=e;
      g.price=g.leader.price;
      g.id=g.leader.id;
      g.strength=eventScore(g.leader);
    }
    return groups;
  }

  // Coalesce repeated, causally sampled region identities into observed time
  // spans. NEVER infer persistence through data gaps, retroactively fill a
  // region before first observation, or extend the last observation into NOW.
  function coalesceLiquidityHistory(history,start,end,kind='major',maxGapMs=8500){
    const samples=(history||[]).filter(x=>Number.isFinite(x.ts)&&x.ts<=end&&x.ts>=start-maxGapMs)
      .sort((a,b)=>a.ts-b.ts);
    const spans=[],open=new Map();
    for(const row of samples){
      const generation=row.generation||0;
      const seen=new Set();
      for(const r of row.regions||[]){
        if(!r||!Number.isFinite(r.low)||!Number.isFinite(r.high)||!r.id)continue;
        const key=`${kind}|${generation}|${r.side}|${r.id}`;
        if(seen.has(key))continue;seen.add(key);
        const existing=open.get(key);
        const center=(r.low+r.high)/2,oldcenter=existing?(existing.low+existing.high)/2:center;
        const width=Math.max(.1,Math.abs(r.high-r.low));
        const moved=Math.abs(center-oldcenter)>Math.max(.65,Math.min(2.0,width));
        if(existing && row.ts>=existing.lastTs && row.ts-existing.lastTs<=maxGapMs && !moved){
          existing.lastTs=row.ts;
          // A small boundary change is still observed inside this span.
          existing.low=Math.min(existing.low,r.low);
          existing.high=Math.max(existing.high,r.high);
          existing.score=Number(r.score)||0;existing.displayed_qty=Number(r.displayed_qty)||0;
          existing.replenishment_cycles=Number(r.replenishment_cycles)||0;
          existing.state=r.state||existing.state;
        }else{
          if(existing){existing.endReason='SAMPLING_GAP';spans.push(existing);}
          open.set(key,{...r,kind,generation,firstTs:row.ts,lastTs:row.ts,endReason:'OPEN_OR_LAST_OBSERVED'});
        }
      }
      // A ranked sample omitting an ID is UNKNOWN, never a confirmed removal.
      // Only a matching explicit lifecycle termination is authoritative about
      // the *zone engine's tracking lifecycle* (not exchange execution).
      const terminal=new Map((row.terminal||[]).filter(t=>
        t && ['REMOVED','CROSSED'].includes(String(t.state||'')))
        .map(t=>[`${kind}|${generation}|${t.side}|${t.id}`,String(t.state)]));
      for(const [key,sp] of open){
        if(!seen.has(key)){
          sp.endReason=sp.generation!==generation?'TRANSPORT_GAP':terminal.has(key)?'LIFECYCLE_ENDED':
            (row.sample_limited?'RANKED_OMISSION':'NOT_OBSERVED');
          sp.terminalState=terminal.get(key)||null;
          spans.push(sp);open.delete(key);
        }
      }
    }
    for(const sp of open.values())spans.push(sp);
    return spans.filter(sp=>sp.lastTs>=start && sp.firstTs<=end)
      .map(sp=>({...sp,start:Math.max(start,sp.firstTs),end:Math.min(end,sp.lastTs),
        observed_ms:Math.max(0,sp.lastTs-sp.firstTs)}));
  }
  // Price geometry is independent of the latest trade. Current-price based
  // pruning would make valid historical zones appear to follow LTP.
  function bandIsPriceVisible(r,min,max){return !!r && r.high>=min && r.low<=max;}
  function bookObservationEnd(row,next,end,sampleWindow,generation=null){
    // A display cell may never extend through a known transport reset.
    if((!next && generation!==null && (row.generation||0)!==generation) ||
       (next && (row.generation||0)!==(next.generation||0)))return row.ts;
    return Math.min(next?.ts??row.ts+sampleWindow,row.ts+sampleWindow,end);
  }
  function liquidityVisualTier(r){
    if(r?.kind==='major')return 'MAJOR';
    return String(r?.state||'').toUpperCase()==='STRONG'?'STRONG':'DEVELOPING';
  }
  function liquidityOpacity(region,maxQty=1){
    const score=clamp(Number(region?.score||0)/100,0,1);
    const quantity=Math.max(0,Number(region?.displayed_qty||0));
    const relative=maxQty>0?clamp(Math.log1p(quantity)/Math.log1p(maxQty),0,1):0;
    const tier=liquidityVisualTier(region);
    return clamp((tier==='MAJOR'?.24:tier==='STRONG'?.13:.065)+.21*score+.19*relative,
      .07,tier==='MAJOR'?.70:tier==='STRONG'?.48:.23);
  }
  function priceToRangeDistance(p,low,high){
    const v=finite(p),a=finite(low),b=finite(high);
    if(v===null||a===null||b===null)return Infinity;
    return Math.max(Math.min(a,b)-v,0,v-Math.max(a,b));
  }
  function eventLiquidityContext(e,majorHistory,restingHistory,maxAgeMs=8500,maxDistancePoints=8){
    if(!e || !(Number(e.ts)>0))return null;
    const expectedSide=String(e.direction||e.flow_side||'').toUpperCase()==='SELL'?'BID':
      String(e.direction||e.flow_side||'').toUpperCase()==='BUY'?'ASK':null;
    if(!expectedSide)return null;
    const possible=[];
    for(const [kind,history] of [['major',majorHistory],['resting',restingHistory]]){
      const eligible=(history||[]).filter(x=>x.ts<=e.ts && e.ts-x.ts<=maxAgeMs);
      const latest=eligible.length?eligible.reduce((a,b)=>a.ts>=b.ts?a:b):null;
      if(!latest)continue;
      for(const r of latest.regions||[]){
        if(r.side!==expectedSide)continue;
        const distance=priceToRangeDistance(e.price,r.low,r.high);
        if(distance<=maxDistancePoints)possible.push({...r,kind,observed_ts:latest.ts,
          age_ms:e.ts-latest.ts,distance_points:distance});
      }
    }
    possible.sort((a,b)=>a.distance_points-b.distance_points ||
      (a.kind==='major'?-1:1)-(b.kind==='major'?-1:1) || b.score-a.score);
    return possible[0]||null;
  }
  function setupObservation(setup,ts){
    if(!setup||!['WATCH','SETUP_CANDIDATE'].includes(setup.status))return null;
    const sc=setup.setup||{};
    const observedAt=finite(setup.timestamp_ms??ts),confirmed=finite(setup.trigger_confirmed_at_ms??sc.confirmed_at_ms);
    const trigger=finite(sc.trigger_level);
    if(observedAt===null||confirmed===null||trigger===null||confirmed>observedAt)return null;
    const pattern=String(sc.pattern||setup.setup_family||'UNKNOWN');
    return {id:`${pattern}:${confirmed}`,observedAt,confirmed,trigger,
      invalidation:finite(sc.risk_context?.invalidation_level??sc.risk_context?.invalidation_price),
      pattern,status:setup.status,bias:setup.directional_bias||sc.directional_bias||null,
      blockingReasons:(setup.blocking_reasons||[]).slice(0,5)};
  }
  function candleBodyWidth(interval,windowMs,plotWidth){
    const slot=plotWidth*interval/windowMs;
    return clamp(slot*(interval===300000?.55:.70),2.5,
      Math.min(interval===300000?52:29,Math.max(2.5,slot-3)));
  }
  function stabilizeDomain(previous,raw,reference,reset=false){
    if(!raw || !Number.isFinite(raw.min)||!Number.isFinite(raw.max))return {min:0,max:1};
    if(reset||!previous||!Number.isFinite(previous.min)||!Number.isFinite(previous.max))return raw;
    const span=previous.max-previous.min;
    if(span<=0)return raw;
    const ref=finite(reference);
    // Preserve vertical geometry through small per-packet candle/level moves.
    // Recenter if the price exits an inner safe corridor; do not force distant
    // DOM levels or old outliers onto the candle price axis.
    if(ref!==null && ref>=previous.min+span*.13 && ref<=previous.max-span*.13 &&
       raw.min>=previous.min-span*.06 && raw.max<=previous.max+span*.06)return previous;
    if(ref!==null && ref>=previous.min+span*.08&&ref<=previous.max-span*.08 &&
       raw.min>=previous.min-span*.28&&raw.max<=previous.max+span*.28)return previous;
    return raw;
  }
  function qualityLabel(m){
    if(!m)return 'WAITING FOR MARKET STATE';
    const ctx=m.context_status||{};
    const q=m.data_quality||{};
    const flags=[...(q.quality_flags||[])];
    for(const x of ['BOOK_STALE','FLOW_STALE','VERY_WIDE_SPREAD','WIDE_SPREAD','AMT_5M_CONTEXT_STALE']){
      if(flags.includes(x))return x;
    }
    if(['STALE','NO_SESSION_DATA'].includes(ctx.execution_1m))return 'EXECUTION '+ctx.execution_1m;
    if(ctx.major_liquidity==='STALE')return 'MAJOR LIQUIDITY STALE';
    if(flags.length)return flags.slice(0,2).join(' · ');
    return 'OBSERVATIONAL DATA · NOT SIGNALS';
  }
  class AnalystChart {
    constructor(mountId,mode='live',options={}){
      this.mode=mode;
      this.mount=typeof mountId==='string'?document.getElementById(mountId):mountId;
      if(!this.mount)throw new Error('Analyst mount missing');
      this.options=options;
      this.interval=60000;
      this.windowMs=20*60000;
      this.follow=true;
      this.manualEnd=null;
      this.show={heatmap:true,candles:true,events:true,major:true,levels:true,zones:true,confirmation:true,setups:true};
      this.eventFilter='ALL';
      this.strengthFilter='MEDIUM';
      this.directionFilter='ALL';
      this.familyVisible={ABSORPTION_CANDIDATE:true,EXHAUSTION_CANDIDATE:true,CONTINUATION_CANDIDATE:true,MIXED_OR_CONFLICTING:false};
      this.densityByInterval={60000:22,300000:12};
      this.markerLimit=22;
      this.candleOpacity=.86;
      this.heatmapIntensity=35;
      this.liquiditySmoothing='OFF';
      this.clock=null;
      this.day=null;
      this.marketState=null;
      this.researchQualityEnabled=false;
      this.researchQuality=new Map();
      this.paperObservations=new PaperObservationHistory();
      this.health=null;
      this.bookHistory=[];
      this.lastBookTs=0;
      this.liveGeneration=0;
      this.liveGenerationStartTs=null;
      // Replay history is independent of the 160-frame playback transport.
      // Map is keyed by source observation timestamp; seeks never erase it.
      this.replaySamples=new Map();
      this.closedBars={60000:new Map(),300000:new Map()};
      this.currentBars={60000:null,300000:null};
      this.events=new Map();
      this.selected=null;
      this.cursor=null;
      this.lastDrawnMarkers=[];
      this.dirty=true;
      this.lastDraw=0;
      this.lastCanvasSize=null;
      this.stableDomain=null;
      this.lastDomainClock=null;
      this.majorHistory=[];
      this.lastMajorCapture=0;
      this.setupHistory=new Map();
      this.selectedLiquidity=null;
      this.lastDrawnZones=[];
      this.restingHistory=[];
      this.lastRestingCapture=0;
      this.lastRankedCapture=0;
      this.amtTrail=new Map();
      this.lastAmtCapture=0;
      this.heatCache={key:null,canvas:null};
      this._loadPreferences();
      this._build();
      this._observe();
      this.requestDraw();
    }
    _build(){
      this.mount.innerHTML=`<div class="nf-analyst">
        <div class="nf-analyst-header">
          <div class="nf-analyst-title"><div class="nf-analyst-logo">N<span>F</span></div><div><b>ORDER FLOW ANALYST</b><small>${this.mode==='live'?'LIVE MARKET · NIFTY FUTURES':'HISTORICAL REPLAY · NIFTY FUTURES'}</small></div></div>
          <div class="nf-analyst-controls">
            <div class="nf-segments" data-group="time"><button data-time="60000" class="active">1M</button><button data-time="300000">5M</button></div>
            <button class="nf-button nf-follow active" title="Follow the current market time">${this.mode==='live'?'● LIVE FOLLOW':'● FOLLOW'}</button>
            <button class="nf-button nf-zoomout" title="Show more time">−</button><button class="nf-button nf-zoomin" title="Show less time">+</button>
            <label class="nf-window-label" title="How much market time is visible horizontally">Visible History <select class="nf-window" aria-label="Visible History"><option value="300000">5 min</option><option value="600000">10 min</option><option value="1200000" selected>20 min</option><option value="2400000">40 min</option><option value="3600000">60 min</option></select></label>
          </div>
        </div>
        <div class="nf-analyst-toolbar">
          <div class="nf-checks">
            <label title="Raw sampled 200-level BID/ASK depth. Turn off for a candles-and-zones view."><input type="checkbox" data-layer="heatmap" checked>Depth heatmap</label>
            <label class="nf-heat-intensity" title="Visual opacity of sampled red/green order-book depth only. 0% hides the heatmap; it never changes engine data.">Heatmap intensity <input type="range" class="nf-heat-intensity-range" min="0" max="100" step="5" value="35" aria-label="Heatmap intensity"><output>35%</output></label>
            <label><input type="checkbox" data-layer="candles" checked>Candles</label>
            <label><input type="checkbox" data-layer="events" checked>Event bubbles</label>
            <label><input type="checkbox" data-layer="major" checked>Major regions</label>
            <label><input type="checkbox" data-layer="levels" checked>AMT lines</label>
            <label><input type="checkbox" data-layer="zones" checked>Resting zones</label>
            <label><input type="checkbox" data-layer="confirmation" checked>Price response</label>
            <label><input type="checkbox" data-layer="setups" checked>Setup references</label>
          </div>
          <div class="nf-filter-row">
            <div class="nf-family-toggles" aria-label="Event family visibility">
              <label class="nf-family-chip" title="Absorption candidate" data-help-family="ABSORPTION_CANDIDATE"><input type="checkbox" data-family="ABSORPTION_CANDIDATE" checked aria-label="Absorption candidate"> A</label>
              <label class="nf-family-chip" title="Exhaustion candidate" data-help-family="EXHAUSTION_CANDIDATE"><input type="checkbox" data-family="EXHAUSTION_CANDIDATE" checked aria-label="Exhaustion candidate"> E</label>
              <label class="nf-family-chip" title="Continuation candidate" data-help-family="CONTINUATION_CANDIDATE"><input type="checkbox" data-family="CONTINUATION_CANDIDATE" checked aria-label="Continuation candidate"> C</label>
              <label class="nf-family-chip" title="Mixed/conflicting evidence" data-help-family="MIXED_OR_CONFLICTING"><input type="checkbox" data-family="MIXED_OR_CONFLICTING" aria-label="Mixed/conflicting evidence"> M</label>
            </div>
            <select class="nf-direction-filter" title="Aggressive flow side of visible bubbles"><option value="ALL">Both sides</option><option value="BUY">BUY flow</option><option value="SELL">SELL flow</option></select>
            <select class="nf-strength-filter" title="Event family-normalized evidence filter"><option value="ALL">All strengths</option><option value="MEDIUM" selected>Medium+</option><option value="HIGH">High only</option></select>
            <select class="nf-density-filter" title="Maximum event markers visible. Separate presets are saved for 1M and 5M."><option value="12">Low clutter · 12</option><option value="22" selected>Balanced · 22</option><option value="42">Detailed · 42</option></select>
            <label class="nf-smoothing-control" title="Display-only: draw a faint dashed bridge across brief unobserved gaps. Does not extend stored zone lifetime or hide missing observations.">Liquidity gaps <select class="nf-liquidity-smoothing" aria-label="Liquidity gap smoothing"><option value="OFF">Exact · gaps shown</option><option value="LIGHT">Light · dashed bridge</option></select></label>
            <button class="nf-reset-prefs" title="Reset saved chart display preferences to defaults" type="button">Reset view</button>
            <label class="nf-opacity-control" title="Candlestick opacity">Candles <input type="range" class="nf-candle-opacity" min="25" max="100" step="5" value="85"><output>85%</output></label>
          </div>
        </div>
        <div class="nf-analyst-main">
          <div class="nf-analyst-chart-col">
            <div class="nf-analyst-live-meta"><span class="nf-last-price">FUT —</span><span class="nf-clock">—</span><span class="nf-source-status">WAITING FOR DATA</span></div>
            <div class="nf-amt-readout">VWAP / VAH / VAL / VPOC trails appear when actual observations are available. Hover to inspect historical values.</div><div class="nf-replay-history-state" title="Replay backfill uses the completed SQLite cache. No future liquidity is displayed before its source timestamp." style="font-size:10px;color:#8396a8;padding:3px 8px;display:${this.mode==='replay'?'block':'none'}">Historical liquidity: loading recorded observations…</div>
            <div class="nf-chart-wrap" tabindex="0" aria-label="Analyst heatmap and candle chart. Drag to pan time; use wheel to zoom; select an event bubble to inspect evidence."><canvas class="nf-chart"></canvas><div class="nf-chart-empty">Waiting for in-session futures and depth data. The chart retains the last session when the market closes.</div><div class="nf-chart-hover" hidden></div></div>
            <div class="nf-chart-foot"><span><i class="nf-dot" style="background:#26dca2"></i>BUY aggressive flow <i class="nf-dot" style="background:#ff657b"></i>SELL aggressive flow · A absorption · E exhaustion · C continuation · bubble size = evidence (not reversal odds)</span><span class="nf-counts">—</span></div>
            <div class="nf-liquidity-legend"><span><i class="nf-band-swatch faint"></i>Developing displayed liquidity</span><span><i class="nf-band-swatch strong"></i>Strong displayed zone</span><span><i class="nf-band-swatch major"></i>Major multi-level candidate</span><span><i class="nf-diamond-swatch"></i>Later observed price response</span><span><i class="nf-gap-swatch uncertain"></i>Not observed / left ranked sample</span><span><i class="nf-gap-swatch terminal"></i>Explicit tracked-zone end</span><span>Bright band = displayed-liquidity evidence; length = sampled observed lifetime. Optional dashed gap bridge is NOT observed liquidity.</span></div>
            <div class="nf-readonly">A/E/C/M: Absorption / Exhaustion / Continuation / Mixed. Hover the family letters for definitions; colors represent aggressive-flow direction, not guaranteed reversal direction. Heatmap intensity is display-only. Solid amber = sampled tracked liquidity; gray break = not observed in ranked data; red end cap = explicit zone lifecycle ended (NOT a confirmed trade). Dashed smoothing bridges are display-only, not persistence evidence. Chart display preferences are stored in this browser. Historical colored trails = VWAP/VAH/VAL/VPOC observed then, not today's value painted backward. Amber bands end at the last actually observed snapshot; gaps or missing ranked observations are not interpreted as executions/removals. Strong/major levels are not guaranteed support or resistance. Red A = aggressive SELL pressure possibly absorbed by passive BID buyers; green A = aggressive BUY pressure possibly absorbed by passive ASK sellers. Diamonds = later observed response, not proof or trading signals. Setup overlays come only from Phase 7. No orders or fills.</div>
          </div>
          <div class="nf-analyst-side">
            <div class="nf-side-title">EVENT INSPECTOR <span class="nf-side-status">No selection</span></div>
            <div class="nf-selected"><div class="nf-placeholder">Select a bubble or event below to inspect its classification, location and causal evidence.</div></div>
            <div class="nf-side-title">CAUSAL EVENT JOURNAL <span class="nf-journal-count">0</span></div>
            <div class="nf-journal"></div>
            <div class="nf-context-box"><b>AUCTION / SETUP</b><div class="nf-context"><div class="nf-context-current">Waiting for engine context</div><div class="nf-context-paper"></div></div></div>
          </div>
        </div>
      </div>`;
      this.canvas=this.mount.querySelector('.nf-chart');
      this.wrap=this.mount.querySelector('.nf-chart-wrap');
      this.ctx=this.canvas.getContext('2d');
      this.mount.querySelectorAll('[data-time]').forEach(el=>el.addEventListener('click',()=>{
        this.interval=Number(el.dataset.time);
        // Keep the same price domain when toggling 1M/5M. Do not reset the
        // horizontal viewport or repeatedly rescale the chart.
        this.markerLimit=this.densityByInterval[this.interval]??22;
        this.mount.querySelector('.nf-density-filter').value=String(this.markerLimit);
        this.mount.querySelectorAll('[data-time]').forEach(x=>x.classList.toggle('active',x===el));
        this._savePreferences();this.requestDraw();
      }));
      this.followBtn=this.mount.querySelector('.nf-follow');
      this.followBtn.addEventListener('click',()=>this.setFollow(!this.follow));
      this.mount.querySelector('.nf-zoomin').addEventListener('click',()=>this.zoom(.75));
      this.mount.querySelector('.nf-zoomout').addEventListener('click',()=>this.zoom(1.35));
      this.mount.querySelector('.nf-window').addEventListener('change',e=>{
        this.windowMs=Number(e.target.value);this._syncWindowControl();this._savePreferences();this.requestDraw();
        if(this.mode==='replay'&&typeof this.options.onWindowChanged==='function')this.options.onWindowChanged();});
      this.mount.querySelector('.nf-strength-filter').addEventListener('change',e=>{
        this.strengthFilter=e.target.value;this._savePreferences();this.renderJournal();this.requestDraw();});
      this.mount.querySelectorAll('input[data-family]').forEach(el=>el.addEventListener('change',()=>{
        this.familyVisible[el.dataset.family]=el.checked;this._savePreferences();this.requestDraw();}));
      this.mount.querySelector('.nf-direction-filter').addEventListener('change',e=>{
        this.directionFilter=e.target.value;this._savePreferences();this.requestDraw();});
      this.mount.querySelector('.nf-density-filter').addEventListener('change',e=>{
        this.markerLimit=Number(e.target.value);
        this.densityByInterval[this.interval]=this.markerLimit;
        this._savePreferences();this.requestDraw();});
      this.mount.querySelector('.nf-candle-opacity').addEventListener('input',e=>{
        this.candleOpacity=clamp(Number(e.target.value)/100,.25,1);
        this.mount.querySelector('.nf-opacity-control output').textContent=Math.round(this.candleOpacity*100)+'%';
        this._savePreferences();this.requestDraw();});
      this.mount.querySelectorAll('input[data-layer]').forEach(x=>x.addEventListener('change',()=>{
        this.show[x.dataset.layer]=x.checked;this._savePreferences();this.requestDraw();}));
      this.mount.querySelector('.nf-heat-intensity-range').addEventListener('input',e=>{
        this.heatmapIntensity=clamp(Number(e.target.value),0,100);
        this.mount.querySelector('.nf-heat-intensity output').textContent=`${this.heatmapIntensity}%`;
        this._savePreferences();this.requestDraw();});
      this.mount.querySelector('.nf-liquidity-smoothing').addEventListener('change',e=>{
        this.liquiditySmoothing=e.target.value==='LIGHT'?'LIGHT':'OFF';
        this._savePreferences();this.requestDraw();});
      this.mount.querySelector('.nf-reset-prefs').addEventListener('click',()=>this.resetPreferences());
      this.mount.querySelectorAll('[data-help-family]').forEach(el=>{
        const title=EVENT_FAMILY_HELP[el.dataset.helpFamily];el.title=title;
      });
      this._syncPreferenceControls();
      this.wrap.addEventListener('wheel',e=>{e.preventDefault();this.zoom(e.deltaY>0?1.2:0.833);},{passive:false});
      this.wrap.addEventListener('pointerdown',e=>{
        if(e.button!==0)return;
        this.drag={x:e.clientX,baseEnd:this.viewEnd(),moved:false};
        this.wrap.setPointerCapture?.(e.pointerId);
      });
      this.wrap.addEventListener('pointermove',e=>{
        if(this.drag){const delta=e.clientX-this.drag.x;if(Math.abs(delta)>4){this.drag.moved=true;this.setFollow(false);this.manualEnd=this.drag.baseEnd - delta/Math.max(1,this.wrap.clientWidth-98)*this.windowMs;this.requestDraw();}}
        else this.hover(e);
      });
      this.wrap.addEventListener('pointerup',e=>{
        if(this.drag && !this.drag.moved)this.clickBubble(e);
        const wasPanned=!!this.drag?.moved;
        this.drag=null;
        if(wasPanned&&this.mode==='replay'&&typeof this.options.onWindowChanged==='function')this.options.onWindowChanged();
        this.wrap.releasePointerCapture?.(e.pointerId);
      });
      this.wrap.addEventListener('pointercancel',()=>{this.drag=null;});
      this.wrap.addEventListener('pointerleave',()=>{this.mount.querySelector('.nf-chart-hover').hidden=true;this.renderLevelReadout();});
      this.wrap.addEventListener('keydown',e=>{
        if(e.key==='ArrowLeft'||e.key==='ArrowRight'){
          this.setFollow(false);this.manualEnd=this.viewEnd()+(e.key==='ArrowLeft'?-1:1)*this.interval;e.preventDefault();this.requestDraw();
          if(this.mode==='replay'&&typeof this.options.onWindowChanged==='function')this.options.onWindowChanged();
        }
      });
    }
    _loadPreferences(){
      try{
        if(typeof window==='undefined'||!window.localStorage)return;
        const p=sanitizeChartPreferences(JSON.parse(window.localStorage.getItem(PREF_KEY)||'null'));
        if(!p)return;
        if(p.interval)this.interval=p.interval;
        if(p.windowMs)this.windowMs=p.windowMs;
        if(p.heatmapIntensity!==undefined)this.heatmapIntensity=p.heatmapIntensity;
        if(p.liquiditySmoothing)this.liquiditySmoothing=p.liquiditySmoothing;
        if(p.candleOpacity!==undefined)this.candleOpacity=p.candleOpacity;
        if(p.strengthFilter)this.strengthFilter=p.strengthFilter;
        if(p.directionFilter)this.directionFilter=p.directionFilter;
        Object.assign(this.show,p.show||{});
        Object.assign(this.familyVisible,p.familyVisible||{});
        Object.assign(this.densityByInterval,p.densityByInterval||{});
        this.markerLimit=this.densityByInterval[this.interval];
      }catch(_){/* Private browsing / disabled storage: use defaults. */}
    }
    _savePreferences(){
      try{
        if(typeof window==='undefined'||!window.localStorage)return;
        window.localStorage.setItem(PREF_KEY,JSON.stringify({
          version:1,interval:this.interval,windowMs:this.windowMs,
          heatmapIntensity:this.heatmapIntensity,liquiditySmoothing:this.liquiditySmoothing,
          candleOpacity:this.candleOpacity,strengthFilter:this.strengthFilter,
          directionFilter:this.directionFilter,densityByInterval:this.densityByInterval,
          familyVisible:this.familyVisible,show:this.show
        }));
      }catch(_){/* Browser storage is optional; chart must keep running. */}
    }
    _syncWindowControl(){
      const picker=this.mount?.querySelector('.nf-window');if(!picker)return;
      const custom=picker.querySelector('option[data-custom]');
      if(custom)custom.remove();
      if(!WINDOW_CHOICES.includes(this.windowMs)){
        const option=document.createElement('option');option.dataset.custom='true';
        option.value=String(this.windowMs);
        option.textContent=`Custom · ${Math.round(this.windowMs/60000)} min`;
        picker.appendChild(option);
      }
      picker.value=String(this.windowMs);
    }
    _syncPreferenceControls(){
      if(!this.mount)return;
      this.mount.querySelectorAll('[data-time]').forEach(x=>x.classList.toggle('active',Number(x.dataset.time)===this.interval));
      this._syncWindowControl();
      this.mount.querySelector('.nf-density-filter').value=String(this.densityByInterval[this.interval]);
      this.mount.querySelector('.nf-direction-filter').value=this.directionFilter;
      this.mount.querySelector('.nf-strength-filter').value=this.strengthFilter;
      this.mount.querySelector('.nf-candle-opacity').value=String(Math.round(this.candleOpacity*100));
      this.mount.querySelector('.nf-opacity-control output').textContent=Math.round(this.candleOpacity*100)+'%';
      this.mount.querySelector('.nf-heat-intensity-range').value=String(this.heatmapIntensity);
      this.mount.querySelector('.nf-heat-intensity output').textContent=this.heatmapIntensity+'%';
      this.mount.querySelector('.nf-liquidity-smoothing').value=this.liquiditySmoothing;
      this.mount.querySelectorAll('input[data-layer]').forEach(el=>{el.checked=this.show[el.dataset.layer]!==false;});
      this.mount.querySelectorAll('input[data-family]').forEach(el=>{el.checked=this.familyVisible[el.dataset.family]===true;});
      this.markerLimit=this.densityByInterval[this.interval];
    }
    resetPreferences(){
      this.interval=60000;this.windowMs=1200000;this.show={heatmap:true,candles:true,events:true,major:true,levels:true,zones:true,confirmation:true,setups:true};
      this.eventFilter='ALL';this.strengthFilter='MEDIUM';this.directionFilter='ALL';
      this.familyVisible={ABSORPTION_CANDIDATE:true,EXHAUSTION_CANDIDATE:true,CONTINUATION_CANDIDATE:true,MIXED_OR_CONFLICTING:false};
      this.densityByInterval={60000:22,300000:12};this.markerLimit=22;
      this.candleOpacity=.86;this.heatmapIntensity=35;this.liquiditySmoothing='OFF';
      try{if(typeof window!=='undefined')window.localStorage?.removeItem(PREF_KEY);}catch(_){}
      this._syncPreferenceControls();this.renderJournal();this.requestDraw();
    }
    _observe(){
      if(typeof ResizeObserver!=='undefined'){
        this.observer=new ResizeObserver(()=>this.requestDraw());this.observer.observe(this.wrap);
      }else if(typeof window!=='undefined')window.addEventListener('resize',()=>this.requestDraw());
    }
    setFollow(value){
      this.follow=!!value;if(this.follow)this.manualEnd=null;
      this.followBtn.classList.toggle('active',this.follow);
      this.followBtn.textContent=this.follow?(this.mode==='live'?'● LIVE FOLLOW':'● FOLLOW'):'Ⅱ VIEW PAUSED';
      this.requestDraw();
    }
    zoom(factor){
      const end=this.viewEnd();this.windowMs=clamp(Math.round(this.windowMs*factor),2*60000,90*60000);
      if(!this.follow)this.manualEnd=end;
      this._syncWindowControl();this._savePreferences();this.requestDraw();
      if(this.mode==='replay'&&typeof this.options.onWindowChanged==='function')this.options.onWindowChanged();
    }
    viewEnd(){
      if(!this.follow)return Number(this.manualEnd??this.clock??Date.now());
      const ts=Number(this.clock||Date.now());
      // Follow market time continuously. An interval-half-width lead keeps the
      // developing candle in view without jumping the whole axis at a 5M close.
      return ts+this.interval*.5+this.windowMs*.035;
    }
    _checkDay(ts){
      if(!ts)return;
      const d=new Date(Number(ts)).toLocaleDateString('en-CA',{timeZone:'Asia/Kolkata',year:'numeric',month:'2-digit',day:'2-digit'});
      if(this.day && this.day!==d && this.mode==='live'){
        this.closedBars[60000].clear();this.closedBars[300000].clear();this.currentBars={60000:null,300000:null};
        this.bookHistory=[];this.lastBookTs=0;this.events.clear();this.selected=null;
        this.liveGenerationStartTs=null;
        this.majorHistory=[];this.lastMajorCapture=0;this.restingHistory=[];this.lastRestingCapture=0;this.lastRankedCapture=0;
        this.setupHistory.clear();this.selectedLiquidity=null;
        this.amtTrail.clear();this.lastAmtCapture=0;this.heatCache.key=null;
        this.stableDomain=null;this.lastDomainClock=null;
        this.renderJournal();this.renderSelection();
      }
      this.day=d;
    }
    onHealth(h){this.health=h;this.requestDraw();}
    onPaperObservations(message){
      if(this.mode!=='live')return;
      if(!this.paperObservations)this.paperObservations=new PaperObservationHistory();
      this.paperObservations.ingest(message.type==='paper_observation'?[message]:message.observations);
      this.renderContext();
    }
    paperObservationHtml(){
      return paperObservationHtml(this.paperObservations?.asOf(this.mode==='live'?Infinity:this.paperObservationClock)||[]);
    }
    presentPaperObservations(element){
      const html=this.paperObservationHtml();
      // Market-state ticks must not collapse an expanded historical record.
      if(element.paperObservationMarkup!==html){element.innerHTML=html;element.paperObservationMarkup=html;}
      return Boolean(html);
    }
    resetLiveFeed(newSession=false){
      if(this.mode!=='live')return;
      // These arrays contain observed history, not current engine state. Keep
      // them through transport loss; IDs can restart in the recovered engine.
      this.liveGeneration=(this.liveGeneration||0)+1;
      this.liveGenerationStartTs=null;
      this.marketState=null;this.currentBars={60000:null,300000:null};
      this.closedBars[60000].clear();this.closedBars[300000].clear();
      this.amtTrail.clear();this.lastAmtCapture=0;
      if(newSession){this.events.clear();this.selected=null;}
      this.setupHistory.clear();
      this.selectedLiquidity=null;this.lastDrawnMarkers=[];this.lastDrawnZones=[];this.lastDrawnGaps=[];
      this.lastMajorCapture=0;this.lastRestingCapture=0;this.lastRankedCapture=0;
      this.heatCache.key=null;
      this.renderJournal();this.renderSelection();this.requestDraw();
    }
    onTrade(t){
      const ts=finite(t.ts ?? t.timestamp_ms);
      const price=finite(t.ltp);
      if(!ts||ts<1e12||price===null)return;
      this._checkDay(ts);
      // Fallback candles only until upstream execution context confirms them.
      // The fallback itself never marks a candle closed merely because wall time passes.
      if(!this.currentBars[60000])this.currentBars[60000]=normalizeBar({start_ts_ms:barStart(ts,60000),open:price,high:price,low:price,close:price,closed:false},60000,ts);
      const current=this.currentBars[60000];
      const start=barStart(ts,60000);
      if(current && start>current.start_ts_ms){
        // Do NOT finalize a fallback bar as engine truth; engine supplies closed bars.
        this.currentBars[60000]=normalizeBar({start_ts_ms:start,open:price,high:price,low:price,close:price,closed:false},60000,ts);
      }else if(current && start===current.start_ts_ms){
        current.high=Math.max(current.high,price);current.low=Math.min(current.low,price);current.close=price;
      }
      if(!this.clock || ts>=this.clock)this.clock=ts;
      this.requestDraw();
    }
    onBook(book){
      if(!book)return;
      const ts=finite(book.ts??book.timestamp_ms);
      if(Array.isArray(book.history) && Array.isArray(book.history_ts)){
        const rows=book.history.map((levels,i)=>({ts:finite(book.history_ts[i]),levels:normalizeLevels(levels)}));
        for(const r of rows)this._appendBook(r);
      }else if(Array.isArray(book.levels) && ts)this._appendBook({ts,levels:normalizeLevels(book.levels)});
      if(!this.clock && ts)this.clock=ts;
      this.requestDraw();
    }
    _appendBook(row){
      if(!row?.ts||row.ts<=this.lastBookTs||!row.levels?.length)return;
      // Approx. 1 heatmap column per 1 second; chart drawing remains throttled.
      if(this.bookHistory.length && row.ts-this.lastBookTs<1000)return;
      this.bookHistory.push({...row,generation:this.liveGeneration||0});this.lastBookTs=row.ts;
      if(this.bookHistory.length>5000)this.bookHistory.splice(0,this.bookHistory.length-5000);
    }
    seedLiveBars(payload){
      if(!payload || payload.type!=='analyst_candles')return;
      for(const b of payload.bars||[]){
        if(!this.closedBars[60000].has(b.start_ts_ms))mergeCandle(this.closedBars[60000],b,60000,b.end_ts_ms);
      }
      // Do not overwrite a newer developing current candle with an older HTTP response.
      const c=normalizeBar(payload.current_bar,60000,payload.last_input_ts_ms);
      if(c && (!this.currentBars[60000]||c.start_ts_ms>=this.currentBars[60000].start_ts_ms))this.currentBars[60000]=c;
      for(const b of payload.bars_5m||[])mergeCandle(this.closedBars[300000],b,300000,b.end_ts_ms);
      const c5=normalizeBar(payload.current_bar_5m,300000,payload.last_input_ts_5m);
      if(c5 && (!this.currentBars[300000]||c5.start_ts_ms>=this.currentBars[300000].start_ts_ms))this.currentBars[300000]=c5;
      this.requestDraw();
    }
    onMarketState(m){
      if(!m)return;
      const ts=finite(m.timestamp_ms);
      if(!ts)return;
      this._checkDay(ts);
      if(this.mode==='live' && this.liveGenerationStartTs===null)this.liveGenerationStartTs=ts;
      // Replay seek may be backward. Live accepts only advancing snapshots.
      if(this.mode==='live' && this.marketState && ts<Number(this.marketState.timestamp_ms||0))return;
      this.marketState=m;
      const ex=m.execution_1m||{},amt=m.amt_5m||{};
      // Outside market hours, an HTTP/WS market-state snapshot can be stamped NOW
      // even though the last futures observation was at 15:29. Anchor the live
      // chart to the last *observed* execution packet, not the server clock.
      const lastObserved=finite(ex.timestamp_ms);
      this.clock=this.mode==='live' && lastObserved!==null && lastObserved>1e12
        ?Math.min(ts,lastObserved):ts;
      if(ex.last_completed_bar){
        const start=finite(ex.last_completed_bar.start_ts_ms);
        const generation=this.mode==='live' && start!==null && start>=this.liveGenerationStartTs
          ?this.liveGeneration:null;
        mergeCandle(this.closedBars[60000],{...ex.last_completed_bar,generation},60000,ts);
      }
      const current1=normalizeBar(ex.current_bar,60000,ts);
      if(current1 && (!this.currentBars[60000]||current1.start_ts_ms>=this.currentBars[60000].start_ts_ms))this.currentBars[60000]=current1;
      for(const b of amt.recent_completed_bars||[])mergeCandle(this.closedBars[300000],b,300000,ts);
      if(amt.last_completed_bar)mergeCandle(this.closedBars[300000],amt.last_completed_bar,300000,ts);
      const current5=normalizeBar(amt.current_bar,300000,ts);
      if(current5 && (!this.currentBars[300000]||current5.start_ts_ms>=this.currentBars[300000].start_ts_ms))this.currentBars[300000]=current5;
      this.captureAmtSample(amt,finite(amt.timestamp_ms)??lastObserved??ts);
      this.captureMajor(m.major_liquidity,ts);
      this.captureResting(m,ts);
      this.captureSetup(m.setup_v1,ts);
      if(this.selected)this.renderSelection();
      this.renderContext();this.renderLevelReadout();this.requestDraw();
    }
    captureAmtSample(context,ts){
      if(!context || context.available!==true || context.status!=='AVAILABLE')return false;
      const entry=normalizeAmtSample(context,ts);
      if(!entry)return false;
      const last=this.lastAmtCapture;
      if(last && entry.ts<=last)return false;
      if(last && entry.ts-last<15000)return false;
      this.amtTrail.set(entry.ts,entry);this.lastAmtCapture=entry.ts;
      if(this.amtTrail.size>2400){const old=[...this.amtTrail.keys()].sort((a,b)=>a-b);old.slice(0,old.length-2400).forEach(k=>this.amtTrail.delete(k));}
      this.requestDraw();return true;
    }
    seedAmtLevels(payload,replace=false){
      const rows=Array.isArray(payload)?payload:payload?.points;
      if(!Array.isArray(rows))return;
      if(replace){this.amtTrail.clear();this.lastAmtCapture=0;}
      for(const src of rows){
        const p=normalizeAmtSample(src,src.ts,src.source);
        if(!p)continue;
        if(this.day && p.session_date && p.session_date!==this.day)continue;
        const existing=this.amtTrail.get(p.ts);
        if(!existing || (existing.source!=='OBSERVED'&&p.source==='OBSERVED'))this.amtTrail.set(p.ts,p);
      }
      const keys=[...this.amtTrail.keys()].sort((a,b)=>a-b);
      keys.slice(0,Math.max(0,keys.length-2400)).forEach(k=>this.amtTrail.delete(k));
      this.lastAmtCapture=Math.max(0,...this.amtTrail.keys());
      this.requestDraw();
    }
    levelAt(ts){
      const target=Math.min(Number(ts||0),Number(this.clock||0));
      const series=[...this.amtTrail.values()].filter(p=>p.ts<=target).sort((a,b)=>a.ts-b.ts);
      return series.length?series[series.length-1]:null;
    }
    renderLevelReadout(hoverTs=null){
      const target=hoverTs??this.clock;
      const p=this.levelAt(target);
      const el=this.mount.querySelector('.nf-amt-readout');
      if(!el)return;
      const stale=!hoverTs&&p&&Number(this.clock)-p.ts>45000;
      el.textContent=p?`${hoverTs?'HISTORICAL CURSOR':stale?'HISTORICAL / STALE':'LATEST OBSERVED'} ${timeText(p.ts)} · ${p.profile_quality==='REPLAY_APPROXIMATE_PARTIAL'?'REPLAY APPROXIMATE / PROFILE INCOMPLETE':'OBSERVED PACKET PROFILE'} · VWAP ${formatPrice(p.vwap)} · VAH ${formatPrice(p.vah)} · VAL ${formatPrice(p.val)} · VPOC ${formatPrice(p.vpoc)} · IB H ${formatPrice(p.ib_high)} · IB L ${formatPrice(p.ib_low)} · ${p.source==='RECOVERED_5M_CLOSE'?'5M close checkpoint':'observed trail'}${p.session_coverage==='PARTIAL'?' · PARTIAL COVERAGE':''}`
        :'No observed AMT level history yet. Historical values are never fabricated.';
    }
    visibleAmtTrail(start,end){
      const clock=Number(this.clock||0);
      return [...this.amtTrail.values()].filter(p=>p.ts<=clock&&p.ts>=start-60000&&p.ts<=end)
        .sort((a,b)=>a.ts-b.ts);
    }
    onEvents(rows,replace=false,historical=false){
      const previous=replace?new Map(this.events):this.events;
      if(replace)this.events.clear();
      for(const raw of rows||[]){
        const e=normalizeEvent(raw);
        if(!e)continue;
        if(this.mode==='live'){
          const known=previous.get(e.id);
          e._liveGeneration=known ? known._liveGeneration : historical ? null : (this.liveGeneration||0);
        }
        this.events.set(e.id,e);
      }
      if(this.events.size>1500){const xs=[...this.events.values()].sort((a,b)=>b.ts-a.ts).slice(0,1500);this.events=new Map(xs.map(e=>[e.id,e]));}
      this.renderJournal();if(this.selected)this.renderSelection();this.requestDraw();
    }
    onEvent(e){this.onEvents([e],false);}
    eventPriceResponse(e,bars,clock){
      if(this.mode!=='live')return priceResponse(e,bars,clock);
      if(e?._liveGeneration===null || e?._liveGeneration===undefined ||
         e._liveGeneration!==(this.liveGeneration||0))return {status:'UNAVAILABLE_FEED_CONTINUITY'};
      return priceResponse(e,bars,clock,1.0,e._liveGeneration);
    }
    setReplayLoaded({events,candles_1m,candles_5m,amt_levels}={}){
      this.researchQualityEnabled=false;this.researchQuality=new Map();
      this.paperObservations=new PaperObservationHistory();this.paperObservationClock=0;
      this.closedBars[60000].clear();this.closedBars[300000].clear();
      this.currentBars={60000:null,300000:null};
      this.onEvents(events||[],true);
      this.day=null;this.amtTrail.clear();this.lastAmtCapture=0;
      this.seedAmtLevels(amt_levels||[],true);
      for(const b of candles_1m||[])mergeCandle(this.closedBars[60000],b,60000,b.available_ts_ms);
      for(const b of candles_5m||[])mergeCandle(this.closedBars[300000],b,300000,b.available_ts_ms);
      this.bookHistory=[];this.lastBookTs=0;this.marketState=null;this.clock=null;this.selected=null;
      this.majorHistory=[];this.lastMajorCapture=0;this.restingHistory=[];this.lastRestingCapture=0;this.lastRankedCapture=0;
      this.setupHistory.clear();this.selectedLiquidity=null;
      this.replaySamples.clear();this.lastReplayFrameTs=undefined;this.latestReplaySampleTs=-Infinity;this.heatCache.key=null;
      this.stableDomain=null;this.lastDomainClock=null;
      this.setFollow(true);this.renderSelection();this.requestDraw();
    }
    setReplayQuality(decisions=[],enabled=false){
      if(this.mode!=='replay')return;
      this.researchQualityEnabled=!!enabled;
      this.researchQuality=new Map((Array.isArray(decisions)?decisions:[])
        .filter(row=>row&&row.plan_id&&Number(row.signal_ts_ms)<=Number(this.clock||0))
        .map(row=>[row.plan_id,row]));
      this.renderContext();
    }
    // Convert either a full prepared frame or a compact, read-only backfill
    // response to one causal presentation observation. No future timestamp is
    // inferred or extended. Source data is never modified.
    _compactReplayFrame(f){
      const ts=finite(f?.ts);
      if(!ts)return null;
      const m=f.market_state||f;
      return {ts, zones:Array.isArray(f.zones)?f.zones:[],
        major_liquidity:m.major_liquidity||null,
        nearest_bid_zone:m.nearest_bid_zone||null,
        nearest_ask_zone:m.nearest_ask_zone||null,
        data_quality:m.data_quality||null,setup_v1:m.setup_v1||null,
        futures:finite(m.futures),
        levels:Array.isArray(f.levels)?f.levels:(f.book?.levels||[])};
    }
    // Replay does not rebuild its history from the sliding WebSocket window.
    // Exact old timestamps stay in replaySamples when playing or seeking.
    ingestReplayHistory(rows=[]){
      if(this.mode!=='replay')return 0;
      let added=0;
      for(const raw of rows){
        const item=this._compactReplayFrame(raw);if(!item)continue;
        const existing=this.replaySamples.get(item.ts);
        if(existing){
          // A compact backfill can hold the ranked-zone observation when a
          // shorter transport preview omitted it. Prefer richer evidence,
          // never invent it or duplicate this timestamp.
          const richer=(item.zones.length>existing.zones.length ||
            (item.levels.length>existing.levels.length));
          if(!richer)continue;
        }
        this.replaySamples.set(item.ts,item);
        this.latestReplaySampleTs=Math.max(this.latestReplaySampleTs??-Infinity,item.ts);added++;
      }
      if(!added)return 0;
      this._rebuildReplayVisualHistory();
      return added;
    }
    replayHistoryStatus(text){
      const el=this.mount.querySelector('.nf-replay-history-state');
      if(el)el.textContent=text;
    }
    _rebuildReplayVisualHistory(){
      this.majorHistory=[];this.restingHistory=[];this.bookHistory=[];
      this.lastMajorCapture=0;this.lastRestingCapture=0;this.lastRankedCapture=0;this.lastBookTs=0;
      this.setupHistory.clear();
      const samples=[...this.replaySamples.values()].sort((a,b)=>a.ts-b.ts);
      for(const f of samples){
        this.captureMajor(f.major_liquidity,f.ts,true);
        if(f.zones.length)this.onZoneSnapshot({ts:f.ts,zones:f.zones,mid:f.futures},true);
        else this.captureResting(f,f.ts,true);
        this.captureSetup(f.setup_v1,f.ts);
        if(f.levels.length){
          const levels=normalizeLevels(f.levels);
          if(levels.length){this.bookHistory.push({ts:f.ts,levels});this.lastBookTs=f.ts;}
        }
      }
      // Keep more than the longest 60-minute visible history (at 2.5s
      // spacing) and do not reset on seek. Bound memory for full-day sessions.
      if(this.replaySamples.size>4500){
        const remove=[...this.replaySamples.keys()].sort((a,b)=>a-b).slice(0,this.replaySamples.size-4500);
        for(const k of remove)this.replaySamples.delete(k);
      }
      this.heatCache.key=null;
      if(this.selected)this.renderSelection();
      this.requestDraw();
    }
    setReplayFrame(frame,windowFrames,delivery={}){
      if(!frame)return;
      const ts=finite(frame.ts);if(!ts)return;
      this.clock=ts;
      if(!this.paperObservations)this.paperObservations=new PaperObservationHistory();
      this.paperObservationClock=finite(delivery.paper_observations_as_of_ms)??ts;
      this.paperObservations.ingest(Array.isArray(delivery.paper_observations)?delivery.paper_observations:
        (frame.paper_observations||[]),{replace:true,asOf:this.paperObservationClock});
      this.marketState=frame.market_state||null;
      if(!this.amtTrail.size)this.captureAmtSample(frame.market_state?.amt_5m,Number(frame.market_state?.amt_5m?.timestamp_ms||ts));
      this.currentBars[60000]=normalizeBar(frame.market_state?.execution_1m?.current_bar,60000,ts);
      this.currentBars[300000]=normalizeBar(frame.market_state?.amt_5m?.current_bar,300000,ts);
      // Sparse preview immediately after seek; the independent compact HTTP
      // history fills the full visible range, including older price levels.
      // Import sparse past frames only on a jump, not at every playback tick.
      const oldClock=this.lastReplayFrameTs;
      const jumped=oldClock!==undefined && (ts<oldClock-1000 || ts-oldClock>15_000);
      this.lastReplayFrameTs=ts;
      if(jumped && Array.isArray(windowFrames)){
        const sparse=[];let prior=-Infinity;
        for(const f of windowFrames){const when=finite(f?.ts);if(when!==null&&when<=ts&&when-prior>=2500){sparse.push(f);prior=when;}}
        this.ingestReplayHistory(sparse);
      }
      const prior=this.latestReplaySampleTs;
      if(!Number.isFinite(prior) || (ts>prior&&ts-prior>=2500) || jumped){
        this.ingestReplayHistory([frame]);
      }
      if(this.selected)this.renderSelection();
      this.renderJournal();this.renderContext();this.renderLevelReadout();this.requestDraw();
    }
    visibleEvents(){const clock=Number(this.clock||0);return [...this.events.values()].filter(e=>e.ts<=clock&&
      (!this.eventFilter||this.eventFilter==='ALL'||e.classification===this.eventFilter)&&
      (!this.strengthFilter||this.strengthFilter==='ALL'||strengthFraction(e)>=(this.strengthFilter==='HIGH'?.78:.53)))
      .sort((a,b)=>a.ts-b.ts);}
    visibleCandles(){
      const clock=Number(this.clock||0),interval=this.interval;
      const closed=visibleBars([...this.closedBars[interval].values()],clock,interval);
      const current=this.currentBars[interval];
      if(current && current.start_ts_ms<=clock && !current.closed && (!closed.length || closed.at(-1).start_ts_ms!==current.start_ts_ms))closed.push(current);
      return closed.sort((a,b)=>a.start_ts_ms-b.start_ts_ms);
    }
    captureMajor(m,ts,replay=false){
      if(!m||m.available!==true||m.status!=='AVAILABLE'||!Number.isFinite(ts))return;
      if(!Array.isArray(m.setup_candidate_regions)&&!Array.isArray(m.regions))return;
      if(!replay && this.lastMajorCapture && ts-this.lastMajorCapture<2500)return;
      const src=m.setup_candidate_regions||m.regions;
      const regions=src.filter(r=>r.major_candidate&&finite(r.lower_price)!==null&&finite(r.upper_price)!==null)
        .map(r=>({id:String(r.region_id),side:r.side,low:Number(r.lower_price),high:Number(r.upper_price),
          score:finite(r.weighted_zone_score)||0,displayed_qty:finite(r.displayed_qty)||0,
          replenishment_cycles:finite(r.replenishment_cycles_sum)||0,state:'MAJOR_CANDIDATE'})).slice(0,24);
      if(this.majorHistory.at(-1)?.ts===ts)return;
      this.majorHistory.push({ts,regions,generation:this.liveGeneration||0});this.lastMajorCapture=ts;
      if(this.majorHistory.length>3600)this.majorHistory.splice(0,this.majorHistory.length-3600);
    }
    captureResting(m,ts,replay=false){
      if(!m||!Number.isFinite(ts)||m.data_quality?.source_status?.book!=='FRESH')return;
      // Once ranked-zone samples are flowing, don't interleave them with
      // nearest-only MarketState snapshots; doing so would fake disappearances.
      if(!replay&&this.lastRankedCapture&&ts-this.lastRankedCapture<8500)return;
      if(!replay&&this.lastRestingCapture&&ts-this.lastRestingCapture<2500)return;
      const zones=[m.nearest_bid_zone,m.nearest_ask_zone]
        .filter(z=>z&&['STRONG','DEVELOPING'].includes(z.state)&&finite(z.price)!==null)
        .map(z=>({id:String(z.zone_id??z.price),side:z.side,
          low:Number(z.price)-.10,high:Number(z.price)+.10,score:finite(z.score)||0,
          displayed_qty:finite(z.current_qty)||0,replenishment_cycles:finite(z.replenishment_cycles)||0,
          state:z.state}));
      this.restingHistory.push({ts,regions:zones,generation:this.liveGeneration||0});this.lastRestingCapture=ts;
      if(this.restingHistory.length>3600)this.restingHistory.splice(0,this.restingHistory.length-3600);
    }
    // Ranked/resting liquidity source (display capped by existing endpoint).
    // It is a richer observational source than only nearest_bid/ask. A zone
    // exiting the ranked response is not evidence of execution or removal.
    onZoneSnapshot(payload,replay=false){
      const ts=finite(payload?.ts??payload?.timestamp_ms);
      if(ts===null || ts<=0||!Array.isArray(payload?.zones))return false;
      if(this.mode==='live'&&this.lastRestingCapture&&ts<=this.lastRestingCapture)return false;
      if(!replay&&this.lastRestingCapture&&ts-this.lastRestingCapture<2500)return false;
      const reference=finite(payload.mid??this.marketState?.futures);
      const rows=payload.zones.filter(z=>
        ['STRONG','DEVELOPING'].includes(z.state)&&finite(z.price)!==null&&finite(z.current_qty)>0)
        .sort((a,b)=>{
          const da=reference===null?0:Math.abs(Number(a.price)-reference);
          const db=reference===null?0:Math.abs(Number(b.price)-reference);
          return da-db || Number(b.score||0)-Number(a.score||0);
        })
        .slice(0,34)
        .map(z=>({id:String(z.zone_id??z.price),side:z.side,low:Number(z.price)-.10,
          high:Number(z.price)+.10,score:finite(z.score)||0,
          displayed_qty:finite(z.current_qty)||0,replenishment_cycles:finite(z.replenishment_cycles)||0,
          state:z.state}));
      const prev=this.restingHistory.at(-1);
      if(prev?.ts===ts)return false;
      const terminal=payload.zones.filter(z=>['REMOVED','CROSSED'].includes(String(z.state||'')) &&
        (z.zone_id!=null) && ['BID','ASK'].includes(String(z.side||'')))
        .map(z=>({id:String(z.zone_id),side:z.side,state:z.state}));
      this.restingHistory.push({ts,regions:rows,terminal,sample_limited:true,generation:this.liveGeneration||0});
      this.lastRestingCapture=ts;this.lastRankedCapture=ts;
      if(this.restingHistory.length>3600)this.restingHistory.splice(0,this.restingHistory.length-3600);
      this.requestDraw();return true;
    }
    captureSetup(s,ts){
      const entry=setupObservation(s,ts);
      if(!entry)return false;
      const prev=this.setupHistory.get(entry.id);
      // Promotion can update WATCH, but later NO_SETUP never rewrites history.
      if(!prev || (prev.status==='WATCH'&&entry.status==='SETUP_CANDIDATE'))this.setupHistory.set(entry.id,entry);
      if(this.setupHistory.size>180){const keys=[...this.setupHistory.keys()];keys.slice(0,keys.length-180).forEach(k=>this.setupHistory.delete(k));}
      return true;
    }
    visibleRestingSpans(start,end){
      return coalesceLiquidityHistory(this.restingHistory,start,Math.min(end,Number(this.clock||end)),'resting');
    }
    visibleMajorSpans(start,end){
      return coalesceLiquidityHistory(this.majorHistory,start,Math.min(end,Number(this.clock||end)),'major');
    }
    selectedEventLiquidity(){
      const e=this.selected?this.events.get(this.selected):null;
      const current=rows=>this.mode==='live'?rows.filter(r=>(r.generation||0)===(this.liveGeneration||0)):rows;
      return e?eventLiquidityContext(e,current(this.majorHistory),current(this.restingHistory)):null;
    }
    visibleBubbleClusters(start,end){
      const events=this.visibleEvents().filter(e=>e.ts>=start&&e.ts<=end&&
        this.familyVisible[e.classification]!==false &&
        (this.directionFilter==='ALL'||String(e.direction||e.flow_side||'').toUpperCase()===this.directionFilter));
      return timeframeClusters(events,this.interval,this.mode==='live');
    }
    responseMarker(group,response,x,y){
      return {x,y,radius:9,id:group.last.id,group,kind:'response',response};
    }
    renderJournal(){
      const events=this.visibleEvents().slice(-70).reverse();
      this.mount.querySelector('.nf-journal-count').textContent=String(events.length)+(this.mode==='replay'?' visible':' recent');
      const journal=this.mount.querySelector('.nf-journal');
      const observed=[...this.events.values()].some(e=>e.ts<=Number(this.clock||0));
      const amt=this.marketState?.amt_5m||{};
      const emptyReason=observed?'No candidate events pass the selected strength filter at this time.'
        :amt.volume_status==='UNKNOWN'
          ?`No finalized candidate events as of this time. Futures volume lineage UNKNOWN (${safeText(Array.isArray(amt.volume_reasons)?amt.volume_reasons.join(', ')||'unavailable':'unavailable')}); classified flow is unavailable.`
          :'No finalized candidate events within the observed session.';
      journal.innerHTML=events.length?events.map(e=>{
        const type=TYPES[e.classification];const selected=this.selected===e.id?' selected':'';
        return `<button class="nf-event-row${selected}" data-nf-event="${safeText(e.id)}"><span class="nf-event-glyph ${type.css} ${String(e.direction||'').toLowerCase()}">${type.short}</span><span><b>${safeText(type.name)}</b><small>${timeText(e.ts)} · ${formatPrice(e.price)} · ${safeText(e.direction||'—')} · ${eventScore(e).toFixed(0)}/${MAX_SCORES[e.classification]||'—'} ${strengthBand(e)}</small></span></button>`;
      }).join(''):`<div class="nf-placeholder">${emptyReason}</div>`;
      journal.querySelectorAll('[data-nf-event]').forEach(b=>b.addEventListener('click',()=>this.selectEvent(b.dataset.nfEvent)));
    }
    selectEvent(id){
      const ev=this.events.get(String(id));if(!ev || ev.ts>Number(this.clock||0))return;
      this.selected=ev.id;
      if(!this.selectedCluster||!this.selectedCluster.events.some(x=>x.id===ev.id))this.selectedCluster=null;
      this.setFollow(false);
      const focusTs=this.selectedCluster?.events?.some(x=>x.id===ev.id)?this.selectedCluster.endTs:ev.ts;
      this.manualEnd=focusTs + this.windowMs*.72;
      this.renderSelection();this.renderJournal();this.requestDraw();
      if(this.mode==='replay'&&typeof this.options.onSeekEvent==='function')this.options.onSeekEvent(focusTs);
    }
    renderSelection(){
      const e=this.selected?this.events.get(this.selected):null;
      const box=this.mount.querySelector('.nf-selected');
      if(e&&this.mode==='replay'&&e.ts>Number(this.clock||0)){
        box.textContent='Selected event has not occurred at the current replay timestamp.';
        return;
      }
      this.mount.querySelector('.nf-side-status').textContent=e?'SELECTED':'No selection';
      if(!e){box.innerHTML='<div class="nf-placeholder">Select a bubble or event below to inspect its classification, location and causal evidence.</div>';return;}
      const type=TYPES[e.classification];
      const score=eventScore(e);
      const cluster=this.selectedCluster?.events?.some(x=>x.id===e.id)?this.selectedCluster:null;
      const response=this.eventPriceResponse(e,visibleBars([...this.closedBars[60000].values()],Number(this.clock||0),60000),Number(this.clock||0));
      const normalized=Math.round(strengthFraction(e)*100);
      const related=this.selectedEventLiquidity();
      const side=String(e.direction||'').toUpperCase();
      const implication=e.classification==='CONTINUATION_CANDIDATE'
        ?`${side} aggressor pressure with candidate continuation`:
        side==='SELL'?'SELL pressure meets possible BID defense · hypothesized UP response':
        side==='BUY'?'BUY pressure meets possible ASK defense · hypothesized DOWN response':'Pressure direction unclassified';
      box.innerHTML=`<div class="nf-event-focus ${type.css}" style="border-left-color:${sideColor(e)}"><div class="nf-focus-type">${safeText(type.name)} · ${safeText(e.direction||'UNKNOWN')} aggressive flow</div><div class="nf-focus-price">${formatPrice(e.price)} <small>evidence ${score.toFixed(0)}/${MAX_SCORES[e.classification]||'—'} · ${normalized}% of family range</small></div><div class="nf-focus-time">${timeText(e.ts)} · ${safeText(e.id)}</div></div>
      <div class="nf-evidence-grid"><div><span>Classification score</span><b>${score==null?'—':safeText(score)}</b></div><div><span>Flow evidence</span><b>${safeText(e.flow_volume??'—')}</b></div><div><span>Books observed</span><b>${safeText(e.books_observed??'—')}</b></div><div><span>Replenishment</span><b>${safeText(e.replenishment_cycles??'—')}</b></div><div><span>2s price</span><b>${formatPrice(e.price_2s_ltp)}</b></div><div><span>Causal window</span><b>${e.causal_window_complete===true?'COMPLETE':e.causal_window_complete===false?'PARTIAL':'UNKNOWN'}</b></div></div>
      <div class="nf-mini-note"><b>${safeText(implication)}</b></div>
      <div class="nf-inspector-liquidity"><b>Observed liquidity near event</b>${related?
        `<div>${related.kind==='major'?'MAJOR multi-level region':related.state||'RESTING zone'} · ${safeText(related.side)} #${safeText(related.id)} · ${formatPrice(related.low)}–${formatPrice(related.high)}</div><div>Score ${Number(related.score||0).toFixed(1)}/100 · displayed qty ${Math.round(related.displayed_qty||0).toLocaleString('en-IN')} · replenishments ${Number(related.replenishment_cycles||0)} · distance ${related.distance_points.toFixed(2)} pts · observed ${timeText(related.observed_ts)} (${Math.round(related.age_ms/1000)}s before event)</div>`:
        `<div>No sufficiently recent, near-price same-side liquidity sample retained for this event. This is unknown context, not proof that liquidity was absent.</div>`}</div>
      <div class="nf-mini-note"><b>Later 1M price response:</b> ${safeText(response.status.replaceAll('_',' '))}${Number.isFinite(response.delta)?` · Δ ${response.delta>=0?'+':''}${response.delta.toFixed(2)} points at ${timeText(response.barAvailableTs)} · expected ${response.expectedDirection}`:''}. This is not a reversal confirmation or a trade signal.</div>
      ${cluster?`<div class="nf-mini-note">This bubble consolidates ${cluster.events.length} nearby same-side, same-class events; strongest evidence score displayed. Individual events remain in the journal.</div>`:''}
      <div class="nf-mini-note">Bubble color indicates classified AGGRESSOR flow (BUY green / SELL red), not confirmed passive absorption. A/E/C is an unverified event classification. No execution, fill or trading signal inferred.</div>`;
    }
    renderContext(){
      const m=this.marketState||{},amt=m.amt_5m||{},major=m.major_liquidity||{},setup=m.setup_v1||{},signal=m.signal_v1||{};
      const strategy=m.amt_absorption_v1||{}, plans=Array.isArray(strategy.plans)?strategy.plans:[];
      const research=m.amt_absorption_research_v1||{}, researchPlans=Array.isArray(research.plans)?research.plans:[];
      const latest=plans.at(-1), opt=latest?.options_plan||{};
      const sf=(label,value)=>`<div><span>${safeText(label)}</span><b>${safeText(value??'Unavailable')}</b></div>`;
      const qualityFacts=p=>{
        if(!this.researchQualityEnabled)return '';
        const q=this.researchQuality.get(p.plan_id);
        if(!q||Number(q.signal_ts_ms)>Number(this.clock||0))return sf('Experimental quality','NOT_EVALUATED: sidecar pending');
        return sf('Experimental gate',q.COMBINED_25_25_75_status||'NOT_EVALUATED')+
          sf('Gate reasons',q.COMBINED_25_25_75_reasons||'None')+
          sf('Candidate entry (not fill)',q.candidate_entry||'Unavailable')+
          sf('Revised modeled R:R',q.modeled_revised_rr||'Unavailable')+
          sf('Recorded spread',q.spread||'Unavailable')+
          sf('Opportunity ID',q.opportunity_id||'Unavailable')+
          sf('Opportunity',q.first_opportunity==='True'?'FIRST':q.repeated_opportunity==='True'?'REPEATED':'UNKNOWN')+
          sf('First gate-passing candidate',q.combined_first_eligible==='True'?'YES':'NO');
      };
      const historyHtml=plans.slice(0,-1).reverse().map(p=>{const o=p.options_plan||{};
        return `<details><summary>${safeText(p.setup_type)} · ${safeText(p.direction)} · ${safeText(timeText(p.timestamp_ms))}</summary>
        <div class="nf-paper-facts">${sf('Entry / SL / TP1 / TP2',[p.entry_reference_price,p.stop_loss,p.target_1,p.target_2].map(formatPrice).join(' / '))}${sf('Gross R:R',p.gross_reward_risk_1)}${sf('Rationale',p.explanation)}${sf('Option',`${o.option_type||'—'} ${o.strike||'—'} ${o.expiry||'—'}`)}${sf('Option status',o.status)}${sf('Option limitation',(o.reasons||[]).join(', ')||'—')}</div></details>`;
      }).join('');
      const strategyHtml=`<div class="nf-setup-details">AMT + absorption V1: ${safeText(strategy.regime||'UNKNOWN')} · ${safeText(strategy.absorption_status||'INSUFFICIENT_EVIDENCE')} · ${safeText(strategy.reason||'')}</div>
        <div class="nf-paper-facts">${sf('VAH / POC / VAL',[amt.vah,amt.vpoc,amt.val].map(formatPrice).join(' / '))}${sf('IB high / low',[amt.ib_high,amt.ib_low].map(formatPrice).join(' / '))}${sf('Profile quality',amt.profile_quality||'Unavailable')}${sf('Observed volume increments',amt.observed_volume_increment??'—')}${sf('Unallocated counter units',amt.unallocated_volume??0)}${sf('Segment recoveries',amt.segment_recovery_count??0)}${sf('Counter decreases',amt.counter_decrease_count??0)}${sf('Volume evidence',[amt.volume_status,...(Array.isArray(amt.volume_reasons)?amt.volume_reasons:[])].filter(Boolean).join(' · ')||'Unavailable')}${sf('Auction evidence',(strategy.evidence||[]).join(', '))}</div>
        ${m.replay_profile_mode==='REPLAY_APPROXIMATE'?`<div class="nf-setup-details">REPLAY ONLY · approximate packet profile · verified VAH / POC / VAL ${[m.amt_5m_verified?.vah,m.amt_5m_verified?.vpoc,m.amt_5m_verified?.val].map(formatPrice).join(' / ')} · shadow regime ${safeText(research.regime||'UNKNOWN')} · ${safeText(research.reason||'')}</div>${researchPlans.map(p=>`<details><summary>RESEARCH ONLY / PROFILE INCOMPLETE · ${safeText(p.setup_type)} · ${safeText(p.direction)} · ${safeText(timeText(p.timestamp_ms))}</summary><div class="nf-paper-facts">${sf('Entry / SL / TP1 / TP2',[p.entry_reference_price,p.stop_loss,p.target_1,p.target_2].map(formatPrice).join(' / '))}${sf('Gross R:R',p.gross_reward_risk_1)}${qualityFacts(p)}${sf('Absorption',p.absorption_evidence?.classification||'Candidate evidence')}${sf('Rationale',p.explanation)}${sf('Options',p.options_plan?.reasons?.join(', ')||'NOT_EXECUTABLE')}</div></details>`).join('')}`:''}
        ${latest?`<details open><summary>${safeText(latest.setup_type)} · ${safeText(latest.direction)} · ${safeText(timeText(latest.timestamp_ms))}</summary>
        <div class="nf-paper-facts">${sf('Entry / SL / TP1 / TP2',[latest.entry_reference_price,latest.stop_loss,latest.target_1,latest.target_2].map(formatPrice).join(' / '))}${sf('Gross R:R',latest.gross_reward_risk_1)}${sf('Rationale',latest.explanation)}${sf('Option',`${opt.option_type||'—'} ${opt.strike||'—'} ${opt.expiry||'—'}`)}${sf('Option status',opt.status)}${sf('Premium / capital',`${opt.planned_entry_premium??'—'} / ₹${opt.capital_required??'—'}`)}${sf('Greeks / IV',`${opt.delta??'—'} / ${opt.gamma??'—'} / ${opt.theta??'—'} / ${opt.iv??'—'}`)}${sf('Spread / quote age',`${opt.spread_pct??'—'} / ${opt.quote_age_ms??'—'} ms`)}${sf('Paper execution',opt.execution_status||'NOT_ENTERED')}${sf('Rejection',(opt.reasons||[]).join(', ')||'—')}</div></details>`:''}`;
      const sc=setup.setup||{};
      const details=(setup.status==='WATCH'||setup.status==='SETUP_CANDIDATE')
        ?`<div class="nf-setup-details">${safeText(sc.setup_family||setup.setup_family||'Pattern candidate')} · trigger ${formatPrice(sc.trigger_level)} · invalidation ${formatPrice(sc.risk_context?.invalidation_price??sc.risk_context?.invalidation_level)} · ${safeText((setup.blocking_reasons||[]).slice(0,3).join(', ')||'Evidence gates passed')}</div>`
        :`<div class="nf-setup-details">${safeText((setup.blocking_reasons||[]).slice(0,2).join(', ')||'No completed qualifying pattern')}</div>`;
      this.mount.querySelector('.nf-context-current').innerHTML=`<div><span>5M auction</span><b>${safeText(amt.auction_state||'—')}</b></div><div><span>Major regions</span><b>${safeText(major.major_candidate_count??'—')}</b></div><div><span>Setup</span><b>${safeText(setup.status||'—')}</b></div><div><span>Paper decision</span><b>${safeText(signal.status||'NO_TRADE')}</b></div>${details}`;
      this.presentPaperObservations(this.mount.querySelector('.nf-context-paper'));
      this.mount.querySelector('.nf-context-current').innerHTML += strategyHtml+historyHtml;
    }
    requestDraw(){this.dirty=true;if(this.raf)return;
      const cb=()=>{this.raf=null;if(!this.dirty)return;const now=typeof performance!=='undefined'?performance.now():Date.now();if(now-this.lastDraw<140){this.raf=setTimeout(cb,140);return;}this.lastDraw=now;this.dirty=false;this.draw();};
      this.raf=typeof requestAnimationFrame==='function'?requestAnimationFrame(cb):setTimeout(cb,80);
    }
    viewGeometry(){
      const W=Math.max(200,this.wrap.clientWidth),H=Math.max(160,this.wrap.clientHeight),left=12,right=82,top=16,bottom=30;
      const end=this.viewEnd(),start=end-this.windowMs;
      return {W,H,left,right,top,bottom,pw:W-left-right,ph:H-top-bottom,start,end};
    }
    priceDomain(geom){
      const candles=this.visibleCandles().filter(b=>b.start_ts_ms+this.interval>=geom.start&&b.start_ts_ms<=geom.end);
      const prices=[];
      for(const b of candles)prices.push(b.low,b.high);
      const price=finite(this.marketState?.futures??this.currentBars[this.interval]?.close);
      if(price!==null)prices.push(price);
      if(!prices.length)return this.stableDomain||{min:0,max:1};
      const low=Math.min(...prices),high=Math.max(...prices);
      const pad=clamp((high-low)*.19,8,35);
      const raw={min:low-pad,max:high+pad};
      const ts=Number(this.clock||0);
      const seeking=this.lastDomainClock!==null && (ts<this.lastDomainClock-5000||ts-this.lastDomainClock>300000);
      this.stableDomain=stabilizeDomain(this.stableDomain,raw,price,seeking);
      this.lastDomainClock=ts;
      return this.stableDomain;
    }
    _majorRegions(){
      const m=this.marketState?.major_liquidity;
      if(!m || m.available!==true || m.status!=='AVAILABLE')return [];
      const rows=m.setup_candidate_regions||m.regions||[];
      const unique=new Map();for(const r of rows){if(r.major_candidate && r.region_id!=null)unique.set(String(r.region_id),r);}
      return [...unique.values()];
    }
    draw(){
      const {W,H,left,right,top,bottom,pw,ph,start,end}=this.viewGeometry();
      const dpr=Math.min(2,typeof devicePixelRatio==='number'?devicePixelRatio:1);
      const pixelW=Math.round(W*dpr),pixelH=Math.round(H*dpr);
      if(this.canvas.width!==pixelW||this.canvas.height!==pixelH){
        this.canvas.width=pixelW;this.canvas.height=pixelH;
      }
      this.ctx.setTransform(dpr,0,0,dpr,0,0);
      const ctx=this.ctx;ctx.fillStyle='#080f18';ctx.fillRect(0,0,W,H);
      const {min,max}=this.priceDomain({start,end});
      const xAt=ts=>left+(ts-start)/this.windowMs*pw;
      const yAt=p=>top+(max-p)/(max-min)*ph;
      this._geometry={left,top,pw,ph,start,end,min,max,xAt,yAt};
      this.lastDrawnMarkers=[];
      // Grid and price labels.
      ctx.font='10px ui-sans-serif,system-ui';ctx.textBaseline='middle';
      for(let i=0;i<=7;i++){
        const p=max-i/7*(max-min),y=top+i/7*ph;
        ctx.strokeStyle='rgba(155,178,204,.10)';ctx.lineWidth=.8;ctx.beginPath();ctx.moveTo(left,y);ctx.lineTo(left+pw,y);ctx.stroke();
        ctx.fillStyle='#8e9aab';ctx.fillText(formatPrice(p),left+pw+8,y);
      }
      const tickMs=this.windowMs>2400000?600000:this.windowMs>1000000?300000:60000;
      const first=Math.ceil(start/tickMs)*tickMs;
      for(let ts=first;ts<=end;ts+=tickMs){const x=xAt(ts);ctx.strokeStyle='rgba(155,178,204,.07)';ctx.beginPath();ctx.moveTo(x,top);ctx.lineTo(x,top+ph);ctx.stroke();ctx.fillStyle='#718092';ctx.fillText(timeText(ts).slice(0,5),x-16,H-15);}
      // Cache the DOM heat layer for a visual second. Unchanged market-state
      // packets only repaint lightweight candle/event/AMT overlays.
      if(this.show.heatmap && this.heatmapIntensity>0){
        const heatKey=[Math.round(W),Math.round(H),Math.round(dpr*10),
          Math.round(start/1000),Math.round(end/1000),min.toFixed(2),max.toFixed(2),this.lastBookTs].join('|');
        if(!this.heatCache.canvas && typeof document!=='undefined'){
          this.heatCache.canvas=document.createElement('canvas');
        }
        const offscreen=this.heatCache.canvas;
        if(offscreen){
          if(offscreen.width!==pixelW||offscreen.height!==pixelH){
            offscreen.width=pixelW;offscreen.height=pixelH;this.heatCache.key=null;
          }
          if(this.heatCache.key!==heatKey){
            this.heatCache.key=heatKey;
            const hctx=offscreen.getContext('2d');
            hctx.setTransform(dpr,0,0,dpr,0,0);hctx.clearRect(0,0,W,H);
            const allRows=this.bookHistory.filter(b=>b.ts>=start&&b.ts<=end&&b.ts<=Number(this.clock||0));
            const maxColumns=Math.max(120,Math.min(470,Math.round(pw*.46)));
            const stride=Math.max(1,Math.ceil(allRows.length/maxColumns));
            const rows=allRows.filter((_,i)=>i%stride===0||i===allRows.length-1);
            let maxQty=1;for(const row of rows)for(const l of row.levels)maxQty=Math.max(maxQty,l.a,l.b);
            for(let i=0;i<rows.length;i++){
              const row=rows[i],x=xAt(row.ts),next=rows[i+1];
              const sampleWindow=Math.max(2000,Math.min(5500,stride*1000));
              const until=bookObservationEnd(row,next,end,sampleWindow,this.mode==='live'?(this.liveGeneration||0):null);
              const width=Math.max(1,xAt(until)-x);
              for(const l of row.levels){if(l.p<min||l.p>max)continue;
                const qty=Math.max(l.a,l.b),frac=Math.log1p(qty)/Math.log1p(maxQty);
                hctx.fillStyle=l.b>l.a?`rgba(30,183,139,${.025+.30*frac})`:
                  l.a>l.b?`rgba(236,79,96,${.025+.30*frac})`:`rgba(150,160,173,${.025+.12*frac})`;
                hctx.fillRect(x,yAt(l.p)-1.25,width+.7,2.5);
              }
            }
          }
          ctx.save();ctx.globalAlpha=clamp(this.heatmapIntensity/100,0,1);
          ctx.drawImage(offscreen,0,0,W,H);ctx.restore();
        }
      }
      // Causally observed liquidity lifetimes. A long rectangle requires
      // repeated sightings of the same region identity with no sampling gaps.
      const selectedLiquidity=this.selectedEventLiquidity();
      this.lastDrawnZones=[];
      this.lastDrawnGaps=[];
      const liquidityLabelRects=[];
      const paintBands=(spans,tier)=>{
        // A historical zone is anchored to its OBSERVED price and timestamp,
        // not to its distance from the *latest* futures price. Price movement
        // must never erase an older zone that is still inside the viewport.
        const onscreen=spans.filter(r=>bandIsPriceVisible(r,min,max));
        const maxQty=Math.max(1,...onscreen.map(r=>Number(r.displayed_qty||0)));
        // One type's independent intensity scale does not overwrite the other.
        const ranked=onscreen.sort((a,b)=>Number(a.start)-Number(b.start));
        for(const r of ranked){
          const isMajor=tier==='major',isStrong=liquidityVisualTier(r)==='STRONG';
          const midpoint=(r.low+r.high)/2,yy=yAt(midpoint);
          const thick=Math.abs(yAt(r.low)-yAt(r.high));
          const h=Math.max(isMajor?10:isStrong?6:3,thick+(isMajor?4:2));
          if(yy+h/2<top||yy-h/2>top+ph)continue;
          const xa=Math.max(left,xAt(r.start)),xb=Math.min(left+pw,xAt(r.end));
          if(xa>left+pw||xb<left)continue;
          // 3px minimum makes instantaneous snapshots visible, but tooltip
          // uses actual observed_ms; a visual minimum is not a lifetime claim.
          const w=Math.max(2.5,xb-xa);
          const alpha=liquidityOpacity(r,maxQty);
          ctx.fillStyle=`rgba(255,165,47,${alpha.toFixed(3)})`;
          ctx.fillRect(xa,yy-h/2,w,h);
          if(isMajor||isStrong){
            ctx.strokeStyle=`rgba(255,${isMajor?201:173},${isMajor?95:87},${Math.min(.92,alpha+.30).toFixed(3)})`;
            ctx.lineWidth=isMajor?1.25:.8;
            ctx.strokeRect(xa,yy-h/2,w,h);
          }
          if(isMajor && w>28){
            ctx.fillStyle=`rgba(255,216,123,${Math.min(.95,alpha+.22).toFixed(3)})`;
            ctx.fillRect(xa,yy-h/2+2,w,Math.min(3,h-3));
          }
          const related=selectedLiquidity && selectedLiquidity.kind===tier &&
            r.id===selectedLiquidity.id && r.side===selectedLiquidity.side &&
            r.start<=selectedLiquidity.observed_ts && r.end>=selectedLiquidity.observed_ts-1;
          if(related){
            ctx.strokeStyle='#fff5c7';ctx.lineWidth=2.4;
            ctx.strokeRect(xa-1,yy-h/2-2,w+2,h+4);
          }
          this.lastDrawnZones.push({x1:xa,x2:xa+w,y1:yy-h/2,y2:yy+h/2,region:r,tier});
        }
        // Gap semantics: no ranked observation is NOT a confirmed disappearance.
        // Explicit REMOVED/CROSSED is only confirmation the tracked *zone
        // lifecycle* ended, NOT that an exchange transaction occurred.
        const bridges=liquidityGapBridges(ranked);
        for(const gap of bridges){
          const ref=(gap.a.high+gap.a.low)/2;
          if(ref<min||ref>max)continue;
          const xa=xAt(gap.start),xb=xAt(gap.end),ya=yAt(ref),yb=yAt((gap.b.low+gap.b.high)/2);
          if(xb<left||xa>left+pw)continue;
          const explicit=gap.reason==='EXPLICIT_LIFECYCLE_END';
          if(this.liquiditySmoothing==='LIGHT' && gap.canSmooth){
            ctx.save();ctx.strokeStyle='rgba(248,185,102,.35)';ctx.lineWidth=2;
            ctx.setLineDash([3,5]);ctx.beginPath();ctx.moveTo(xa,ya);ctx.lineTo(xb,yb);ctx.stroke();ctx.restore();
          }
          const radius=2.8;
          ctx.save();
          ctx.fillStyle=explicit?'#e46e75':'#8e9ca9';
          ctx.strokeStyle='#101821';ctx.lineWidth=1;
          ctx.beginPath();ctx.arc(xa,ya,radius,0,Math.PI*2);ctx.fill();ctx.stroke();
          if(explicit){ctx.strokeStyle='#f49da2';ctx.lineWidth=1.5;
            ctx.beginPath();ctx.moveTo(xa-4,ya-4);ctx.lineTo(xa+4,ya+4);ctx.moveTo(xa-4,ya+4);ctx.lineTo(xa+4,ya-4);ctx.stroke();}
          ctx.restore();
          this.lastDrawnGaps.push({x1:Math.min(xa,xb)-4,x2:Math.max(xa,xb)+4,
            y1:Math.min(ya,yb)-6,y2:Math.max(ya,yb)+6,gap});
        }
        // If an explicit terminal event is observed, mark even without a
        // subsequent reappearance (so no bridge exists to inspect).
        for(const r of ranked.filter(r=>r.endReason==='LIFECYCLE_ENDED')){
          const xx=xAt(r.end),yy=yAt((r.low+r.high)/2);
          if(xx<left||xx>left+pw||yy<top||yy>top+ph)continue;
          ctx.strokeStyle='#ee7f87';ctx.lineWidth=1.7;
          ctx.beginPath();ctx.moveTo(xx-4,yy-4);ctx.lineTo(xx+4,yy+4);
          ctx.moveTo(xx-4,yy+4);ctx.lineTo(xx+4,yy-4);ctx.stroke();
          this.lastDrawnGaps.push({x1:xx-6,x2:xx+6,y1:yy-6,y2:yy+6,
            gap:{reason:'EXPLICIT_LIFECYCLE_END',a:r,b:null,gapMs:0}});
        }
        // Small neutral cap also identifies an uncertain *final* observation
        // when an identity never reappears inside the visible window. A ranked
        // omission is NOT confirmed removal or execution.
        for(const r of ranked){
          if(!['RANKED_OMISSION','NOT_OBSERVED','SAMPLING_GAP','TRANSPORT_GAP'].includes(r.endReason))continue;
          if(!(tier==='major'||liquidityVisualTier(r)==='STRONG'))continue;
          if(r.observed_ms<2500)continue;
          const xx=xAt(r.end),yy=yAt((r.low+r.high)/2);
          if(xx<left||xx>left+pw||yy<top||yy>top+ph)continue;
          ctx.fillStyle='#8e9ca9';ctx.beginPath();ctx.arc(xx,yy,2.8,0,Math.PI*2);ctx.fill();
          this.lastDrawnGaps.push({x1:xx-5,x2:xx+5,y1:yy-5,y2:yy+5,
            gap:{reason:r.endReason==='TRANSPORT_GAP'?'TRANSPORT_GAP':r.endReason==='SAMPLING_GAP'?'UNSAMPLED':'NOT_IN_SAMPLED_VIEW',a:r,b:null,gapMs:0}});
        }
        // Label only the latest few currently observed spans with sufficient
        // pixel width; other samples remain inspectable by hover.
        const recent=ranked.filter(r=>r.end>=Math.min(Number(this.clock||end),end)-8500&&
          (tier==='major'||liquidityVisualTier(r)==='STRONG'))
          .sort((a,b)=>b.score-a.score).slice(0,tier==='major'?3:2);
        for(const r of recent){
          const xx=Math.min(left+pw-85,xAt(r.end)+4),yy=yAt((r.low+r.high)/2)-10;
          if(yy<top+8||yy>top+ph-10||xx<left)continue;
          const label=`${tier==='major'?'MAJOR':'STRONG'} ${r.side==='BID'?'BID':'ASK'} ${formatPrice((r.low+r.high)/2)}`;
          ctx.font='bold 9px ui-sans-serif,system-ui';
          const labelW=Math.min(175,ctx.measureText(label).width+5);
          // Labels refer to existing historical levels; suppress overlapping
          // annotations without suppressing the underlying bands or events.
          const rect={x1:xx,x2:xx+labelW,y1:yy-5,y2:yy+9};
          if(liquidityLabelRects.some(a=>rect.x1<a.x2&&rect.x2>a.x1&&rect.y1<a.y2&&rect.y2>a.y1))continue;
          liquidityLabelRects.push(rect);
          ctx.fillStyle=tier==='major'?'#ffda9a':'#d7ae71';
          ctx.fillText(label,xx,yy);
        }
      };
      const majorSpans=this.visibleMajorSpans(start,end);
      const restingSpans=this.visibleRestingSpans(start,end);
      this.offscaleZoneCount=[...(this.show.major?majorSpans:[]),
        ...(this.show.zones?restingSpans:[])].filter(r=>!bandIsPriceVisible(r,min,max)).length;
      if(this.show.major)paintBands(majorSpans,'major');
      if(this.show.zones)paintBands(restingSpans,'resting');
      // Time-causal DEVELOPING AMT TRAILS; never paint a current value over the
      // entire historical viewport. Missing intervals remain disconnected.
      if(this.show.levels){
        const points=this.visibleAmtTrail(start,end),last=points.at(-1);
        for(const key of AMT_KEYS){
          const [name,col]=AMT_STYLES[key];
          const segments=amtSamplesToSegments(points,key,start,end);
          ctx.strokeStyle=col;ctx.lineWidth=key==='vwap'?2.5:1.8;
          for(const seg of segments){
            const recovered=seg.every(p=>p.source==='RECOVERED_5M_CLOSE');
            ctx.setLineDash(recovered?[5,4]:seg.every(p=>p.profile_quality==='REPLAY_APPROXIMATE_PARTIAL')?[3,5]:[]);
            ctx.beginPath();let moved=false;
            for(const p of seg){const x=xAt(p.ts),y=yAt(p[key]);
              if(y<top-10||y>top+ph+10)continue;
              if(!moved){ctx.moveTo(x,y);moved=true;}else ctx.lineTo(x,y);
            }
            if(moved&&seg.length>1)ctx.stroke();
            // A recovered checkpoint is one known 5m-close value, not
            // a fabricated continuous trace. Draw it as a small diamond.
            if(recovered || seg.length===1){for(const p of seg){const x=xAt(p.ts),y=yAt(p[key]);
              if(y<top||y>top+ph)continue;
              ctx.fillStyle=col;ctx.fillRect(x-2,y-2,4,4);
            }}
            ctx.setLineDash([]);
          }
          if(last&&finite(last[key])!==null){
            const y=yAt(last[key]);if(y<top+11||y>top+ph-8)continue;
            ctx.font='bold 10px ui-sans-serif,system-ui';ctx.fillStyle=col;
            const historical=Number(this.clock||end)-last.ts>45000;
            ctx.fillText(`${historical?'HIST ':''}${last.profile_quality==='REPLAY_APPROXIMATE_PARTIAL'?'APPROX ':''}${name} ${formatPrice(last[key])}`,left+7,clamp(y-10,top+10,top+ph-10));
          }
        }
      }
      // Price candles are timestamp-aligned and remain visible after their minute closes.
      if(this.show.candles){
        const bars=this.visibleCandles().filter(b=>b.start_ts_ms+this.interval>=start&&b.start_ts_ms<=end);
        const candleWidth=candleBodyWidth(this.interval,this.windowMs,pw);
        for(const b of bars){const x=xAt(b.start_ts_ms+this.interval/2);if(x<left-20||x>left+pw+20)continue;
          const green=b.close>=b.open,color=green?'#3ad8a0':'#ff7b89';ctx.strokeStyle=color;ctx.lineWidth=1.6;
          ctx.beginPath();ctx.moveTo(x,yAt(b.high));ctx.lineTo(x,yAt(b.low));ctx.stroke();
          const high=Math.min(yAt(b.open),yAt(b.close)),low=Math.max(yAt(b.open),yAt(b.close));
          ctx.fillStyle=green?`rgba(39,201,147,${this.candleOpacity.toFixed(2)})`:`rgba(239,91,113,${this.candleOpacity.toFixed(2)})`;
          ctx.fillRect(x-candleWidth/2,high,candleWidth,Math.max(2,low-high));
          if(!b.closed){ctx.strokeStyle='#e7eaf0';ctx.lineWidth=.7;ctx.strokeRect(x-candleWidth/2-1,high-1,candleWidth+2,Math.max(4,low-high+2));}
        }
      }
      // Causal A/E/C overlays: family-normalized score, 5M summaries are
      // presentations of existing 2-second candidates, NOT new event decisions.
      if(this.show.events){
        const responseBars=this.show.confirmation?visibleBars([...this.closedBars[60000].values()],Number(this.clock||0),60000):[];
        const candidates=dominantMarkerLayout(this.visibleBubbleClusters(start,end),g=>({
          x:xAt(Math.min(g.displayTs??g.endTs,Number(this.clock||0))),y:yAt(g.price)}));
        const plotted=candidates.length<=this.markerLimit?candidates:
          candidates.sort((a,b)=>Number(Boolean(this.selected&&a.g.events.some(e=>e.id===this.selected)))-
            Number(Boolean(this.selected&&b.g.events.some(e=>e.id===this.selected)))||
            strengthFraction(a.g.leader)-strengthFraction(b.g.leader))
            .slice(-this.markerLimit).sort((a,b)=>a.g.endTs-b.g.endTs);
        for(const marker of plotted){
        const g=marker.g,e=g.leader,x=marker.x,y=marker.y;
        if(g.price<min||g.price>max)continue;
        const type=TYPES[g.classification],color=sideColor(e),radius=bubbleRadius(e);
        const selected=this.selected && g.events.some(v=>v.id===this.selected);
        const count=g.events.length;
        // Dark halo preserves legibility on bright heat; colored filled disc
        // represents aggressor flow side; A/E/C letter indicates event class.
        ctx.beginPath();ctx.arc(x,y,radius+3.5,0,Math.PI*2);
        ctx.fillStyle='rgba(5,12,20,.84)';ctx.fill();
        ctx.beginPath();ctx.arc(x,y,radius,0,Math.PI*2);
        ctx.fillStyle=color;ctx.globalAlpha=.70;ctx.fill();ctx.globalAlpha=1;
        ctx.strokeStyle=selected?'#ffffff':color;ctx.lineWidth=selected?3:1.8;ctx.stroke();
        if(g.classification==='EXHAUSTION_CANDIDATE'){
          ctx.setLineDash([2,3]);ctx.strokeStyle='#f7bb61';ctx.lineWidth=2;
          ctx.beginPath();ctx.arc(x,y,radius+3,0,Math.PI*2);ctx.stroke();ctx.setLineDash([]);
        } else if(g.classification==='CONTINUATION_CANDIDATE'){
          ctx.strokeStyle='#72b6ff';ctx.lineWidth=1.4;
          ctx.beginPath();ctx.arc(x,y,radius+3,0,Math.PI*2);ctx.stroke();
        }
        ctx.fillStyle='#06111c';ctx.font='900 '+(radius>=19?14:12)+'px ui-sans-serif,system-ui';
        ctx.textAlign='center';ctx.fillText(type.short,x,y+1);ctx.textAlign='start';
        if(count>1 || marker.suppressed){
          ctx.font='bold 9px ui-sans-serif,system-ui';
          ctx.fillStyle='#f6f1e9';ctx.fillText(count>1?`×${count}`:`+${marker.suppressed}`,x+radius*.60,y-radius*.72);
        }
        if(this.show.confirmation){
          const resp=this.eventPriceResponse(g.last,responseBars,Number(this.clock||0));
          if(resp.status==='FAVORABLE_PRICE_RESPONSE'||resp.status==='ADVERSE_PRICE_RESPONSE'){
            // The response marker is drawn at the LATER observed closing bar,
            // never at the earlier event nor before that close is available.
            const rx=xAt(resp.barTs+60000),ry=yAt(resp.barClose);
            if(rx>=left&&rx<=left+pw&&ry>=top&&ry<=top+ph){
              const rcol=resp.status==='FAVORABLE_PRICE_RESPONSE'?'#81e5b4':'#ffb174';
              ctx.fillStyle='#09121d';ctx.strokeStyle=rcol;ctx.lineWidth=1.5;
              ctx.beginPath();ctx.moveTo(rx,ry-7);ctx.lineTo(rx+7,ry);ctx.lineTo(rx,ry+7);ctx.lineTo(rx-7,ry);ctx.closePath();ctx.fill();ctx.stroke();
              this.lastDrawnMarkers.push(this.responseMarker(g,resp,rx,ry));
            }
          }
        }
        this.lastDrawnMarkers.push({x,y,radius:radius+5,id:e.id,group:g,suppressed:marker.suppressed});
      }}
      // Draw only actual Phase 7 observations, never an inferred entry/reclaim.
      // WATCH remains distinct from SETUP_CANDIDATE; statuses only appear after
      // their source timestamp, both live and in historical replay.
      if(this.show.setups){
        const observed=[...this.setupHistory.values()].filter(s=>
          s.observedAt<=Number(this.clock||0)&&s.observedAt>=start-this.interval&&s.observedAt<=end);
        for(const s of observed.slice(-12)){
          const xx=xAt(s.observedAt),yy=yAt(s.trigger);
          if(xx<left||xx>left+pw||yy<top||yy>top+ph)continue;
          const promote=s.status==='SETUP_CANDIDATE';
          const color=promote?'#83bfff':'#f9c26b';
          ctx.fillStyle=color;ctx.strokeStyle='#09121b';ctx.lineWidth=1.4;
          ctx.beginPath();ctx.moveTo(xx,yy-11);ctx.lineTo(xx+8,yy+3);ctx.lineTo(xx-8,yy+3);ctx.closePath();ctx.fill();ctx.stroke();
          ctx.font='bold 9px ui-sans-serif,system-ui';ctx.fillStyle=color;
          const desc=String(s.pattern).includes('REENTRY')?'VALUE REENTRY':
            String(s.pattern).includes('CLOSES')?'VALUE ACCEPTANCE':s.pattern;
          ctx.fillText(`${promote?'CANDIDATE':'WATCH'} · ${desc}`,clamp(xx+12,left+5,left+pw-170),yy-11);
          // Invalidation is a structural level reference only; do not draw a
          // projected stop/target or suggest that a fill occurred.
          if(s.invalidation!==null){const yInv=yAt(s.invalidation);
            if(yInv>=top&&yInv<=top+ph){ctx.strokeStyle='#ed9b82';ctx.setLineDash([3,4]);ctx.lineWidth=1;
              ctx.beginPath();ctx.moveTo(xx,yInv);ctx.lineTo(Math.min(left+pw,xx+Math.min(130,pw*.15)),yInv);ctx.stroke();ctx.setLineDash([]);
              ctx.fillStyle='#edac99';ctx.fillText('structural invalidation',xx+4,yInv-9);
            }
          }
        }
      }
      const ltp=finite(this.marketState?.futures);
      for(const p of this.marketState?.amt_absorption_v1?.plans||[]){
        if(p.timestamp_ms>Number(this.clock||0)||p.timestamp_ms<start||p.timestamp_ms>end)continue;
        const xx=xAt(p.timestamp_ms);ctx.fillStyle=p.direction==='LONG'?'#50d3a5':'#ff737c';
        ctx.fillText(p.direction==='LONG'?'▲':'▼',xx-5,yAt(p.entry_reference_price)-10);
        for(const [label,price,color] of [['ENTRY',p.entry_reference_price,'#50d3a5'],['SL',p.stop_loss,'#ff737c'],['TP1',p.target_1,'#72aaff'],['TP2',p.target_2,'#72aaff']]){
          if(!Number.isFinite(price)||price<min||price>max)continue;
          const yy=yAt(price);ctx.strokeStyle=color;ctx.setLineDash([3,3]);ctx.beginPath();ctx.moveTo(xx,yy);ctx.lineTo(Math.min(left+pw,xx+100),yy);ctx.stroke();ctx.setLineDash([]);
          ctx.fillStyle=color;ctx.fillText(label,xx+3,yy-8);
        }
      }
      for(const p of this.marketState?.amt_absorption_research_v1?.plans||[]){
        if(p.timestamp_ms>Number(this.clock||0)||p.timestamp_ms<start||p.timestamp_ms>end)continue;
        const xx=xAt(p.timestamp_ms);ctx.fillStyle='#f0bc73';ctx.fillText('R',xx-5,yAt(p.entry_reference_price)-10);
        for(const [label,price] of [['R ENTRY',p.entry_reference_price],['R SL',p.stop_loss],['R TP1',p.target_1],['R TP2',p.target_2]]){
          if(!Number.isFinite(price)||price<min||price>max)continue;
          const yy=yAt(price);ctx.strokeStyle='#f0bc73';ctx.setLineDash([2,5]);ctx.beginPath();ctx.moveTo(xx,yy);ctx.lineTo(Math.min(left+pw,xx+100),yy);ctx.stroke();ctx.setLineDash([]);
          ctx.fillText(label,xx+3,yy-8);
        }
      }
      if(ltp!==null && ltp>=min&&ltp<=max){const y=yAt(ltp);ctx.strokeStyle='rgba(227,238,249,.80)';ctx.setLineDash([5,4]);ctx.beginPath();ctx.moveTo(left,y);ctx.lineTo(left+pw,y);ctx.stroke();ctx.setLineDash([]);ctx.fillStyle='#dfe8f4';ctx.fillText(formatPrice(ltp),left+pw+8,y+11);}
      const empty=this.mount.querySelector('.nf-chart-empty');
      empty.style.display=(this.bookHistory.length||this.visibleCandles().length)?'none':'flex';
      this.mount.querySelector('.nf-clock').textContent=timeText(this.clock);
      this.mount.querySelector('.nf-last-price').textContent='FUT '+formatPrice(this.marketState?.futures);
      this.mount.querySelector('.nf-source-status').textContent=qualityLabel(this.marketState);
      this.mount.querySelector('.nf-counts').textContent=`${this.visibleCandles().length} bars · ${this.visibleEvents().length} journal events · ${this.bookHistory.filter(x=>x.ts<=Number(this.clock||0)).length} book columns${this.offscaleZoneCount?` · ${this.offscaleZoneCount} history zone spans outside price axis`:''}`;
    }
    hover(e){
      const rect=this.wrap.getBoundingClientRect(),x=e.clientX-rect.left,y=e.clientY-rect.top;
      const near=this.lastDrawnMarkers.find(m=>Math.hypot(m.x-x,m.y-y)<m.radius);
      const tip=this.mount.querySelector('.nf-chart-hover');
      if(!near){
        const gap=(this.lastDrawnGaps||[]).slice().reverse().find(z=>x>=z.x1&&x<=z.x2&&y>=z.y1&&y<=z.y2);
        if(gap){
          const g=gap.gap;
          tip.textContent=g.reason==='EXPLICIT_LIFECYCLE_END'
            ?`Explicit tracked-zone lifecycle end (${g.a?.terminalState||'REMOVED/CROSSED'}). This does NOT establish a market-order execution.`
            :g.reason==='TRANSPORT_GAP'
              ?'Feed continuity reset. Observations on either side are separate; zone IDs may restart. No persistence is inferred across the gap.'
            :g.reason==='UNSAMPLED'
              ?`Unobserved interval (${(g.gapMs/1000).toFixed(1)}s) between sightings of the same liquidity identity. Feed sampling gap; continuity UNKNOWN.`
              :g.b
                ?`Liquidity identity left the sampled/ranked view for ${(g.gapMs/1000).toFixed(1)}s. Could be a ranking change, weakening or absence; not proven removed.`
                :`Liquidity identity no longer observed in the sampled/ranked view. Could be a ranking change, weakening or absence; NOT proven removed.`;
          tip.style.left=clamp(x+12,5,Math.max(5,this.wrap.clientWidth-340))+'px';
          tip.style.top=clamp(y-34,3,Math.max(3,this.wrap.clientHeight-40))+'px';tip.hidden=false;return;
        }
        const band=[...(this.lastDrawnZones||[])].reverse().find(z=>
          x>=z.x1&&x<=z.x2&&y>=z.y1-3&&y<=z.y2+3);
        if(band){const r=band.region,tier=liquidityVisualTier(r);
          tip.textContent=`${tier} ${r.side} displayed liquidity · ${formatPrice(r.low)}–${formatPrice(r.high)} · score ${Number(r.score||0).toFixed(1)}/100 · displayed qty ${Math.round(r.displayed_qty||0).toLocaleString('en-IN')} · sampled persistence ${(r.observed_ms/1000).toFixed(1)}s · end status ${r.endReason||'UNKNOWN'} · not confirmed support/resistance or execution`;
          tip.style.left=clamp(x+12,5,Math.max(5,this.wrap.clientWidth-340))+'px';tip.style.top=clamp(y-34,3,Math.max(3,this.wrap.clientHeight-40))+'px';tip.hidden=false;return;
        }
        tip.hidden=true;
        const g=this._geometry;
        if(g && x>=g.left&&x<=g.left+g.pw){
          const hovered=g.start+(x-g.left)/g.pw*(g.end-g.start);
          this.renderLevelReadout(hovered);
        }
        return;
      }
      const ev=this.events.get(near.id),t=TYPES[ev.classification],g=near.group;
      if(!ev)return;
      if(near.kind==='response'){
        tip.textContent=`Later 1M price response · ${near.response.status.replaceAll('_',' ')} · price change ${near.response.delta>=0?'+':''}${near.response.delta.toFixed(2)} points · observational, not confirmation`;
        tip.style.left=clamp(x+12,5,Math.max(5,this.wrap.clientWidth-340))+'px';tip.style.top=clamp(y-34,3,Math.max(3,this.wrap.clientHeight-40))+'px';tip.hidden=false;
        return;
      }
      tip.textContent=`${t.name} · ${g?.dir||ev.direction} flow · score ${eventScore(ev).toFixed(0)}/${MAX_SCORES[ev.classification]||'—'} (${Math.round(strengthFraction(ev)*100)}% family range) · ${g?.events.length||1} event(s)${near.suppressed?` · +${near.suppressed} competing marker(s) hidden to avoid overlap`:''} · ${this.interval===300000?'5M summary of 2s events · ':''}click to inspect`;
      tip.style.left=clamp(x+12,5,Math.max(5,this.wrap.clientWidth-270))+'px';tip.style.top=clamp(y-34,3,Math.max(3,this.wrap.clientHeight-40))+'px';tip.hidden=false;
    }
    clickBubble(e){
      const rect=this.wrap.getBoundingClientRect(),x=e.clientX-rect.left,y=e.clientY-rect.top;
      const near=this.lastDrawnMarkers.find(m=>Math.hypot(m.x-x,m.y-y)<m.radius);
      if(near){this.selectedCluster=near.group;this.selectEvent(near.id);}
    }
  }
  return {AnalystChart,normalizeEvent,normalizeBar,visibleBars,mergeCandle,normalizeLevels,qualityLabel,formatPrice,TYPES,sideColor,eventScore,strengthFraction,strengthBand,bubbleRadius,clusterEvents,timeframeClusters,dominantMarkerLayout,normalizeAmtSample,amtSamplesToSegments,priceResponse,candleBodyWidth,stabilizeDomain,coalesceLiquidityHistory,
    liquidityVisualTier,liquidityOpacity,eventLiquidityContext,setupObservation,priceToRangeDistance,bandIsPriceVisible,bookObservationEnd,
    sanitizeChartPreferences,liquidityGapStatus,liquidityGapBridges,EVENT_FAMILY_HELP,PREF_KEY,
    PaperObservationHistory,paperObservationHtml};
});
